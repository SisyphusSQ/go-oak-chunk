package periodic

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestTiDBCompactPreviewLocal(t *testing.T) {
	c, db := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	e := TiDBEngine{CompactChecks: true}
	for _, mode := range []string{"plain", "primary", "grouped"} {
		t.Run(mode, func(t *testing.T) {
			ddl := "CREATE TABLE events(id BIGINT NOT NULL PRIMARY KEY CLUSTERED,g VARCHAR(32) NOT NULL,dt VARCHAR(32),KEY by_time(g,dt)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
			exec(ddl)
			defer exec("DROP TABLE events")
			exec("INSERT INTO events VALUES (1,'a','2000-01-01'),(2,'a',NULL)")
			s := groupSpec()
			s.TiDBScan.SampleFromHigh = true
			s.TiDBScan.RequestsPerSec = 1000
			if mode == "grouped" {
				s.TiDBScan.GroupDatePrefix = true
				s.TiDBScan.GroupReadTimeout = 5 * time.Second
			} else if mode == "primary" {
				s.TiDBScan.GroupIndex = ""
			} else {
				s.TiDBScan = nil
			}
			var seen TiDBISOCheck
			visits, samples := 0, 0
			options := TiDBPreview{PrefixRows: 1, HighReadTimeout: 8 * time.Second, VerifyISO: func(ctx context.Context, cur TiDBISOCheck) (bool, error) {
				visits++
				if seen.Shape == "" {
					seen = cur
					return false, nil
				}
				if seen.Target != cur.Target || seen.Shape != cur.Shape || seen.FilterDigest != cur.FilterDigest || seen.Time != cur.Time {
					return false, ErrIdentity
				}
				return true, nil
			}}
			options.AfterISOSample = func(op context.Context) error {
				// The sample must be closed before the controller rechecks
				// the observed physical identity on the same connection.
				var id int64
				if err := c.QueryRowContext(op, "SELECT TIDB_TABLE_ID FROM information_schema.TABLES WHERE TABLE_SCHEMA='test' AND TABLE_NAME='events'").Scan(&id); err != nil {
					return err
				}
				if seen.Target.TableID != fmt.Sprint(id) || samples != 0 {
					return ErrIdentity
				}
				samples++
				return nil
			}
			if mode == "grouped" {
				options.GroupDiscoveryTimeout = 10 * time.Second
			}
			plan := func() (TiDBPlan, error) {
				return e.PlanWithPreview(ctx, c, s, CountRequest{Cap: 1, Timeout: 5 * time.Second}, options)
			}
			first, err := plan()
			if err != nil || visits != 1 || samples != 1 || string(first.HighKey[0]) != "2" || first.Count.Rows != 1 {
				t.Fatal("first", first.Count, err)
			}
			exec("INSERT INTO events VALUES (3,'a','2025-02-29')")
			s.CutoffUTC = s.CutoffUTC.Add(24 * time.Hour)
			p, err := plan()
			if err != nil || visits != 2 || samples != 1 || string(p.HighKey[0]) != "3" || p.Digest == first.Digest || (mode == "grouped") != (p.Index == "by_time") {
				t.Fatal("renew", err)
			}
			writer, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
			if err != nil {
				t.Fatal(err)
			}
			req := TiDBRequest{Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
				Window: Window{Unlimited: true}, Plan: p, Writer: writer, NextNumber: 1,
				Remaining: Limits{BatchSize: 1, RowsPerSec: 2000, Statement: 3 * time.Second, Receipt: time.Second}}
			f := newTiDBFixture(t)
			run, err := e.NewRun(ctx, c, req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			out, err := run.Run(ctx)
			// The primary prefilter checks the whole physical page before
			// admitting the first transaction. The other scans visit one row.
			want := int64(1)
			if mode == "primary" {
				want = 0
			}
			if !errors.Is(err, ErrTiDBISODate) || out.ConfirmedRows != want || out.Effect == Unknown {
				t.Fatal("invalid date after admission", out.ConfirmedRows, err)
			}
			var count int
			if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE id IN(2,3)").Scan(&count); err != nil || count != 2 {
				t.Fatal("invalid row changed", count, err)
			}
			if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&count); err != nil || int64(count) != 3-want {
				t.Fatal("commit count", count, err)
			}
			exec("UPDATE events SET dt='2000-01-01' WHERE id=3")
			p, err = plan()
			if err != nil {
				t.Fatal(err)
			}
			req.Plan, req.Binding.ApprovedDigest = p, p.Digest
			req.Binding.RunID = "ddl"
			run, err = e.NewRun(ctx, c, req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = db.ExecContext(ctx, "ALTER TABLE events MODIFY COLUMN dt VARCHAR(40)"); err != nil {
				t.Fatal(err)
			}
			out, err = run.Run(ctx)
			if err == nil || out.ConfirmedRows != 0 {
				t.Fatal("changed column accepted", err)
			}
			if _, err = plan(); !errors.Is(err, ErrIdentity) {
				t.Fatal("stale evidence accepted", err)
			}
			exec("DROP TABLE events")
			exec(ddl)
			if _, err = plan(); !errors.Is(err, ErrIdentity) {
				t.Fatal("table replacement accepted", err)
			}
			if _, err = e.NewRun(ctx, c, req, f.hooks); !errors.Is(err, ErrIdentity) {
				t.Fatal("stale writer", err)
			}
		})
	}
}
