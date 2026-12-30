package periodic

import (
	"context"
	"errors"
	"testing"
	"time"
)

// No saved cursor or prior group is needed. Only the existence check
// may run unordered. An execution still starts with the earliest date.
func TestTiDBFirstRangeLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	for _, index := range []string{"dt", "dt,k", "g,dt,k"} {
		t.Run(index, func(t *testing.T) {
			exec := func(q string) {
				t.Helper()
				if _, err := c.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32) NOT NULL,dt VARCHAR(32),k INT,KEY by_time(" + index + ")) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
			defer exec("DROP TABLE events")
			exec("INSERT INTO events VALUES (11,'a','2026-01-02',1),(12,'a',NULL,2)")
			s := groupSpec()
			cfg := s.TiDBScan
			cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
			cfg.GroupReadTimeout, cfg.FirstPageReadTimeout = 5*time.Second, 5*time.Second
			cfg.PageRows, cfg.RequestsPerSec = 2, 1000
			e := TiDBEngine{CompactChecks: true}
			count := CountRequest{Cap: 1, Timeout: 10 * time.Second}
			v := TiDBPreview{
				ProbeHighGroup: true, ProbeGroupDate: true, ProbeFirstDate: true, ExtendFirstGroupSeek: true,
				UseRemainingGroupBudget: true, AllowDateIndex: true, ProbeDateIndex: true, UseRemainingDateIndexBudget: true,
				FirstGroupReadTimeout: 8 * time.Second, HighReadTimeout: 8 * time.Second, GroupDiscoveryTimeout: 10 * time.Second,
				VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
			}
			plan := func(opts TiDBPreview, want int64, extra int) TiDBPlan {
				t.Helper()
				opts.UnorderedFirstRangeCount = false
				a, err := e.PlanWithPreview(ctx, c, s, count, opts)
				if err != nil {
					t.Fatal(err)
				}
				opts.UnorderedFirstRangeCount = true
				b, err := e.PlanWithPreview(ctx, c, s, count, opts)
				if err != nil || b.Index != "by_time" || b.UsesDateIndex() != (index[0] == 'd') || b.Digest != a.Digest || b.probeHit || a.Count.Rows != want || b.Count.Rows != want || a.Count.State != b.Count.State || (want == 0 && b.Count.State != "exact") || (want == 1 && b.Count.State != "at_least") {
					t.Fatal("existence", a.Count, b.Count, err)
				}
				if a.ScanStats == nil || b.ScanStats == nil || int(b.ScanStats.Requests)-int(a.ScanStats.Requests) != extra {
					t.Fatal("requests", extra, a.ScanStats, b.ScanStats)
				}
				stage, peak := b.CountProbe()
				plain, _ := a.CountProbe()
				if plain != "" || peak <= 0 || extra == 2 && stage != "single" || extra == 1 && stage != "concurrency" || opts.VerifyISO == nil && stage != "unverified" {
					t.Fatalf("unexpected probe observations: %q %q %v", plain, stage, peak)
				}
				return b
			}
			exec("SET SESSION tidb_distsql_scan_concurrency=16")
			plan(v, 0, 1)
			var n int
			if err := c.QueryRowContext(ctx, "SELECT @@SESSION.tidb_distsql_scan_concurrency").Scan(&n); err != nil || n != 16 {
				t.Fatal("setting changed", n, err)
			}
			exec("SET SESSION tidb_distsql_scan_concurrency=15")
			plan(v, 0, 2)
			unverified := v
			unverified.VerifyISO = nil
			plan(unverified, 0, 0)
			if index[0] == 'g' {
				exec("INSERT INTO events VALUES(4,'b','2025-01-01',7)")
				plan(v, 1, 0)
				exec("DELETE FROM events WHERE id=4")
			}
			exec("INSERT INTO events VALUES(7,'a','2025-01-01',1),(8,'a','2025-01-01',2)")
			p := plan(v, 1, 2)
			run := func(name string) (Result, error) {
				t.Helper()
				w, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
				if err != nil {
					t.Fatal(err)
				}
				req := TiDBRequest{Binding: Binding{TaskID: "task", RunID: name, UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Window: Window{Unlimited: true}, Plan: p, Writer: w,
					Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second}, NextNumber: 1, UseFreshGroupReadTimeout: true}
				r, err := e.NewRun(ctx, c, req, newTiDBFixture(t).hooks)
				if err != nil {
					t.Fatal(err)
				}
				return r.Run(ctx)
			}
			exec("INSERT INTO events VALUES(2,'a','2024-02-31',0),(13,'a','2024-01-01',0)")
			if out, err := run("dirty"); !errors.Is(err, ErrTiDBISODate) || out.ConfirmedRows != 0 || out.DurableCursor != nil {
				t.Fatal("earlier invalid row", err, out.ConfirmedRows)
			}
			exec("UPDATE events SET dt='2024-02-29' WHERE id=2")
			out, err := run("late")
			var left string
			if err != nil || out.ConfirmedRows != 3 || c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left) != nil || left != "11,12,13" {
				t.Fatal("execution order or fences", left, err, out.ConfirmedRows)
			}
		})
	}
}
