package periodic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestTiDBFirstGroupSetLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	var version string
	if err := c.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	enabled := strings.HasSuffix(version, "-TiDB-v7.1.5") || strings.HasSuffix(version, "-TiDB-v8.5.2")
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	s := groupSpec()
	cfg := s.TiDBScan
	cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
	cfg.GroupReadTimeout, cfg.FirstPageReadTimeout = 5*time.Second, 5*time.Second
	cfg.PageRows, cfg.RequestsPerSec = 2, 1000
	e := TiDBEngine{CompactChecks: true}
	count := CountRequest{Cap: 1, Timeout: 10 * time.Second}
	v := TiDBPreview{
		ProbeHighGroup: true, ProbeGroupDate: true, ProbeFirstDate: true, ExtendFirstGroupSeek: true,
		UseRemainingGroupBudget: true, UnorderedFirstRangeCount: true, UnorderedGroupSetCount: true,
		FirstGroupReadTimeout: 8 * time.Second, HighReadTimeout: 8 * time.Second, GroupDiscoveryTimeout: 10 * time.Second,
		VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
	}
	plan := func(x TiDBPreview, want int64, groups int) TiDBPlan {
		t.Helper()
		p, err := e.PlanWithPreview(ctx, c, s, count, x)
		if err != nil || p.Index != "by_time" || p.ScanStats == nil || int(p.ScanStats.Groups) != groups || p.Count.Rows != want || p.probeHit || p.successorPage != 0 || len(p.successorSplits) != 0 || p.Count.State != map[int64]string{0: "exact", 1: "at_least"}[want] {
			t.Fatal("unexpected first set", groups, p.Index, p.Count, p.ScanStats, err)
		}
		return p
	}
	for _, nullable := range []bool{false, true} {
		null := "NOT NULL"
		if nullable {
			null = "NULL"
		}
		t.Run(null, func(t *testing.T) {
			exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32) " + null + ",dt VARCHAR(32),k INT,KEY by_time(g,dt,k)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
			defer exec("DROP TABLE events")
			exec("SET SESSION tidb_distsql_scan_concurrency=15")
			normal := v
			normal.UnorderedGroupSetCount = false
			for i := 1; i <= 9; i++ {
				exec(fmt.Sprintf("INSERT INTO events VALUES (%d,'g%d','2026-01-02',100)", 100+i, i))
				if i != 2 && i != 4 && i != 8 && i != 9 {
					continue
				}
				a, b := plan(normal, 0, i), plan(v, 0, i)
				stage, _ := b.CountProbe()
				if (stage == "multi") != (enabled && i <= 8) {
					t.Fatalf("unexpected stage %q for %d groups", stage, i)
				}
				extra := b.ScanStats.Requests - a.ScanStats.Requests
				if a.Digest != b.Digest || (!enabled && extra != 0) || (enabled && i <= 8 && extra != 3) {
					t.Fatalf("empty, groups=%d, enabled=%v requests=%d/%d empty=%d/%d", i, enabled, a.ScanStats.Requests, b.ScanStats.Requests, a.ScanStats.EmptyPages, b.ScanStats.EmptyPages)
				}
			}
			exec("DELETE FROM events WHERE id>104")
			exec("SET SESSION tidb_distsql_scan_concurrency=16")
			a, b := plan(normal, 0, 4), plan(v, 0, 4)
			if a.Digest != b.Digest || b.ScanStats.Requests-a.ScanStats.Requests != map[bool]int64{true: 1, false: 0}[enabled] {
				t.Fatal("over ceiling", a.ScanStats, b.ScanStats)
			}
			exec("SET SESSION tidb_distsql_scan_concurrency=15")
			if nullable {
				exec("INSERT INTO events VALUES(80,NULL,'2024-01-01',0)")
				plan(v, 1, 5)
				exec("DELETE FROM events WHERE id=80")
			}
			exec("INSERT INTO events VALUES(77,'g3','2025-01-01',0),(78,'g3','2025-01-02',0)")
			p := plan(v, 1, 4)
			if p.Digest != plan(normal, 1, 4).Digest {
				t.Fatal("set changed digest")
			}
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
			exec("INSERT INTO events VALUES(2,'a','2024-02-31',0),(160,'g1','2024-01-01',0)")
			if out, err := run("dirty"); !errors.Is(err, ErrTiDBISODate) || out.ConfirmedRows != 0 || out.DurableCursor != nil {
				t.Fatal("late group", err, out.ConfirmedRows)
			}
			exec("UPDATE events SET dt='2024-02-29' WHERE id=2")
			out, err := run("fresh")
			var left string
			if err != nil || out.ConfirmedRows != 3 || c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left) != nil || left != "101,102,103,104,160" {
				t.Fatal("late group or fence", left, err, out.ConfirmedRows)
			}
		})
	}
}

func TestTiDBReverseGroupSeekLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	s := groupSpec()
	cfg := s.TiDBScan
	cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
	cfg.GroupReadTimeout, cfg.FirstPageReadTimeout = 5*time.Second, 5*time.Second
	cfg.PageRows, cfg.RequestsPerSec = 2, 1000
	e := TiDBEngine{CompactChecks: true}
	count := CountRequest{Cap: 1, Timeout: 10 * time.Second}
	v := TiDBPreview{
		ProbeHighGroup: true, ProbeGroupDate: true, ProbeFirstDate: true, ExtendFirstGroupSeek: true,
		UseRemainingGroupBudget: true, UnorderedFirstRangeCount: true, UnorderedGroupSetCount: true,
		FirstGroupReadTimeout: 8 * time.Second, HighReadTimeout: 8 * time.Second, GroupDiscoveryTimeout: 10 * time.Second,
		VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
	}
	for _, nullable := range []bool{false, true} {
		null := "NOT NULL"
		if nullable {
			null = "NULL"
		}
		t.Run(null, func(t *testing.T) {
			exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32) " + null + ",dt VARCHAR(32),k INT,KEY by_time(g,dt,k)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
			defer exec("DROP TABLE events")
			exec("SET SESSION tidb_distsql_scan_concurrency=15")
			exec("INSERT INTO events VALUES (101,'g1','2026-01-02',1),(102,'g2','2026-01-02',2),(103,'g3','2026-01-02',3),(104,'g4','2026-01-02',4)")
			exec("INSERT INTO events VALUES (77,'g3','2025-01-01',0),(78,'g3','2025-01-02',0)")
			p, err := e.PlanWithPreview(ctx, c, s, count, v)
			if err != nil || len(p.groupBounds) != 4 || p.Count.State != "at_least" || p.Count.Rows != 1 {
				t.Fatalf("unexpected plan: err=%v bounds=%v count=%+v", err, p.groupBounds, p.Count)
			}
			raw, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			var restored TiDBPlan
			if err := json.Unmarshal(raw, &restored); err != nil || len(restored.groupBounds) != 0 {
				t.Fatalf("groupBounds must never serialize: err=%v bounds=%v", err, restored.groupBounds)
			}
			run := func(name string) (Result, error) {
				t.Helper()
				w, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
				if err != nil {
					t.Fatal(err)
				}
				req := TiDBRequest{
					Binding: Binding{TaskID: "task", RunID: name, UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
					Window:  Window{Unlimited: true}, Plan: p, Writer: w,
					Remaining:                Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second},
					NextNumber:               1,
					UseFreshGroupReadTimeout: true,
					UseReverseGroupSeek:      true,
				}
				r, err := e.NewRun(ctx, c, req, newTiDBFixture(t).hooks)
				if err != nil {
					t.Fatal(err)
				}
				return r.Run(ctx)
			}
			// Vanish g1, insert earlier dirty group 'a', intervening 'g2b', trailing 'g9'.
			exec("DELETE FROM events WHERE id=101")
			exec("INSERT INTO events VALUES (2,'a','2024-02-31',0),(50,'g2b','2025-01-03',0),(90,'g9','2025-01-04',0),(160,'g1','2024-01-01',0)")
			if out, err := run("dirty-early"); !errors.Is(err, ErrTiDBISODate) || out.ConfirmedRows != 0 {
				t.Fatalf("dirty earlier group must fail closed before deleting: err=%v rows=%d", err, out.ConfirmedRows)
			}
			exec("UPDATE events SET dt='2024-02-29' WHERE id=2")
			if nullable {
				exec("INSERT INTO events VALUES (1,NULL,'2025-01-05',0)")
			}
			out, err := run("full-reverse-seek")
			wantRows := int64(5)
			if nullable {
				wantRows = 6
			}
			var left string
			if err != nil || out.ConfirmedRows != wantRows || out.ConfirmedRows != out.CommittedRows ||
				c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left) != nil || left != "102,103,104,160" {
				t.Fatalf("reverse seek mismatch: err=%v rows=%d/%d left=%s", err, out.ConfirmedRows, wantRows, left)
			}
		})
	}
}
