//go:build goc_mysql_local && (darwin || linux)

package periodic

import (
	"context"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

// This uses only startLocal's private Unix-socket server. Deliberately remove
// the secondary index so that a silent switch to the M1 path cannot pass.
func TestPrimaryLocal(t *testing.T) {
	s := startLocal(t)
	spec := s.table(t, "scan_events", "BIGINT UNSIGNED")
	spec.Strategy = MySQLPrimary
	localExec(t, s.admin, "ALTER TABLE scan_events DROP INDEX idx_ts")
	localExec(t, s.admin, `INSERT INTO scan_events(id,tenant,ts,flag) VALUES
 (1,7,'2026-01-01',1),(2,8,'2024-01-01',1),(7,7,'2025-01-01',1),
 (8,7,'2025-01-01',2),(9,7,'2025-01-01',0),(18446744073709551614,7,'2025-01-01',1)`)
	ctx := context.Background()
	engine := PrimaryEngine{}
	p, err := engine.Plan(ctx, s.admin, spec, CountRequest{Cap: 2, Timeout: 5 * time.Second})
	if err != nil || p.Count.State != "at_least" || p.Count.Rows != 3 || p.Index != "PRIMARY" {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	c, m := s.writer(t, p)
	defer func() {
		if err := engine.Release(ctx, c, m.Writer); err != nil {
			t.Error(err)
		}
	}()
	m.Window = Window{Start: time.Now().UTC().Add(-time.Minute), End: time.Now().UTC().Add(time.Minute)}
	req := PrimaryRequest{MySQLRequest: m, Scan: PrimaryLimits{Span: 3, Rows: 6, Duration: time.Minute}}
	var events localEvents
	var saved PrimaryCursor
	var advances int
	h := PrimaryHooks{MySQLHooks: events.hooks(), Save: func(_ context.Context, e PrimaryEvent) error {
		if e.Phase == PrimaryAdvance {
			advances++
		}
		saved = e.Cursor
		return nil
	}}
	ack := h.AfterCommit
	h.AfterCommit = func(ctx context.Context, r Receipt) error {
		e, ok := PrimaryProgress(ctx)
		if !ok || e.Cursor.Pending || !saved.Pending || e.Cursor.Number != r.Number || e.Cursor.Confirmed != r.CommittedRows {
			t.Fatal("missing primary receipt")
		}
		saved = e.Cursor
		return ack(ctx, r)
	}
	run := func() (Result, error) {
		var runner Runner
		var err error
		if req.EnforceTotalBudget {
			runner, err = engine.NewRun(ctx, c, req, h)
		} else {
			runner, err = engine.NewPacedRun(ctx, c, req, h, 100)
		}

		if err != nil {
			t.Fatal(err)
		}
		return runner.Run(ctx)
	}
	allowance := int64(2)
	req.Remaining.Rows = &allowance
	req.EnforceTotalBudget = true
	if out, err := run(); !errors.Is(err, ErrPrimaryMaxRows) || out.CommittedRows != 0 || len(events.order) != 0 {
		t.Fatalf("breaker %+v %v", out, err)
	}
	req.EnforceTotalBudget = false
	scanPlan, err := engine.PlanForScan(ctx, s.admin, spec, 5*time.Second)
	if err != nil || scanPlan.Digest != p.Digest || scanPlan.Count.State != "not_requested" {
		t.Fatalf("metadata-only plan: %+v %v", scanPlan.Count, err)
	}
	req.Plan = scanPlan
	out, err := run()
	if err != nil || out.CommittedRows != 2 || advances != 1 || saved.After != "8" || saved.High != "18446744073709551614" || saved.Scanned != 4 {
		t.Fatalf("first pass %+v cursor=%+v advances=%d err=%v", out, saved, advances, err)
	}
	localExec(t, s.admin, "INSERT INTO scan_events(id,tenant,ts) VALUES (18446744073709551615,7,'2025-01-01')")
	req.Checkpoint = &saved
	req.Confirmed = saved.Confirmed
	req.NextNumber = saved.Number + 1
	out, err = run()
	if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 3 || saved.Scanned != 6 || !saved.Complete || saved.Pending || events.peak != 1 {
		t.Fatalf("resume %+v cursor=%+v err=%v", out, saved, err)
	}
	if n := localInt(t, s.admin, "SELECT COUNT(*) FROM scan_events WHERE id IN (1,2,9,18446744073709551615)"); n != 4 {
		t.Fatalf("retained=%d", n)
	}
	if n := localInt(t, s.admin, "SELECT COUNT(*) FROM scan_events"); n != 4 {
		t.Fatalf("remaining=%d", n)
	}
	t.Logf("primary rows=%d scanned=%d empty segments=%d, held upper bound=%s, receipts=%d", out.ConfirmedRows, saved.Scanned, advances, saved.High, len(events.receipts))
}

// Compare 100-key segments with a wider empty interval. Both runs use a
// 100-row DELETE budget per statement. Then backfill scattered eligible rows.
func TestPrimaryEmptyPagesLocal(t *testing.T) {
	s := startLocal(t)
	spec := s.table(t, "empty_pages", "INT")
	spec.Strategy = MySQLPrimary
	localExec(t, s.admin, "ALTER TABLE empty_pages DROP INDEX idx_ts, MODIFY ts DATETIME(6) NULL")
	localExec(t, s.admin, "INSERT INTO empty_pages(id,tenant,ts) VALUES (1,7,'2026-01-01')")
	for n := 1; n < 20100; n *= 2 {
		localExec(t, s.admin, "INSERT INTO empty_pages(id,tenant,ts) SELECT id+?,tenant,ts FROM empty_pages WHERE id<=?", n, 20100-n)
	}
	localExec(t, s.admin, "UPDATE empty_pages SET ts=NULL WHERE id=991")
	ctx := context.Background()
	engine := PrimaryEngine{}
	plan, err := engine.PlanForScan(ctx, s.admin, spec, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	run := func(span int64, want int64) int {
		writer, base := s.writer(t, plan)
		defer func() {
			if err := engine.Release(ctx, writer, base.Writer); err != nil {
				t.Error(err)
			}
		}()
		base.Remaining.BatchSize = 100
		base.Remaining.Rows = nil
		var events localEvents
		var advances int
		var cp PrimaryCursor
		hooks := PrimaryHooks{MySQLHooks: events.hooks(), Save: func(_ context.Context, e PrimaryEvent) error {
			if e.Phase == PrimaryAdvance {
				advances++
			}
			cp = e.Cursor
			return nil
		}}
		ack := hooks.AfterCommit
		hooks.AfterCommit = func(ctx context.Context, receipt Receipt) error {
			ev, ok := PrimaryProgress(ctx)
			if !ok || receipt.AffectedRows > 100 || !cp.Pending {
				t.Fatal("lost write fence")
			}
			cp = ev.Cursor
			return ack(ctx, receipt)
		}
		req := PrimaryRequest{MySQLRequest: base, Scan: PrimaryLimits{Span: span, Rows: 100000, Duration: time.Minute}}
		runner, err := engine.NewPacedRun(ctx, writer, req, hooks, 50000)
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		out, err := runner.Run(ctx)
		if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != want || cp.Confirmed != want || !cp.Complete || cp.Pending || cp.After != "20100" || cp.Scanned < 20100 || want == 0 && cp.Scanned != 20100 {
			t.Fatalf("span=%d count=%d checkpoint=%+v err=%v", span, out.ConfirmedRows, cp, err)
		}
		t.Logf("span=%d advances=%d charged=%d deleted=%d elapsed=%s", span, advances, cp.Scanned, out.ConfirmedRows, time.Since(started))
		return advances
	}
	if run(100, 0) != 201 || run(10000, 0) != 3 {
		t.Fatal("unbounded empty page overhead")
	}
	localExec(t, s.admin, "UPDATE empty_pages SET ts='2025-12-31' WHERE id IN (1,200,201,202,20100)")
	localExec(t, s.admin, "UPDATE empty_pages SET tenant=8 WHERE id=201")
	localExec(t, s.admin, "UPDATE empty_pages SET flag=3 WHERE id=202")
	run(10000, 3)
	if localInt(t, s.admin, "SELECT COUNT(*) FROM empty_pages") != 20097 ||
		localInt(t, s.admin, "SELECT COUNT(*) FROM empty_pages WHERE id IN (1,200,20100)") != 0 ||
		localInt(t, s.admin, "SELECT COUNT(*) FROM empty_pages WHERE id IN (201,202,991)") != 3 {
		t.Fatal("incorrect retained rows")
	}
}
