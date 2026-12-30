package periodic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestTiDBFirstDateLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32) NOT NULL,dt VARCHAR(32),x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES (10,'middle','2025-12-01',1),(11,'middle','2025-12-01',2),(12,'middle','2025-12-02',0),(13,'next','2026-02-01',0),(14,'next',NULL,0)")
	engine := TiDBEngine{CompactChecks: true}
	s := groupSpec()
	cfg := s.TiDBScan
	cfg.GroupDatePrefix, cfg.SampleFromHigh = true, true
	cfg.RequestsPerSec, cfg.FirstPageReadTimeout = 1000, 5*time.Second
	cfg.GroupReadTimeout = 5 * time.Second
	v := TiDBPreview{HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, ProbeGroupDate: true, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	plan := func(opts TiDBPreview, capRows int64) TiDBPlan {
		t.Helper()
		p, err := engine.PlanWithPreview(ctx, c, s, CountRequest{Cap: capRows, Timeout: 10 * time.Second}, opts)
		if err != nil || p.Index != "by_time" {
			t.Fatal("grouped preview", err, p.Fallback)
		}
		return p
	}
	old := plan(v, 1)
	// Obtain the split from an actual acknowledged page.
	run := func(p TiDBPlan, one bool, fault string, fresh bool) (Result, error) {
		t.Helper()
		writer, err := engine.Acquire(ctx, c, p.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
			Window: Window{Unlimited: true}, Plan: p, Writer: writer, Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second}, NextNumber: 1, UseFreshGroupReadTimeout: fresh,
			UseProbedGroupReadTimeout: true, UseContinuedGroupReadTimeout: true, ShareGroupPreviewBudget: true,
			UseExtendedGroupReadTimeout: true, UseDateReadAhead: true}
		if one {
			n := int64(1)
			req.Remaining.Rows = &n
		}
		f := newTiDBFixture(t)
		f.fault = fault
		r, err := engine.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		if r.(*tidbRun).plan.probeHit != (fresh && p.probeHit) || !r.(*tidbRun).plan.previewDeadline.IsZero() != (fresh && !p.previewDeadline.IsZero()) {
			t.Fatal("wrong execution evidence")
		}
		if r.(*tidbRun).extendFirst != (fresh && !p.previewDeadline.IsZero()) {
			t.Fatal("unexpected preview time sharing")
		}
		if d := r.(*tidbRun).plan.firstRead; fresh && d != 8*time.Second || !fresh && d != 0 {
			t.Fatal("wrong fresh budget", d)
		}
		return r.Run(ctx)
	}
	first, err := run(old, true, "", false)
	if err != nil || first.DurableCursor == nil || first.ConfirmedRows != 1 {
		t.Fatal("first receipt", err, first.ConfirmedRows)
	}
	// Vary only the previous timing signal on the same real receipt.
	old.ScanStats.MaxLatency = 250*time.Millisecond - 1
	v.FirstGroup = old.FirstGroupHint(*first.DurableCursor)
	if v.FirstGroup == nil {
		t.Fatal("no valid probe")
	}
	normal := plan(v, 1)
	fast := v
	fast.FirstGroupReadTimeout = 8 * time.Second
	fast.ProbeFirstDate = true
	if cheap := plan(fast, 1); cheap.Digest != normal.Digest || cheap.ScanStats.Requests != normal.ScanStats.Requests {
		t.Fatal("extra reads on a fast scan")
	}
	old.ScanStats.MaxLatency = 250 * time.Millisecond
	fast.FirstGroup = old.FirstGroupHint(*first.DurableCursor)
	shared := fast
	shared.ExtendFirstGroupSeek, shared.UseRemainingGroupBudget, shared.GroupDiscoveryTimeout = true, true, 10*time.Second
	p := plan(shared, 1)
	plain := plan(fast, 1)
	if p.previewDeadline.IsZero() || !plain.previewDeadline.IsZero() || p.Digest != plain.Digest || p.ScanStats.Requests != plain.ScanStats.Requests {
		t.Fatal("preview budget changed the plan")
	}
	// The extra execution-plan check is counted. Only the narrow page is read.
	if p.Digest != normal.Digest || p.Count.State != "at_least" || p.Count.Rows != 1 || p.ScanStats.Requests != normal.ScanStats.Requests+1 || p.ScanStats.Rows != normal.ScanStats.Rows {
		t.Fatal("probe did not hit", normal.ScanStats, p.ScanStats)
	}
	if a, b := plan(fast, 5), plan(v, 5); a.Count.State != "exact" || a.Count.Rows != 2 || a.Digest != b.Digest || a.ScanStats.Requests != b.ScanStats.Requests {
		t.Fatal("exact count changed")
	}
	cold := fast
	cold.VerifyISO = nil
	if plan(cold, 1).firstGroup.Valid {
		t.Fatal("cold hint")
	}
	raw, err := json.Marshal(p)
	var copyPlan TiDBPlan
	if !p.probeHit || normal.probeHit || err != nil || json.Unmarshal(raw, &copyPlan) != nil || copyPlan.firstRead != 0 || copyPlan.firstGroup.Valid || copyPlan.probeHit || !copyPlan.previewDeadline.IsZero() {
		t.Fatal("serialized transient evidence")
	}
	for _, tc := range []string{"serialized", "resume", "short", "off", "no_fresh", "smaller_preview", "no_share", "no_continuation"} {
		writer, err := engine.Acquire(ctx, c, p.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		zero := int64(0)
		req := TiDBRequest{
			Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
			Plan:    p, Writer: writer, Window: Window{Unlimited: true}, NextNumber: 1, UseFreshGroupReadTimeout: true,
			Remaining:                 Limits{BatchSize: 1, Rows: &zero, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second},
			UseProbedGroupReadTimeout: true, UseContinuedGroupReadTimeout: true, ShareGroupPreviewBudget: true,
			UseExtendedGroupReadTimeout: true, UseDateReadAhead: true,
		}
		var want time.Duration
		switch tc {
		case "off":
			req.UseProbedGroupReadTimeout = false
			want = 8 * time.Second
		case "no_share":
			req.ShareGroupPreviewBudget = false
			want = 8 * time.Second
		case "no_continuation":
			req.UseContinuedGroupReadTimeout = false
			want = 8 * time.Second
		case "no_fresh":
			req.UseFreshGroupReadTimeout = false
		case "smaller_preview":
			lower := fast
			lower.FirstGroupReadTimeout = 7 * time.Second
			req.Plan = plan(lower, 1)
			want = 7 * time.Second
		case "serialized":
			req.Plan = copyPlan
		case "resume":
			req.Resume, req.NextNumber, req.Confirmed = first.DurableCursor, 2, 1
		case "short":
			req.Remaining.Statement = 3 * time.Second
		}
		r, err := engine.NewRun(ctx, c, req, newTiDBFixture(t).hooks)
		if err != nil || r.(*tidbRun).plan.firstRead != want || r.(*tidbRun).plan.probeHit != (tc == "no_share" || tc == "no_continuation") || !r.(*tidbRun).plan.previewDeadline.IsZero() {
			t.Fatal("fresh budget leaked", tc, err)
		}
		if r.(*tidbRun).extendFirst || (tc == "resume" || tc == "serialized" || tc == "short" || tc == "no_fresh" || tc == "no_continuation") && r.(*tidbRun).dateAhead != nil {
			t.Fatal("fresh optimization leaked", tc)
		}
		if out, err := r.Run(ctx); err != nil || out.Batches != 0 {
			t.Fatal("unexpected work", tc, err)
		}
	}
	// A vanished suffix cannot prove an empty group. A newly inserted earlier
	// group must be found before using the hint.
	exec("UPDATE events SET dt='2025-01-01' WHERE g='middle'")
	miss := plan(fast, 1)
	full := plan(v, 1)
	if miss.probeHit || miss.Digest != full.Digest || miss.Count.Rows != 1 || miss.ScanStats.Requests != full.ScanStats.Requests+2 {
		t.Fatal("empty probe skipped older rows", miss.ScanStats, full.ScanStats)
	}
	exec("INSERT INTO events VALUES (3,'before','2025-03-02',0)")
	if a, b := plan(fast, 1), plan(v, 1); a.Digest != b.Digest || a.ScanStats.Requests != b.ScanStats.Requests {
		t.Fatal("earlier group")
	}
	exec("INSERT INTO events VALUES (2,'before','2025-02-29',0),(4,'middle','2024-01-01',0),(15,'middle','2025-01-01',0)")
	// Both rows and groups older than the preview must pass the full read.
	out, err := run(p, false, "", true)
	if !errors.Is(err, ErrTiDBISODate) || out.DurableCursor != nil || out.ConfirmedRows != 0 {
		t.Fatal("invalid earlier row", err)
	}
	exec("DELETE FROM events WHERE id=2")
	out, err = run(p, false, "before_commit", false)
	if err == nil || out.DurableCursor != nil || out.ConfirmedRows != 0 {
		t.Fatal("revoked", err)
	}
	out, err = run(p, false, "", true)
	if err != nil || out.ConfirmedRows != 4 || out.Reason != oak.ControlledExhausted {
		t.Fatal("lost earlier rows", err, out.ConfirmedRows)
	}
	var left string
	if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "13,14,15" {
		t.Fatal("cutoff, NULL or high key changed", err, left)
	}
}

// Cover a fast preview followed by multiple real receipts in the same group.
// Adding a row before the hinted date must not narrow the next execution.
func TestTiDBFirstDateProgressLocal(t *testing.T) {
	t.Run("multiple", func(t *testing.T) { testFirstDateProgress(t, false) })
	t.Run("single", func(t *testing.T) { testFirstDateProgress(t, true) })
}

func testFirstDateProgress(t *testing.T, single bool) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED, g VARCHAR(32) NOT NULL, dt VARCHAR(32), x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES(1,'first','2025-01-01',1),(2,'first','2025-02-01',2),(3,'first','2025-03-01',3),(4,'first','2025-04-01',4)")
	if !single {
		exec("INSERT INTO events VALUES(5,'next','2026-02-01',5)")
	}
	s := groupSpec()
	s.TiDBScan.GroupDatePrefix, s.TiDBScan.SampleFromHigh = true, true
	s.TiDBScan.PageRows, s.TiDBScan.RequestsPerSec = 2, 1000
	s.TiDBScan.FirstPageReadTimeout = 5 * time.Second
	e := TiDBEngine{CompactChecks: true}
	opts := TiDBPreview{ProbeHighGroup: true, HighReadTimeout: 3 * time.Second, ProbeGroupDate: true, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	preview := func(o TiDBPreview) TiDBPlan {
		t.Helper()
		p, err := e.PlanWithPreview(ctx, c, s, CountRequest{Cap: 1, Timeout: 10 * time.Second}, o)
		if err != nil || p.Index != "by_time" || p.Count.State != "at_least" || p.Count.Rows != 1 {
			t.Fatal("unexpected preview", err, p.Count, p.Fallback)
		}
		return p
	}
	run := func(p TiDBPlan, name string, rows int64) Result {
		t.Helper()
		w, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{Binding: Binding{TaskID: "task", RunID: name, UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Window: Window{Unlimited: true}, Plan: p, Writer: w, Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second, Rows: &rows}, NextNumber: 1}
		r, err := e.NewRun(ctx, c, req, newTiDBFixture(t).hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := r.Run(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	prev := preview(opts)
	old := run(prev, "previous", 3)
	if old.ConfirmedRows != 3 || old.DurableCursor == nil || old.Batches != 2 {
		t.Fatal("no multi-page receipt", old.ConfirmedRows, old.Batches)
	}
	prev.ScanStats.MaxLatency = tidbSlowScan - 1
	opts.FirstGroup = prev.FirstGroupHint(*old.DurableCursor)
	if single {
		if opts.FirstGroup != nil || prev.ScanStats.Groups != 1 {
			t.Fatal("single-group receipt became a split")
		}
		opts.FirstGroup = prev.SingleGroupDateHint(*old.DurableCursor)
	} else if prev.SingleGroupDateHint(*old.DurableCursor) != nil {
		t.Fatal("unexpected single-group evidence")
	}
	if opts.FirstGroup == nil {
		t.Fatal("missing group")
	}
	exec("INSERT INTO events VALUES(0,'first','2024-12-01',0)")
	full := preview(opts)
	opts.ProbeFirstDate = true
	hit := preview(opts)
	if single {
		plain := opts
		plain.FirstGroup = nil
		if !hit.probeHit || !hit.dateOnly || full.ScanStats.Requests != preview(plain).ScanStats.Requests {
			t.Fatal("single-group probe changed discovery")
		}
		cold := opts
		cold.VerifyISO = nil
		if p := preview(cold); p.probeHit || p.dateOnly || p.firstGroup.Valid {
			t.Fatal("unverified probe")
		}
		exec("UPDATE events SET dt='2024-01-01' WHERE id=4")
		if miss := preview(opts); miss.probeHit || miss.ScanStats.Requests != full.ScanStats.Requests+2 {
			t.Fatal("vanished suffix did not check the whole group")
		}
		exec("UPDATE events SET dt='2025-04-01' WHERE id=4")
		exec("INSERT INTO events VALUES(-1,'before','2025-01-01',1)")
		if earlier := preview(opts); earlier.probeHit || earlier.ScanStats.Groups != 2 {
			t.Fatal("new earlier group was ignored")
		}
		exec("DELETE FROM events WHERE id=-1")
	}
	if hit.Digest != full.Digest || hit.ScanStats.Requests != full.ScanStats.Requests+1 || hit.ScanStats.Rows != full.ScanStats.Rows {
		t.Fatal("probe not retained", hit.ScanStats, full.ScanStats)
	}
	out := run(hit, "fresh", 10)
	var left int
	if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE g='first'").Scan(&left); err != nil || left != 0 || out.ConfirmedRows != 2 || out.Reason != oak.ControlledExhausted {
		t.Fatal("execution skipped earlier rows", err, left, out.ConfirmedRows, out.Reason)
	}
}
