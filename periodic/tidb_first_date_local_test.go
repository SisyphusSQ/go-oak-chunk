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
			Window: Window{Unlimited: true}, Plan: p, Writer: writer, Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second}, NextNumber: 1, UseFreshGroupReadTimeout: fresh}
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
	p := plan(fast, 1)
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
	if err != nil || json.Unmarshal(raw, &copyPlan) != nil || copyPlan.firstRead != 0 || copyPlan.firstGroup.Valid {
		t.Fatal("serialized transient evidence")
	}
	for _, tc := range []string{"serialized", "resume", "short"} {
		writer, err := engine.Acquire(ctx, c, p.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		zero := int64(0)
		req := TiDBRequest{
			Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
			Plan:    p, Writer: writer, Window: Window{Unlimited: true}, NextNumber: 1, UseFreshGroupReadTimeout: true,
			Remaining: Limits{BatchSize: 1, Rows: &zero, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second},
		}
		switch tc {
		case "serialized":
			req.Plan = copyPlan
		case "resume":
			req.Resume, req.NextNumber, req.Confirmed = first.DurableCursor, 2, 1
		case "short":
			req.Remaining.Statement = 3 * time.Second
		}
		r, err := engine.NewRun(ctx, c, req, newTiDBFixture(t).hooks)
		if err != nil || r.(*tidbRun).plan.firstRead != 0 {
			t.Fatal("fresh budget leaked", tc, err)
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
	if miss.Digest != full.Digest || miss.Count.Rows != 1 || miss.ScanStats.Requests != full.ScanStats.Requests+2 {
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
