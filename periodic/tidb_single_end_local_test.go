package periodic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestTiDBSingleGroupEndLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(stmt string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32) NOT NULL, dt VARCHAR(32),x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES (1,'a','2025-10-01',1),(2,'a','2025-10-02',2),(3,'a','2025-10-03',3),(4,'a','2025-10-04',4),(10,'a','2027-01-01',0)")
	e := TiDBEngine{CompactChecks: true}
	s := groupSpec()
	cfg := s.TiDBScan
	cfg.SampleFromHigh, cfg.GroupDatePrefix, cfg.PageRows, cfg.RequestsPerSec = true, true, 2, 1000
	cfg.FirstPageReadTimeout, cfg.GroupReadTimeout = 5*time.Second, 5*time.Second
	v := TiDBPreview{
		HighReadTimeout: 8 * time.Second, GroupDiscoveryTimeout: 10 * time.Second, FirstGroupReadTimeout: 8 * time.Second,
		ProbeHighGroup: true, ProbeFirstDate: true, ProbeGroupDate: true, ExtendFirstGroupSeek: true, UseRemainingGroupBudget: true,
		VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil },
	}
	count := CountRequest{Cap: 1, Timeout: 10 * time.Second}
	plan := func(opts TiDBPreview, positive bool) TiDBPlan {
		t.Helper()
		p, err := e.PlanWithPreview(ctx, c, s, count, opts)
		if err != nil || p.Index != "by_time" || len(p.GroupColumns) != 2 || p.ScanStats == nil {
			t.Fatal("plan", err)
		}
		if positive && (p.Count.State != "at_least" || p.Count.Rows != 1) || !positive && (p.Count.State != "exact" || p.Count.Rows != 0) {
			t.Fatal("count", p.Count)
		}
		return p
	}
	run := func(p TiDBPlan, name string) (Result, error) {
		t.Helper()
		w, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
		if err != nil {
			t.Fatal(err)
		}
		req := TiDBRequest{
			Binding: Binding{TaskID: "task", RunID: name, UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}, Window: Window{Unlimited: true},
			Plan: p, Writer: w, Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 5 * time.Second, Receipt: time.Second},
			NextNumber: 1, UseFreshGroupReadTimeout: true, UseProbedGroupReadTimeout: true, UseContinuedGroupReadTimeout: true,
		}
		r, err := e.NewRun(ctx, c, req, newTiDBFixture(t).hooks)
		if err != nil {
			t.Fatal(err)
		}
		return r.Run(ctx)
	}
	old := plan(v, true)
	done, err := run(old, "previous")
	if err != nil || done.DurableCursor == nil || done.Batches != 3 || done.ConfirmedRows != 4 {
		t.Fatal("group end", err)
	}
	use := v
	use.FirstGroup = old.SingleGroupEndHint(*done.DurableCursor)
	if use.FirstGroup == nil {
		t.Fatal("missing hint")
	}
	empty := plan(v, false)
	if same := plan(use, false); same.probeHit || same.ScanStats.Requests != empty.ScanStats.Requests || same.Digest != empty.Digest {
		t.Fatal("same day")
	}
	s.CutoffUTC = s.CutoffUTC.AddDate(0, 0, 1)
	if miss := plan(use, false); miss.probeHit || miss.ScanStats.Requests != empty.ScanStats.Requests+2 {
		t.Fatal("clean miss must read the full range")
	}
	exec("INSERT INTO events VALUES(5,'a','2024-01-01',5)")
	if backfill := plan(use, true); backfill.probeHit {
		t.Fatal("backfill in narrow range")
	}
	exec("INSERT INTO events VALUES(6,'a','2026-01-02 23:59:59',6)")
	full, hit := plan(v, true), plan(use, true)
	if !hit.probeHit || hit.Digest != full.Digest || hit.ScanStats.Requests != full.ScanStats.Requests+1 {
		t.Fatal("no verified hit")
	}
	raw, err := json.Marshal(hit)
	var restored TiDBPlan
	if err != nil || json.Unmarshal(raw, &restored) != nil || restored.probeHit || restored.firstGroup.Valid {
		t.Fatal("serialized hint")
	}
	cold := use
	cold.VerifyISO = nil
	if plan(cold, true).probeHit {
		t.Fatal("unverified evidence")
	}
	exec("INSERT INTO events VALUES(7,'other','2025-08-03',7)")
	if multi := plan(use, true); multi.probeHit || multi.ScanStats.Groups != 2 {
		t.Fatal("not a singleton")
	}
	exec("DELETE FROM events WHERE id=7")
	exec("INSERT INTO events VALUES(7,'a','2024-02-31',7)")
	if bad, err := run(hit, "malformed"); !errors.Is(err, ErrTiDBISODate) || bad.ConfirmedRows != 0 {
		t.Fatal("invalid historical date", err, bad.ConfirmedRows)
	}
	exec("DELETE FROM events WHERE id=7")
	exec("INSERT INTO events VALUES(8,'a','2026-01-03',8)")
	res, err := run(plan(use, true), "fresh")
	var kept string
	if err != nil || res.ConfirmedRows != 2 || c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&kept) != nil || kept != "8,10" {
		t.Fatal("late or protected row", err, res.ConfirmedRows)
	}
}
