package periodic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestTiDBHighGroupLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32),dt VARCHAR(32),x INT,KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES (1,'middle','2025-12-01',1),(2,'middle','2025-12-01',2),(3,'middle','2025-12-02',1),(4,'middle','2026-02-01',0),(9,'middle',NULL,0)")
	spec := groupSpec()
	spec.TiDBScan.GroupDatePrefix = true
	spec.TiDBScan.SampleFromHigh = true
	spec.TiDBScan.RequestsPerSec = 1000
	engine := TiDBEngine{CompactChecks: true}
	count := CountRequest{Cap: 20, Timeout: 5 * time.Second}
	v := TiDBPreview{HighReadTimeout: 3 * time.Second}
	plan := func(v TiDBPreview) TiDBPlan {
		t.Helper()
		p, err := engine.PlanWithPreview(ctx, c, spec, count, v)
		if err != nil || p.Index != "by_time" || p.Count.State != "exact" {
			t.Fatalf("plan %s %s %v", p.Index, p.Fallback, err)
		}
		return p
	}
	old := plan(v)
	v.ProbeHighGroup = true
	p := plan(v)
	if p.Digest != old.Digest || p.Count.Rows != 3 || p.ScanStats.Groups != 1 || p.ScanStats.Requests+2 != old.ScanStats.Requests {
		t.Fatalf("single group, before %+v after %+v", old.ScanStats, p.ScanStats)
	}
	v.VerifyISO = func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }
	verified := plan(v)
	if verified.Digest != p.Digest || verified.ScanStats.Requests != p.ScanStats.Requests || verified.ScanStats.Rows+4 != p.ScanStats.Rows {
		t.Fatal("unexpected resampling", verified.ScanStats)
	}
	raw, err := json.Marshal(p)
	if err != nil || bytes.Contains(raw, []byte("middle")) {
		t.Fatal("group leaked into plan", err)
	}
	var saved TiDBPlan
	if err = json.Unmarshal(raw, &saved); err != nil || saved.Digest != p.Digest {
		t.Fatal("plan round trip", err)
	}
	writer, err := engine.Acquire(ctx, c, p.Spec.Target, "lease")
	if err != nil {
		t.Fatal(err)
	}
	req := TiDBRequest{
		Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
		Window:  Window{Unlimited: true}, Plan: p, Writer: writer,
		Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 3 * time.Second, Receipt: time.Second}, NextNumber: 1,
	}
	// Changes on both sides of the hint and a higher handle after planning.
	exec("INSERT INTO events VALUES (5,'alpha','2025-12-01',1),(6,'z','2025-12-01',1),(7,NULL,'2025-12-01',1),(8,'','2025-12-01',1),(10,'middle','2025-12-01',1)")
	mixed := plan(v)
	if mixed.Count.Rows != 8 || mixed.ScanStats.Groups != 5 {
		t.Fatal("partial mixed preview", mixed.Count, mixed.ScanStats)
	}
	for _, fault := range []string{"lease", "before_commit", ""} {
		f := newTiDBFixture(t)
		f.fault = fault
		run, err := engine.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := run.Run(ctx)
		if fault != "" {
			if err == nil || out.DurableCursor != nil || out.ConfirmedRows != 0 {
				t.Fatal("unsafe advance", fault, out, err)
			}
		} else if err != nil || out.ConfirmedRows != 7 || out.Reason != oak.ControlledExhausted {
			t.Fatal("mixed run", out, err)
		}
	}
	var left string
	if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "4,9,10" {
		t.Fatal(left, err)
	}
	exec("ALTER TABLE events ALTER INDEX by_time INVISIBLE")
	if _, err = engine.NewRun(ctx, c, req, newTiDBFixture(t).hooks); !errors.Is(err, ErrStructure) {
		t.Fatal("index drift", err)
	}
}

func TestTiDBHighGroupGuardsLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32),dt VARCHAR(32),KEY by_time(g,dt)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	e := TiDBEngine{}
	spec := groupSpec()
	spec.TiDBScan.GroupDatePrefix = true
	spec.TiDBScan.SampleFromHigh = true
	spec.TiDBScan.RequestsPerSec = 1000
	v := TiDBPreview{HighReadTimeout: 3 * time.Second, ProbeHighGroup: true}
	plan := func() (TiDBPlan, error) {
		return e.PlanWithPreview(ctx, c, spec, CountRequest{Cap: 1, Timeout: 5 * time.Second}, v)
	}
	p, err := plan()
	if err != nil || p.HighKey != nil || p.Count.Rows != 0 || p.groupHint().Valid {
		t.Fatal("empty plan", err)
	}
	exec("INSERT INTO events VALUES(1,'a','2025-12-01'),(2,'a','2025-12-02'),(3,'a','2025-12-31'),(5,NULL,NULL)")
	if p, err = plan(); err != nil || p.groupHint().Valid || p.ScanStats.Groups != 2 {
		t.Fatal("NULL group", err)
	}
	exec("UPDATE events SET g='b' WHERE id=5")
	if p, err = plan(); err != nil || p.groupHint().Valid || p.ScanStats.Groups != 2 {
		t.Fatal("mixed sample", err)
	}
	exec("UPDATE events SET g='a',dt='2025-02-29' WHERE id=5")
	if _, err = plan(); !errors.Is(err, ErrTiDBISODate) {
		t.Fatal("invalid sampled date", err)
	}
	exec("UPDATE events SET dt=NULL WHERE id=5")
	p, err = plan()
	if err != nil || !p.groupHint().Valid {
		t.Fatal("missing group", err)
	}
	w, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
	if err != nil {
		t.Fatal(err)
	}
	req := TiDBRequest{
		Binding: Binding{TaskID: "task", RunID: "run", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest},
		Window:  Window{Unlimited: true}, Plan: p, Writer: w, NextNumber: 1,
		Remaining: Limits{BatchSize: 1, RowsPerSec: 500, Statement: 3 * time.Second, Receipt: time.Second},
	}
	// A newly inserted invalid date sorts before the valid candidates.
	exec("INSERT INTO events VALUES(4,'a','2024-02-30')")
	f := newTiDBFixture(t)
	run, err := e.NewRun(ctx, c, req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	out, err := run.Run(ctx)
	if !errors.Is(err, ErrTiDBISODate) || out.DurableCursor != nil || out.ConfirmedRows != 0 || f.receipts != 0 {
		t.Fatal("invalid date admitted", err, out)
	}
	exec("DELETE FROM events WHERE id=4")
	f = newTiDBFixture(t)
	f.fault = "receipt"
	run, err = e.NewRun(ctx, c, req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	out, err = run.Run(ctx)
	var left int
	if qerr := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&left); qerr != nil {
		t.Fatal(qerr)
	}
	if !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed || out.Effect != Committed || out.DurableCursor != nil || out.ConfirmedRows != 0 || f.receipts != 1 || left != 3 {
		t.Fatal("unsafe receipt advance", out, err)
	}
}
