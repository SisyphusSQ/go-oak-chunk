package periodic

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestTiDBFirstGroupLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32), dt VARCHAR(32), x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES (1,'middle','2025-12-01',1),(2,'next','2025-12-01',2),(3,'tail','2025-12-02',1),(4,'tail','2026-02-01',0),(12,'z',NULL,0)")
	engine := TiDBEngine{CompactChecks: true}
	spec := groupSpec()
	spec.TiDBScan.GroupDatePrefix = true
	spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second
	spec.TiDBScan.SampleFromHigh = true
	spec.TiDBScan.RequestsPerSec = 1000
	v := TiDBPreview{HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	count := CountRequest{Cap: 20, Timeout: 5 * time.Second}
	plan := func(opt TiDBPreview) TiDBPlan {
		t.Helper()
		p, err := engine.PlanWithPreview(ctx, c, spec, count, opt)
		if err != nil || p.Index != "by_time" || p.Count.State != "exact" {
			t.Fatal("grouped preview", err, p.Fallback)
		}
		return p
	}
	baseline := plan(v)
	raw, err := json.Marshal(baseline)
	var old TiDBPlan
	if err != nil || json.Unmarshal(raw, &old) != nil || old.ScanStats.Groups != 4 {
		t.Fatal("history")
	}
	pos := tidbPosition{ordinal: 1, id: []byte("1")}
	pos.fields[0] = sql.NullString{String: "middle", Valid: true}
	pos.fields[1] = sql.NullString{String: "2025-12-01", Valid: true}
	cur := Cursor{Number: 1, Confirmed: 1, Version: old.Version, RunID: "earlier", Digest: old.Digest, Key: pos.cursor().Key}
	v.FirstGroup = old.FirstGroupHint(cur)
	if v.FirstGroup == nil {
		t.Fatal("missing prior split")
	}
	bad := cur
	bad.Digest = "other"
	if old.FirstGroupHint(bad) != nil {
		t.Fatal("wrong digest")
	}
	bad = cur
	bad.Key = pos.cursor().Key
	bad.Key[0] = []byte("row/2")
	if old.FirstGroupHint(bad) != nil {
		t.Fatal("not the first group")
	}
	bad.Key[0] = []byte("row/1")
	bad.Key[1] = []byte{0}
	if old.FirstGroupHint(bad) != nil {
		t.Fatal("NULL group")
	}
	bad.Key[1] = []byte("\x01not simple")
	if old.FirstGroupHint(bad) != nil {
		t.Fatal("noncanonical group")
	}
	old.ScanStats.Groups = 1
	if old.FirstGroupHint(cur) != nil {
		t.Fatal("single group")
	}
	old.ScanStats.Groups = 4
	old.Shape = "changed"
	if old.FirstGroupHint(cur) != nil || v.FirstGroup.forPlan(old).Valid {
		t.Fatal("shape drift")
	}
	old.Shape = baseline.Shape
	old.Spec.Target.TableID += "9"
	if v.FirstGroup.forPlan(old).Valid {
		t.Fatal("target drift")
	}
	old.Spec.Target = baseline.Spec.Target
	cold := v
	cold.VerifyISO = nil
	if plan(cold).firstGroup.Valid {
		t.Fatal("cold split")
	}
	v.HighKeyHint = "12"
	p := plan(v)
	if p.Digest != baseline.Digest || p.Count.Rows != 3 || p.ScanStats.Groups != 4 || p.ScanStats.Requests != baseline.ScanStats.Requests ||
		!p.firstGroup.Valid || p.firstGroup.String != "middle" {
		t.Fatal("group coverage", p.ScanStats, baseline.ScanStats)
	}
	// Check the server's ordered range, including the exclusive upper end.
	query, seed, err := p.groupSeek(ctx, c, newTiDBLimiter(p.Spec.TiDBScan, time.Second, nil), nil, false, "3000", false, false)
	if err != nil || !seed.prefixOnly || query.lower != `["","middle")` {
		t.Fatal("unexpected first-group plan", err)
	}
	raw, err = json.Marshal(p)
	var saved TiDBPlan
	if err != nil || bytes.Contains(raw, []byte("middle")) || json.Unmarshal(raw, &saved) != nil || saved.firstGroup.Valid || saved.Digest != p.Digest {
		t.Fatal("probe leaked")
	}
	spec.CutoffUTC = spec.CutoffUTC.Add(24 * time.Hour)
	if !plan(v).firstGroup.Valid {
		t.Fatal("new natural cutoff")
	}
	// A vanished hint consumes at most an empty probe. Later groups still count.
	exec("DELETE FROM events WHERE id=1")
	if again := plan(v); again.Count.Rows != 2 || again.ScanStats.Groups != 4 {
		t.Fatal("missed successor")
	}
	exec("INSERT INTO events VALUES (5,'alpha','2025-12-01',1),(6,'z','2025-12-01',2),(7,NULL,'2025-12-02',3),(8,'','2025-12-01',4),(13,'middle','2025-12-01',5)")
	if again := plan(v); again.Count.Rows != 7 || again.ScanStats.Groups != 7 {
		t.Fatal("early, empty or NULL group not discovered", again.Count, again.ScanStats)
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
	exec("INSERT INTO events VALUES (9,NULL,'2025-02-29',0)")
	for _, fault := range []string{"dirty", "before_commit", ""} {
		if fault == "before_commit" {
			exec("DELETE FROM events WHERE id=9")
		}
		f := newTiDBFixture(t)
		if fault == "before_commit" {
			f.fault = fault
		}
		run, err := engine.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := run.Run(ctx)
		if fault == "dirty" {
			if !errors.Is(err, ErrTiDBISODate) || out.DurableCursor != nil || out.ConfirmedRows != 0 {
				t.Fatal("invalid date accepted", err)
			}
		} else if fault != "" {
			if err == nil || out.DurableCursor != nil || out.ConfirmedRows != 0 {
				t.Fatal("advanced on failure", err)
			}
		} else if err != nil || out.ConfirmedRows != 6 || out.Reason != oak.ControlledExhausted {
			t.Fatal("dynamic scan", err, out.ConfirmedRows)
		}
	}
	var left string
	if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "4,12,13" {
		t.Fatal("retained set changed", err, left)
	}
	exec("ALTER TABLE events ALTER INDEX by_time INVISIBLE")
	if _, err = engine.NewRun(ctx, c, req, newTiDBFixture(t).hooks); !errors.Is(err, ErrStructure) {
		t.Fatal("index changed", err)
	}
}
