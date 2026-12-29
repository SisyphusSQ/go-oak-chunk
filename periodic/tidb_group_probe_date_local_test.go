package periodic

import (
	"context"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestTiDBGroupDateProbeLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events(id BIGINT PRIMARY KEY CLUSTERED, g VARCHAR(22), dt VARCHAR(32), x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES(1,'a','2026-01-02',1),(2,'b','2026-01-02',2),(3,'c','2026-01-03',3),(4,'d','2026-01-02',4),(5,'e','2026-01-02 00:00:00',5),(6,'f','2026-01-05',6)")
	e := TiDBEngine{CompactChecks: true}
	s := groupSpec()
	s.TiDBScan.SampleFromHigh = true
	s.TiDBScan.GroupDatePrefix = true
	s.TiDBScan.RequestsPerSec = 1000
	s.TiDBScan.GroupReadTimeout = 5 * time.Second
	s.TiDBScan.FirstPageReadTimeout = 5 * time.Second
	count := CountRequest{Cap: 1, Timeout: 5 * time.Second}
	preview := TiDBPreview{HighReadTimeout: 3 * time.Second, ProbeHighGroup: true, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	run := func(on bool) (TiDBPlan, error) {
		v := preview
		v.ProbeGroupDate = on
		return e.PlanWithPreview(ctx, c, s, count, v)
	}
	extended := func(useRemainder bool) (TiDBPlan, error) {
		v := preview
		v.ProbeGroupDate = true
		v.FirstGroupReadTimeout = 8 * time.Second
		v.GroupDiscoveryTimeout = 10 * time.Second
		v.ExtendFirstGroupSeek = true
		req := count
		if useRemainder {
			v.UseRemainingGroupBudget = true
			req.Timeout = 10 * time.Second
		}
		return e.PlanWithPreview(ctx, c, s, req, v)
	}
	check := func(want int64, saved int64) TiDBPlan {
		t.Helper()
		before, err := run(false)
		if err != nil || before.Index != "by_time" || before.Count.Rows != want || before.Fallback != "" {
			t.Fatal("baseline", err, before.Count, before.Fallback)
		}
		after, err := run(true)
		if err != nil || after.Digest != before.Digest || after.Count.State != before.Count.State || after.Count.Rows != want || after.ScanStats.Groups != before.ScanStats.Groups || before.ScanStats.Requests-after.ScanStats.Requests != saved {
			t.Fatal("mismatch", err, before.ScanStats, after.ScanStats)
		}
		for _, useRemainder := range []bool{false, true} {
			longer, err := extended(useRemainder)
			if err != nil || longer.Digest != after.Digest || longer.ScanStats.Requests != after.ScanStats.Requests || longer.ScanStats.Groups != after.ScanStats.Groups ||
				longer.Count.Rows != want || longer.Count.State != after.Count.State || longer.firstRead != 8*time.Second {
				t.Fatal("read budget changed the preview", err, after.ScanStats, longer.ScanStats)
			}
		}
		return after
	}
	p := check(0, 6)
	if p.Count.State != "exact" || p.ScanStats.Groups != 6 {
		t.Fatal(p.Count, p.ScanStats)
	}
	// A later group can contain an older date than its peers. Neither the
	// newest handle nor a previously empty preview can rule that out.
	exec("INSERT INTO events VALUES(7,'f','2025-12-31',7)")
	if check(1, 5).Count.State != "at_least" {
		t.Fatal("missed last group")
	}
	exec("INSERT INTO events VALUES(8,'a',NULL,8),(9,'a','2025-12-01',9)")
	check(1, 0)
	exec("DELETE FROM events WHERE id>6")
	exec("INSERT INTO events VALUES(10,NULL,'2026-01-02',10),(11,'','2026-01-02',11),(12,'b',NULL,12),(13,'f','2026-01-05',13)")
	check(0, 7)
	exec("INSERT INTO events VALUES(14,NULL,'2025-12-01',14)")
	check(1, 0)
	exec("DELETE FROM events WHERE id>6")
	// The high group may replace a greater value from the complement.
	// The returned date cannot prove that the substituted group is empty.
	exec("INSERT INTO events VALUES(15,'a','2025-12-01',15)")
	check(1, 0)
	exec("UPDATE events SET dt='2025-02-30' WHERE id=15")
	if _, err := run(true); !errors.Is(err, ErrTiDBISODate) {
		t.Fatal("invalid candidate", err)
	}
	for _, useRemainder := range []bool{false, true} {
		if _, err := extended(useRemainder); !errors.Is(err, ErrTiDBISODate) {
			t.Fatal("invalid candidate with extended preview", err)
		}
	}
	exec("DELETE FROM events WHERE id=15")
	s.TiDBScan.MaxGroups = 5
	over, err := run(true)
	if err != nil || over.Index != "PRIMARY" || over.Fallback != "group_limit" {
		t.Fatal("group limit", err, over.Fallback)
	}
}

func TestTiDBGroupDateProbeExecutionLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events(id BIGINT PRIMARY KEY CLUSTERED, g VARCHAR(22) NOT NULL, dt VARCHAR(32), KEY by_time(g,dt)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	exec("INSERT INTO events VALUES (1,'a','2026-01-02'),(9,'b','2025-12-01')")
	e := TiDBEngine{CompactChecks: true}
	s := groupSpec()
	s.TiDBScan.SampleFromHigh, s.TiDBScan.GroupDatePrefix = true, true
	s.TiDBScan.RequestsPerSec = 1000
	v := TiDBPreview{ProbeGroupDate: true, VerifyISO: func(context.Context, TiDBISOCheck) (bool, error) { return true, nil }}
	p, err := e.PlanWithPreview(ctx, c, s, CountRequest{Cap: 1, Timeout: 5 * time.Second}, v)
	if err != nil || p.Index != "by_time" || p.Count.Rows != 1 || p.ScanStats.Groups != 2 {
		t.Fatal("preview", err, p.Index, p.Count)
	}
	w, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
	if err != nil {
		t.Fatal(err)
	}
	req := TiDBRequest{
		Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
		Window:  Window{Unlimited: true}, Plan: p, Writer: w, NextNumber: 1,
		Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 3 * time.Second, Receipt: time.Second},
	}
	run := func(fault string) (Result, error) {
		t.Helper()
		f := newTiDBFixture(t)
		f.fault = fault
		if fault == "receipt" {
			// A group-end receipt has no effect. Lose the response only
			// when the next group's deletion has actually committed.
			record := f.hooks.AfterCommit
			f.hooks.AfterCommit = func(ctx context.Context, r Receipt) error {
				f.fault = ""
				if r.CommittedRows > req.Confirmed {
					f.fault = fault
				}
				return record(ctx, r)
			}
		}
		r, err := e.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		return r.Run(ctx)
	}
	// A group proven empty during preview must still be read at execution.
	// A new high handle is outside this run even when its date is old.
	exec("INSERT INTO events VALUES (2,'a','2025-02-29'),(3,'a','2025-01-03'),(10,'a','2025-01-01')")
	if out, err := run(""); !errors.Is(err, ErrTiDBISODate) || out.DurableCursor != nil || out.ConfirmedRows != 0 {
		t.Fatal("invalid date", out, err)
	}
	exec("UPDATE events SET dt='2025-01-03' WHERE id=2")
	for _, fault := range []string{"lease", "before_commit"} {
		if out, err := run(fault); err == nil || out.ConfirmedRows != 0 || out.DurableCursor != nil {
			t.Fatal("advanced after guard failure", out, err)
		}
	}
	quota := int64(2)
	req.Remaining.Rows = &quota
	out, err := run("")
	if err != nil || out.Reason != oak.ControlledBudgetReached || out.ConfirmedRows != 2 || out.DurableCursor == nil {
		t.Fatal("execution", out, err)
	}
	req.Resume, req.Confirmed, req.NextNumber = out.DurableCursor, 2, out.DurableCursor.Number+1
	req.Remaining.Rows = nil
	req.Binding.Epoch++
	out, err = run("receipt")
	if !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed || out.Effect != Committed || out.ConfirmedRows != 2 {
		t.Fatal("receipt", out, err)
	}
	var left string
	if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "1,10" {
		t.Fatal("unexpected keys", left, err)
	}
	exec("DROP INDEX by_time ON events")
	exec("ALTER TABLE events ADD KEY by_time(g,dt)")
	if _, err = e.NewRun(ctx, c, req, newTiDBFixture(t).hooks); !errors.Is(err, ErrStructure) {
		t.Fatal("replaced index accepted", err)
	}
}
