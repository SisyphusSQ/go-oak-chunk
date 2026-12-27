package periodic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestTiDBDatePrefixLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{}
	for _, suffix := range []string{"", ",a,b", ",a,b,n", ",a,b,n,z"} {
		t.Run(fmt.Sprintf("columns_%d", 2+strings.Count(suffix, ",")), func(t *testing.T) {
			exec := func(query string) {
				t.Helper()
				if _, err := c.ExecContext(ctx, query); err != nil {
					t.Fatal(err)
				}
			}

			exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED, g VARCHAR(24), dt VARCHAR(32), a VARCHAR(16), b VARCHAR(16), n BIGINT, z VARBINARY(16), KEY by_time (g,dt" + suffix + ")) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
			defer exec("DROP TABLE events")
			spec := groupSpec()
			spec.TiDBScan.GroupDatePrefix = true
			spec.TiDBScan.PrimaryReadTimeout = 5 * time.Second
			spec.TiDBScan.SampleFromHigh = true
			spec.TiDBScan.RequestsPerSec = 1000
			preview := func() TiDBPlan {
				t.Helper()
				p, err := e.Plan(ctx, c, spec, CountRequest{Cap: 1, Timeout: 5 * time.Second})
				if err != nil || p.Index != "by_time" || len(p.GroupColumns) != 2 || p.Fallback != "" {
					t.Fatalf("plan %s %s %v", p.Index, p.Fallback, err)
				}
				return p
			}
			exec("INSERT INTO events (id,g,dt) VALUES (1,NULL,NULL),(2,'','2026-01-02'),(3,'a','2026-02-01'),(4,'z','2026-01-05')")
			p := preview()
			if p.Count.State != "exact" || p.Count.Rows != 0 {
				t.Fatal(p.Count)
			}
			exec("INSERT INTO events (id,g,dt,a,n) VALUES (5,NULL,'2025-12-01','a',2),(6,'','2025-12-31','a',3),(7,'a  ','2025-12-01','a',2),(8,'a','2025-12-01','b',2),(9,'a','2025-12-01','a',1),(10,'a','2025-12-01','a',1),(11,'a','2025-12-02',NULL,1),(12,'z','2026-01-01','c',1)")
			p = preview()
			if p.Count.State != "at_least" || p.Count.Rows != 1 {
				t.Fatal(p.Count)
			}
			exec("INSERT INTO events (id,g,dt) VALUES (13,'z','2025-12-01')")
			writer, err := e.Acquire(ctx, c, p.Spec.Target, "local-lease")
			if err != nil {
				t.Fatal(err)
			}
			quota := int64(4)
			req := TiDBRequest{
				Binding: Binding{TaskID: "test", RunID: "round", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
				Window:  Window{Unlimited: true}, Plan: p, Writer: writer, NextNumber: 1,
				Remaining: Limits{BatchSize: 2, RowsPerSec: 500, Statement: 3 * time.Second, Receipt: time.Second, Rows: &quota},
			}
			f := newTiDBFixture(t)
			run := func() Result {
				t.Helper()
				runner, err := e.NewRun(ctx, c, req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				out, err := runner.Run(ctx)
				if err != nil || out.Effect == Unknown {
					t.Fatalf("run %+v %v", out, err)
				}
				return out
			}
			out := run()
			if out.Reason != oak.ControlledBudgetReached || out.ConfirmedRows != 4 || out.DurableCursor == nil {
				t.Fatal(out)
			}
			req.Confirmed = 4
			req.Resume = out.DurableCursor
			req.NextNumber = req.Resume.Number + 1
			req.Binding.Epoch++
			req.Remaining.Rows = nil
			blob, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			req = TiDBRequest{}
			if err = json.Unmarshal(blob, &req); err != nil {
				t.Fatal(err)
			}
			out = run()
			if out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 8 {
				t.Fatal(out)
			}
			var left string
			if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "1,2,3,4,13" {
				t.Fatal(left, err)
			}
			exec("ALTER TABLE events ALTER INDEX by_time INVISIBLE")
			if _, err = e.NewRun(ctx, c, req, f.hooks); !errors.Is(err, ErrStructure) {
				t.Fatal("index drift", err)
			}
		})
	}
}

// Change only a fresh plan. A stale cursor or failed callback must stop it.
func TestTiDBDatePrefixGuardsLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32) NOT NULL,dt VARCHAR(32),x INT,KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	exec("INSERT INTO events VALUES (1,'a','2025-12-01',2),(2,'a','2025-12-01',1),(3,'a','2025-12-02',3),(4,'a','2026-01-02',3),(5,'a',NULL,3),(6,'a',NULL,3),(7,'a',NULL,3),(8,'a',NULL,3),(9,'a','bad-iso',3)")
	engine := TiDBEngine{}
	spec := groupSpec()
	spec.TiDBScan.GroupDatePrefix = true
	spec.TiDBScan.RequestsPerSec = 1000
	spec.TiDBScan.PageRows = 2
	plan := func() (TiDBPlan, error) {
		return engine.Plan(ctx, c, spec, CountRequest{Cap: 8, Timeout: 5 * time.Second})
	}
	legacy, err := plan()
	if err != nil || legacy.Count.Rows != 2 || legacy.Count.State != "at_least" {
		t.Fatal("bounded tie count", legacy.Count, err)
	}
	spec.TiDBScan.SampleFromHigh = true
	if _, err = plan(); !errors.Is(err, ErrTiDBISODate) {
		t.Fatal("highest handle was not validated", err)
	}
	exec("UPDATE events SET dt='2026-01-03' WHERE id=9")
	p, err := plan()
	if err != nil || p.Digest == legacy.Digest || !p.datePrefix() {
		t.Fatal("missing prefix binding", p.Index, err)
	}
	writer, err := engine.Acquire(ctx, c, p.Spec.Target, "lease")
	if err != nil {
		t.Fatal(err)
	}
	req := TiDBRequest{
		Binding: Binding{TaskID: "task", RunID: "run", UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest},
		Window:  Window{Unlimited: true}, Plan: p, Writer: writer,
		Remaining: Limits{BatchSize: 1, RowsPerSec: 100, Statement: 3 * time.Second, Receipt: time.Second}, NextNumber: 1,
	}
	for _, fault := range []string{"registration", "lease", "before_commit", "receipt"} {
		f := newTiDBFixture(t)
		f.fault = fault
		run, err := engine.NewRun(ctx, c, req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := run.Run(ctx)
		if err == nil || out.DurableCursor != nil || out.ConfirmedRows != 0 {
			t.Fatal("unsafe advance", fault, out, err)
		}
		var count int
		if err := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if fault == "receipt" {
			if !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed || out.Effect != Committed || f.receipts != 1 || count != 8 {
				t.Fatal("unconfirmed receipt", out, count, err)
			}
		} else if count != 9 || f.receipts != 0 || out.Effect == Unknown {
			t.Fatal("guard", fault, out, count, err)
		}
	}
}
