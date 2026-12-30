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

func TestTiDBDateIndexLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	engine := TiDBEngine{CompactChecks: true}
	for _, kind := range []string{"plain", "unique", "one"} {
		t.Run(kind, func(t *testing.T) {
			exec := func(q string) {
				t.Helper()
				if _, err := c.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			key := "KEY by_time(dt,k,n,u,z)"
			if kind == "unique" {
				key = "UNIQUE " + key
			}
			if kind == "one" {
				key = "KEY by_time(dt)"
			}
			exec("CREATE TABLE events(id BIGINT PRIMARY KEY CLUSTERED, dt VARCHAR(32), k BIGINT, n VARCHAR(32), u INT, z VARBINARY(32), " + key + ") DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
			defer exec("DROP TABLE events")
			exec("INSERT INTO events (id,dt) VALUES (1,NULL),(2,'2026-01-02'),(3,'2027-01-03')")
			s := groupSpec()
			s.TiDBScan.GroupDatePrefix = true
			s.TiDBScan.SampleFromHigh = true
			s.TiDBScan.RequestsPerSec = 1000
			s.TiDBScan.PageRows = 4
			plan := func(enable bool) TiDBPlan {
				t.Helper()
				p, err := engine.PlanWithPreview(ctx, c, s, CountRequest{Cap: 10, Timeout: 5 * time.Second}, TiDBPreview{PrefixRows: 2, HighReadTimeout: time.Second * 3, AllowDateIndex: enable})
				if err != nil {
					t.Fatal(err)
				}
				return p
			}
			base := plan(false)
			if base.UsesDateIndex() || base.Index != "PRIMARY" || base.Fallback != "index_ineligible" || base.Count.State != "at_least" || base.Count.Rows != 0 {
				t.Fatal("unexpected default", base.Index, base.Count)
			}
			empty := plan(true)
			if !empty.UsesDateIndex() || empty.Index != "by_time" || empty.Fallback != "" || empty.Count.State != "exact" || empty.Count.Rows != 0 || empty.ScanStats.Groups != 0 || empty.Digest == base.Digest {
				t.Fatal("empty", empty.Index, empty.Count)
			}
			var rows []string
			for i := 4; i <= 12; i++ {
				rows = append(rows, fmt.Sprintf("(%d,'2022-12-31',%d)", i, 13-i))
			}
			exec("INSERT INTO events(id,dt,k) VALUES " + strings.Join(rows, ",") + ",(13,'2023-01-01',0)")
			p := plan(true)
			if !p.UsesDateIndex() || p.Count.State != "at_least" || p.Count.Rows != 4 || string(p.HighKey[0]) != "13" {
				t.Fatal("bounded ties", p.Index, p.Count)
			}
			exec("INSERT INTO events(id,dt) VALUES (14,'2021-01-01')")
			writer, err := engine.Acquire(ctx, c, p.Spec.Target, "lease")
			if err != nil {
				t.Fatal(err)
			}
			quota := int64(4)
			req := TiDBRequest{Plan: p, Writer: writer, Binding: Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest}, Window: Window{Unlimited: true}, NextNumber: 1, Remaining: Limits{BatchSize: 2, RowsPerSec: 1000, Rows: &quota, Statement: time.Second * 3, Receipt: time.Second}}
			f := newTiDBFixture(t)
			run := func(req TiDBRequest) Result {
				t.Helper()
				r, err := engine.NewRun(ctx, c, req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				out, err := r.Run(ctx)
				if err != nil || out.Effect == Unknown {
					t.Fatal(err, out.Phase, out.Reason)
				}
				return out
			}
			first := run(req)
			if first.ConfirmedRows != 4 || first.Reason != oak.ControlledBudgetReached || first.DurableCursor == nil || f.receipts != 2 {
				t.Fatal("first", first)
			}
			req.Resume = first.DurableCursor
			req.Confirmed = first.ConfirmedRows
			req.NextNumber = req.Resume.Number + 1
			req.Remaining.Rows = nil
			req.Binding.Epoch++
			raw, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			req = TiDBRequest{}
			if err = json.Unmarshal(raw, &req); err != nil {
				t.Fatal(err)
			}
			for _, bad := range []struct {
				index int
				part  string
			}{{0, "end/1"}, {0, "row/2"}, {1, "\x01x"}, {2, "\x012025-02-29"}, {3, "\x01x"}, {5, "14"}} {
				broken := req
				cursor := copyCursor(*req.Resume)
				cursor.Key[bad.index] = []byte(bad.part)
				broken.Resume = &cursor
				if _, err = engine.NewRun(ctx, c, broken, f.hooks); !errors.Is(err, ErrCursor) {
					t.Fatal("bad cursor accepted", bad.index, err)
				}
			}
			last := run(req)
			if last.ConfirmedRows != 10 || last.Reason != oak.ControlledExhausted || f.receipts != 5 {
				t.Fatal("resume", last)
			}
			var left string
			if err = c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&left); err != nil || left != "1,2,3,14" {
				t.Fatal(left, err)
			}
			exec("DROP INDEX by_time ON events")
			exec("ALTER TABLE events ADD " + key)
			if _, err = engine.NewRun(ctx, c, req, f.hooks); !errors.Is(err, ErrStructure) {
				t.Fatal("same-name replacement accepted", err)
			}
		})
	}
}

// Change the live row or index after candidate selection, before locking.
// Any proof failure stops the run. A lost receipt keeps the result unknown.
func TestTiDBDateIndexGuardsLocal(t *testing.T) {
	c, _ := isolatedTiDB(t)
	ctx := context.Background()
	e := TiDBEngine{CompactChecks: true}
	for _, mode := range []string{"invalid", "newer", "replaced", "lease", "before_commit", "receipt"} {
		t.Run(mode, func(t *testing.T) {
			exec := func(q string) {
				t.Helper()
				if _, err := c.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			exec("CREATE TABLE events(id BIGINT PRIMARY KEY CLUSTERED, dt VARCHAR(32), k INT, KEY by_time(dt,k)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
			defer exec("DROP TABLE events")
			exec("INSERT INTO events VALUES (1,'2024-12-01',1),(2,NULL,2),(3,'2027-01-01',3)")
			s := groupSpec()
			s.TiDBScan.GroupDatePrefix = true
			s.TiDBScan.RequestsPerSec = 1000
			p, err := e.PlanWithPreview(ctx, c, s, CountRequest{Cap: 1, Timeout: 5 * time.Second}, TiDBPreview{AllowDateIndex: true})
			if err != nil || !p.UsesDateIndex() || p.Count.Rows != 1 {
				t.Fatal("plan", err, p.Index, p.Count)
			}
			writer, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
			if err != nil {
				t.Fatal(err)
			}
			req := TiDBRequest{Plan: p, Writer: writer, Binding: Binding{TaskID: "t", RunID: "r", UnitID: "u", Epoch: 1, ApprovedDigest: p.Digest}, Window: Window{Unlimited: true}, NextNumber: 1, Remaining: Limits{BatchSize: 1, RowsPerSec: 1000, Statement: time.Second * 3, Receipt: time.Second}}
			f := newTiDBFixture(t)
			f.fault = mode
			f.hooks.BeforeBatch = func(context.Context, Batch) error {
				switch mode {
				case "invalid":
					exec("UPDATE events SET dt='2025-02-29' WHERE id=1")
				case "newer":
					exec("UPDATE events SET dt='2026-01-02' WHERE id=1")
				case "replaced":
					exec("DROP INDEX by_time ON events")
					exec("CREATE INDEX by_time ON events(dt,k)")
				}
				return nil
			}
			r, err := e.NewRun(ctx, c, req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			out, err := r.Run(ctx)
			var n int
			if x := c.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&n); x != nil {
				t.Fatal(x)
			}
			if mode == "newer" {
				if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 0 || n != 3 {
					t.Fatal("changed date", out, err, n)
				}
				return
			}
			if err == nil || out.DurableCursor != nil || out.ConfirmedRows != 0 {
				t.Fatal("unsafe cursor", out, err)
			}
			if mode == "receipt" {
				if !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed || out.Effect != Committed || f.receipts != 1 || n != 2 {
					t.Fatal("lost receipt", out, err, n)
				}
				return
			}
			if f.receipts != 0 || n != 3 || out.Effect == Unknown || mode == "invalid" && !errors.Is(err, ErrTiDBISODate) || mode == "replaced" && !errors.Is(err, ErrStructure) {
				t.Fatal("guard", err, n, out)
			}
		})
	}
}
