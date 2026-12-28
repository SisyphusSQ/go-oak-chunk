package periodic

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Hold only the read-only commit fence. Check the table on the same
// connection after rollback, then add an earlier row on another connection.
// A fresh selection must find it before any row from the first attempt.
func TestTiDBGuardDeadlineLocal(t *testing.T) {
	c, db := isolatedTiDB(t)
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE events (id BIGINT PRIMARY KEY CLUSTERED,g VARCHAR(32) NOT NULL,dt VARCHAR(32),x INT, KEY by_time(g,dt,x)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
	defer exec("DROP TABLE events")
	e := TiDBEngine{CompactChecks: true}
	for _, tc := range []string{"disabled", "recover", "lost_release", "revoked", "invalid"} {
		t.Run(tc, func(t *testing.T) {
			exec("DELETE FROM events")
			exec("INSERT INTO events VALUES (2,'group','2025-12-01',0),(3,'group','2025-12-02',0),(4,'group','2026-02-01',0)")
			spec := groupSpec()
			spec.TiDBScan.GroupDatePrefix = true
			p, err := e.Plan(ctx, c, spec, CountRequest{Cap: 1, Timeout: 5 * time.Second})
			if err != nil || p.Index != "by_time" {
				t.Fatal("plan", err)
			}
			w, err := e.Acquire(ctx, c, p.Spec.Target, "lease")
			if err != nil {
				t.Fatal(err)
			}
			n := int64(2)
			req := TiDBRequest{Plan: p, Writer: w, Window: Window{Unlimited: true}, NextNumber: 1, Remaining: Limits{BatchSize: 2, Rows: &n, RowsPerSec: 500, Statement: 600 * time.Millisecond, Receipt: time.Second},
				Binding: Binding{TaskID: "task", RunID: tc, UnitID: "unit", Epoch: 1, ApprovedDigest: p.Digest}}
			h := newTiDBFixture(t).hooks
			admitted, releases, receipts := 0, 0, 0
			h.BeforeBatch = func(op context.Context, b Batch) error {
				admitted++
				if b.Number != admitted || admitted > 1 && (releases != 1 || b.Limit != 1) {
					t.Fatal("stale selection", b.Number, b.Limit)
				}
				if tc == "revoked" && admitted > 1 {
					return ErrIdentity
				}
				return op.Err()
			}
			h.BeforeCommit = func(op context.Context, b Batch) error {
				if b.Number == 1 {
					<-op.Done()
				}
				return op.Err()
			}
			h.AfterCommit = func(op context.Context, rc Receipt) error {
				receipts++
				if releases != 1 || rc.Number != receipts+1 || rc.AffectedRows != 1 || rc.Batch.Next.Number != rc.Number {
					t.Fatal("invalid receipt")
				}
				return op.Err()
			}
			if tc != "disabled" {
				h.ReleaseGuardTimeout = func(op context.Context, b Batch, d BatchDiagnostic) error {
					releases++
					var seen int
					if err := c.QueryRowContext(op, "SELECT COUNT(*) FROM events WHERE id IN(2,3)").Scan(&seen); err != nil || seen != 2 || releases != 1 || b.Number != 1 || b.CommittedRows != 0 || !d.Registered {
						t.Fatal("missing rollback", seen, err)
					}
					if tc == "lost_release" {
						return errors.New("missing release")
					}
					date := "2024-01-01"
					if tc == "invalid" {
						date = "2023-02-29"
					}
					_, err := db.ExecContext(op, "INSERT INTO events VALUES (1,'group',?,0)", date)
					return err
				}
			}
			run, err := e.NewRun(ctx, c, req, h)
			if err != nil {
				t.Fatal(err)
			}
			out, runErr := run.Run(ctx)
			var rows string
			if err := c.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM events").Scan(&rows); err != nil {
				t.Fatal(err)
			}
			switch tc {
			case "disabled":
				if !errors.Is(runErr, context.DeadlineExceeded) || out.Effect != RolledBack || rows != "2,3,4" || releases != 0 {
					t.Fatal("unexpected default", runErr, rows)
				}
			case "recover":
				if runErr != nil || out.ConfirmedRows != 2 || receipts != 2 || out.DurableCursor == nil || out.DurableCursor.Number != 3 || rows != "3,4" {
					t.Fatal("recovery", runErr, rows)
				}
			case "lost_release":
				if !errors.Is(runErr, ErrReceipt) || out.Ack != Unconfirmed || admitted != 1 || rows != "2,3,4" {
					t.Fatal("retry without release", runErr, rows)
				}
			case "revoked", "invalid":
				want := ErrIdentity
				if tc == "invalid" {
					want = ErrTiDBISODate
				}
				if !errors.Is(runErr, want) || releases != 1 || receipts != 0 || out.ConfirmedRows != 0 || rows != "1,2,3,4" {
					t.Fatal("unexpected progress", runErr, rows)
				}
			}
		})
	}
}
