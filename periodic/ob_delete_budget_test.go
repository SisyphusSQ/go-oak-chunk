//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

func TestOBGuardedDeleteRecovery(t *testing.T) {
	for _, mode := range []string{"aged", "4012", "rollback", "route", "lost", "client", "early", "wrapped", "late_success", "client_rollback", "client_route", "unconfirmed", "aged_feedback", "client_feedback"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mode, feedback := strings.CutSuffix(mode, "_feedback")
				f := independentFixture(t, 2)
				f.emptyPartition = "p0"
				rows := int64(1)
				f.req.Remaining.Rows = &rows
				budgetSession(t, f, 3000000, 5000000, 5000000)
				f.hooks.RecoverDeleteTimeout = true
				var released, confirmed, permits int
				grant := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, b []Batch) ([]StatementPermit, error) {
					permits++
					if permits == 1 {
						if mode == "aged" || mode == "unconfirmed" {
							time.Sleep(2489553 * time.Microsecond)
						} else {
							time.Sleep(2 * time.Second)
						}
					}
					return grant(ctx, b)
				}
				f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
					if b.Number != 1 || f.writes.Load() != 0 {
						t.Error("aged batch was written")
					}
					released++
					return nil
				}
				f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
					if b.Number != 1 || d.ErrorNumber != 4012 || d.Kind != "server" || f.deleteRollbacks.Load() != 1 {
						t.Error("invalid retry proof")
					}
					released++
					if mode == "lost" {
						return ErrReceipt
					}
					return nil
				}
				configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
					exec := s.exec
					var deadline time.Time
					s.observeSQL = func(ctx context.Context, q string) {
						if strings.HasPrefix(q, "DELETE ") {
							deadline, _ = ctx.Deadline()
						}
						if q == obRouteSQL && !deadline.IsZero() {
							proof, _ := ctx.Deadline()
							if proof.Sub(deadline) < 250*time.Millisecond {
								t.Error("proof used shortened context")
							}
							deadline = time.Time{}
						}
					}
					s.exec = func(q string, a []driver.NamedValue) (driver.Result, error) {
						want := "QUERY_TIMEOUT(3000000)"
						if permits == 1 {
							want = "QUERY_TIMEOUT(2500000)"
						}
						if !strings.HasPrefix(q, "DELETE /*+ PARALLEL(1) "+want+" */ FROM ") {
							t.Errorf("incorrect limit on attempt %d: %s", permits, q)
						}
						if time.Until(deadline) < time.Second {
							t.Error("invalid DELETE deadline")
						}
						return exec(strings.Replace(q, " "+want, "", 1), a)
					}
				})
				f.deleteResult = func(int64) (driver.Result, error) {
					if permits == 1 {
						if mode == "early" {
							return nil, context.DeadlineExceeded
						}
						if strings.HasPrefix(mode, "client") || mode == "late_success" || mode == "wrapped" {
							time.Sleep(2751 * time.Millisecond)
							if mode == "wrapped" {
								return nil, errors.Join(context.DeadlineExceeded, ErrWrite)
							}
							if mode == "late_success" {
								return driver.RowsAffected(1), nil
							}
							return nil, context.DeadlineExceeded
						}
						time.Sleep(2500 * time.Millisecond)
						return nil, &mysql.MySQLError{Number: 4012}
					}
					return driver.RowsAffected(1), nil
				}
				rr, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := rr.(*obRun)
				if r.SetPartitionDeleteBudgetV1() {
					t.Fatal("accepted without recovery")
				}
				budgetRollback := func(_ context.Context, b Batch, stop bool) error {
					if stop || b.Number != 1 || f.deleteRollbacks.Load() != 1 {
						t.Error("missing confirmed rollback")
					}
					released++
					return nil
				}
				installFullPartitionStack(t, r, budgetRollback, func(_ context.Context, event int, _ string, b []Batch, e []Effect, _ int64, _ int) error {
					confirmed++
					if mode == "unconfirmed" {
						return ErrReceipt
					}
					want := NoWrite
					if mode == "client" || mode == "late_success" {
						want = RolledBack
					}
					if event != 1 || len(b) != 1 || b[0].Number != 1 || e[0] != want {
						t.Fatal("bad evidence")
					}
					return nil
				}, nil)
				if !r.SetPartitionPacingV3() {
					t.Fatal("adaptive pacing registration")
				}
				if feedback && !r.SetPartitionPacingV4(4200) {
					t.Fatal("feedback registration")
				}
				if !r.SetPartitionDeleteBudgetV1() || r.SetPartitionDeleteBudgetV1() {
					t.Fatal("guard registration")
				}
				if mode == "rollback" || mode == "client_rollback" {
					f.fault = "rollback"
				}
				if mode == "route" || mode == "client_route" {
					f.fault = "commit_drift"
				}
				out, err := r.Run(t.Context())
				switch mode {
				case "4012", "aged", "client", "late_success":
					if err != nil || out.Frozen || out.ConfirmedRows != 1 || len(out.Pending) != 0 || permits != 2 || released != 1 || out.Cursors["p1"].Number != 2 || f.commits.Load() != 1 {
						t.Fatalf("recovery failed %v permits=%d released=%d frozen=%v", err, permits, released, out.Frozen)
					}
					if (mode != "4012") != (confirmed == 1) {
						t.Error("unexpected budget recovery")
					}
				case "early", "wrapped":
					if err == nil || released != 0 || permits != 1 || f.commits.Load() != 0 {
						t.Fatal("retried an unrelated driver error")
					}
				default:
					if err == nil || !out.Frozen || permits != 1 || f.commits.Load() != 0 {
						t.Fatalf("unsafe recovery %v %v permits=%d", err, out.Frozen, permits)
					}
					if mode == "lost" && !errors.Is(err, ErrReceipt) {
						t.Error(err)
					}
				}
			})
		})
	}
}

func TestOBGuardedDeleteCeilings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const body = "DELETE /*+ PARALLEL(1) */ FROM t WHERE id=?"
		const limit = 5 * time.Second
		r := &obRun{deleteBudget: true, txLimit: limit}
		r.req.Remaining.Statement = limit
		j := &obJob{writeCtx: t.Context(), beginRequested: time.Now(), txLimit: limit, remaining: limit, reserve: r.writeReserve(limit)}
		j.trace.dispatched = time.Now()
		if _, _, stop := r.boundedDelete(j, body); stop != nil {
			t.Fatal("missing session ceiling")
		}
		r.rememberQueryLimit(1234567 * time.Microsecond)
		r.rememberQueryLimit(3 * time.Second)
		if _, _, stop := r.boundedDelete(j, "DELETE FROM t"); stop != nil {
			t.Fatal("unexpected statement shape")
		}
		r.rememberLimit(4 * time.Second)
		sql, ctx, stop := r.boundedDelete(j, body)
		if stop == nil {
			t.Fatal("unexpected rejection")
		}
		defer stop()
		if end, ok := ctx.Deadline(); !ok || time.Until(end) != 3800*time.Millisecond || sql != "DELETE /*+ PARALLEL(1) QUERY_TIMEOUT(1234567) */ FROM t WHERE id=?" {
			t.Fatal("ignored tighter transaction limit or raised session ceiling")
		}
		time.Sleep(4*time.Second - j.reserve)
		if _, _, cancel := r.boundedDelete(j, body); cancel != nil {
			t.Fatal("dispatched stale permit")
		}
	})
}
