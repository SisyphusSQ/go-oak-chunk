//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

func TestOBDispatchReserve(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		permit, pre, del, route int
		fault                   string
		want                    string
	}{
		{"late_precheck_even_with_2s", 2400000, 650000, 1464114, 130281, "", "commit"},
		{"control", 2849478, 100000, 717248, 50281, "", "commit"},
		{"persistent", 2849478, 100000, 1464114, 130281, "", "stop"},
		{"peer", 2849478, 100000, 1464114, 50281, "", "commit"},
		{"route_late", 2849478, 100000, 1464114, 130281, "", "commit"},
		{"delete_late", 2849478, 100000, 1600000, 50281, "", "commit"},
		{"pre_check_late", 2849478, 200000, 1464114, 50281, "", "commit"},
		{"faster_permit", 454903, 100000, 1464114, 130281, "", "commit"},
		{"smaller_delete", 2849478, 100000, 732057, 130281, "", "commit"},
		{"route_changed", 454903, 100000, 717248, 50281, "commit_drift", "unknown"},
		{"marker_changed", 454903, 100000, 717248, 50281, "commit_binding_lost", "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				f.emptyPartition = "p0"
				rows := int64(1)
				f.req.Remaining.Rows = &rows
				budgetSession(t, f, 3000000, 8000000, 8000000)
				sleep := func(us int) { time.Sleep(time.Duration(us) * time.Microsecond) }
				var registered bool
				var releases int
				f.onPin = func() { sleep(133000) }
				var detail string
				grant := f.hooks.BeforeStatementWave
				before := f.hooks.BeforeBatch
				f.hooks.BeforeBatch = func(c context.Context, b Batch) error { sleep(249651); return before(c, b) }
				f.hooks.BeforeStatementWave = func(c context.Context, b []Batch) ([]StatementPermit, error) {
					if releases == 0 || tc.name == "persistent" {
						sleep(tc.permit)
					}
					registered = true
					return grant(c, b)
				}
				f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { releases++; registered = false; return nil }
				f.probe = func(_ int64, q string, inTx bool) error {
					if !inTx && q == obTxStateSQL {
						sleep(87307)
					}
					if inTx && q == obRouteSQL {
						if f.writes.Load() > 0 {
							sleep(tc.route)
						} else if registered {
							sleep(tc.pre)
						}
					}
					return nil
				}
				f.deleteResult = func(int64) (driver.Result, error) { sleep(tc.del); return driver.RowsAffected(1), nil }
				runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				f.fault = tc.fault
				if !runner.(*obRun).SetPartitionDiagnosticV2(func(point, reason string, _, _, _ int, _ bool, m map[string]time.Duration, _ map[string]string) {
					detail = point + "/" + reason
				}) {
					t.Fatal("no diagnostics")
				}
				out, err := runner.Run(t.Context())
				got := "other"
				if err == nil && f.commits.Load() == 1 {
					got = "commit"
				} else if out.Frozen && out.StructureStage == "ob_tx_commit_route" && errors.Is(err, ErrCommitUnknown) && f.commits.Load() == 0 {
					got = "unknown"
				} else if errors.Is(err, ErrOBCommitBudget) && f.commits.Load() == 0 {
					got = "budget"
				}

				if tc.name == "persistent" && errors.Is(err, ErrOBTransactionBudget) && f.writes.Load() == 0 && !out.Frozen && releases == 2 {
					got = "stop"
				}
				if tc.want == "commit" && tc.name != "faster_permit" && (releases != 1 || f.writes.Load() != 1 || out.Cursors["p1"].Number != 2 || detail != "before_delete/budget") {
					t.Errorf("expected no-write then fresh commit, released=%d writes=%d detail=%s", releases, f.writes.Load(), detail)
				}
				if tc.want != got {
					t.Errorf("want %s, err=%v", tc.want, err)
				}
			})
		})
	}
}

func TestOBDispatchOrderedSuffix(t *testing.T) {
	for _, mode := range []string{"recover", "lost", "rollback", "wave", "confirmation"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 4)
				f.req.IndependentPartitions = mode != "wave"
				var slow atomic.Int64
				var once atomic.Bool
				var releases, issued []int
				var decisions []string
				grant := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					for _, b := range bs {
						issued = append(issued, b.Number)
					}
					if bs[0].Number == 1 {
						slow.Store(int64(bs[0].Writer.ConnectionID))
					}
					return grant(ctx, bs)
				}
				f.probe = func(id int64, q string, inTx bool) error {
					if inTx && q == obRouteSQL && id == slow.Load() && !once.Swap(true) {
						time.Sleep(1900 * time.Millisecond)
					}
					return nil
				}
				f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, age time.Duration) error {
					if f.writes.Load() != 0 || age < 1800*time.Millisecond {
						t.Error("late gate crossed")
					}
					releases = append(releases, b.Number)
					if mode == "lost" && len(releases) == 2 {
						return ErrReceipt
					}
					return nil
				}
				runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := runner.(*obRun)
				if mode == "rollback" {
					configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
						prev := s.rollback
						s.rollback = func() error {
							if once.Load() {
								return errors.New("rollback unavailable")
							}
							return prev()
						}
					})
				}
				if mode == "confirmation" {
					if !r.SetCommitBudgetRelease(func(context.Context, Batch, bool) error { return ErrReceipt }) ||
						!r.SetPartitionRecoveryV1(func(_ context.Context, event int, limit string, bs []Batch, es []Effect, rows int64, next int) error {
							if event != 1 || limit != "" || len(bs) != 4 || rows != 0 || next != 5 || !slices.Equal(es, []Effect{NoWrite, NoWrite, NoWrite, NoWrite}) {
								t.Error("wrong confirmation")
							}
							return ErrReceipt
						}, func(context.Context, []Batch) error { return nil }) {
						t.Fatal("recovery setup")
					}
				}
				if mode != "wave" && !r.SetPartitionWriteDiagnosticV1(func(n, slot int, point, reason, kind string, code, deleteCode uint16, rollbackFailed bool, m map[string]time.Duration) {
					if n != len(decisions)+1 || slot < 1 || slot > 4 {
						t.Error("wrong attribution")
					}
					decisions = append(decisions, point+"/"+reason)
				}) {
					t.Fatal("diagnostics")
				}
				out, err := r.Run(t.Context())
				switch mode {
				case "rollback", "lost", "confirmation":
					if !out.Frozen || f.writes.Load() != 0 || len(issued) != 4 || (mode == "rollback" && len(releases) != 0) || (mode == "lost" && len(releases) != 2) || (mode == "confirmation" && !errors.Is(err, ErrOBRecoveryUnconfirmed)) {
						t.Fatalf("unsafe drain err=%v fired=%d releases=%v issued=%v", err, f.writes.Load(), releases, issued)
					}
				default:
					if err != nil || !slices.Equal(releases, []int{1, 2, 3, 4}) || out.ConfirmedRows != 8 || f.writes.Load() != 8 || len(issued) != 12 || out.Frozen {
						t.Fatalf("err=%v releases=%v rows=%d writes=%d issued=%v", err, releases, out.ConfirmedRows, f.writes.Load(), issued)
					}
					if mode == "recover" && (len(decisions) != 12 || decisions[0] != "before_delete/budget" || decisions[1] != "before_delete/peer_budget" || decisions[4] != "commit/ok") {
						t.Fatal(decisions)
					}
				}
			})
		})
	}
}

func TestOBWriteTraceProof(t *testing.T) {
	for _, tc := range []struct {
		fault, want string
		code        uint16
	}{
		{"commit_drift", "route_compare/backend_changed", 0},
		{"commit_drift_rollback", "route_compare/backend_changed", 0},
		{"commit_probe_error", "route_read/server", 4012},
		{"commit_binding_lost", "binding/marker_value", 0},
		{"commit_tx_changed", "binding/tx_changed", 0},
		{"late_read", "route_read/deadline", 0},
		{"warning_error", "route_warnings/server", 4016},
		{"panic_callback", "commit/ok", 0},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				f.emptyPartition = "p0"
				rows := int64(1)
				f.req.Remaining.Rows = &rows
				f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { t.Error("unknown released"); return ErrReceipt }
				f.probe = func(_ int64, q string, inTx bool) error {
					if inTx && f.writes.Load() > 0 {
						if tc.fault == "late_read" && q == obRouteSQL {
							time.Sleep(5100 * time.Millisecond)
						}
						if tc.fault == "warning_error" && q == "SHOW COUNT(*) WARNINGS" {
							return &mysql.MySQLError{Number: 4016, Message: "private"}
						}
					}
					return nil
				}
				runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				f.fault = tc.fault
				r := runner.(*obRun)
				calls := 0
				cb := func(n, slot int, point, reason, kind string, code, deleteCode uint16, rollbackFailed bool, m map[string]time.Duration) {
					calls++
					if rollbackFailed != (tc.fault == "commit_drift_rollback") || n != 1 || slot < 1 || point+"/"+reason != tc.want || code != tc.code || m["reserve"] != 1200*time.Millisecond || kind != "" || deleteCode != 0 {
						t.Errorf("wrong trace: %s/%s %d %v", point, reason, code, m)
					}
					if tc.fault == "late_read" && (m["read"] < 5*time.Second || m["afterProof"] >= 0) {
						t.Error(m)
					}
					if tc.fault == "panic_callback" {
						panic("private")
					}
				}
				if r.SetPartitionWriteDiagnosticV1(nil) || !r.SetPartitionWriteDiagnosticV1(cb) || r.SetPartitionWriteDiagnosticV1(cb) {
					t.Fatal("registration")
				}
				out, err := r.Run(t.Context())
				if calls != 1 || r.SetPartitionWriteDiagnosticV1(cb) {
					t.Fatal("callback count", calls)
				}
				if tc.fault == "panic_callback" {
					if err != nil || out.ConfirmedRows != 1 {
						t.Fatal(err)
					}
				} else if !errors.Is(err, ErrCommitUnknown) || !out.Frozen || f.commits.Load() != 0 || f.writes.Load() != 1 {
					t.Fatalf("lost fence %v", err)
				}
			})
		})
	}
}

func TestOBAdaptiveReserve(t *testing.T) {
	r := &obRun{}
	limit := 5 * time.Second
	if r.writeReserve(limit) != 2*time.Second {
		t.Fatal("cold reserve")
	}
	slow := obJob{routeProbed: true, routeElapsed: 700 * time.Millisecond, deleteDiag: OBDeleteDiagnostic{Elapsed: 2 * time.Second}, commitElapsed: 30 * time.Millisecond}
	r.learnWrite(&slow)
	if r.writeReserve(limit) != 2830*time.Millisecond {
		t.Fatal("write stages not included")
	}
	for range 64 {
		r.learnWrite(&obJob{routeProbed: true, routeElapsed: time.Millisecond})
	}
	if r.writeReserve(limit) != 2*time.Second {
		t.Fatal("peak never expired")
	}
	synctest.Test(t, func(t *testing.T) {
		for _, tt := range []string{"statement", "window", "transaction", "fresh"} {
			op, stop := context.WithTimeout(t.Context(), limit)
			hard, cancel := context.WithTimeout(t.Context(), limit)
			j := obJob{beginRequested: time.Now(), txLimit: limit, writeCtx: hard}
			r.txLimit = limit
			r.req.Remaining.Statement = limit
			j.sequence(nil)
			switch tt {
			case "statement":
				cancel()
				j.writeCtx, cancel = context.WithTimeout(t.Context(), 2*time.Second)
			case "window":
				stop()
				op, stop = context.WithTimeout(t.Context(), 2*time.Second)
			case "transaction":
				j.beginRequested = time.Now().Add(-3 * time.Second)
			}
			if e := r.dispatchBudget(op, &j); (e == errOBDispatchBudget) != (tt != "fresh") {
				t.Error(tt, e)
			}
			stop()
			cancel()
		}
	})
}

func TestOBDispatchWithoutRelease(t *testing.T) {
	for _, slow := range []string{"permit", "precheck"} {
		t.Run(slow, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				f.emptyPartition = "p0"
				rows := int64(1)
				f.req.Remaining.Rows = &rows
				grant := f.hooks.BeforeStatementWave
				var registered atomic.Bool
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					registered.Store(true)
					if slow == "permit" {
						time.Sleep(1900 * time.Millisecond)
					}
					return grant(ctx, bs)
				}
				f.probe = func(_ int64, q string, inTx bool) error {
					if slow == "precheck" && registered.Load() && q == obRouteSQL && inTx {
						time.Sleep(1900 * time.Millisecond)
					}
					return nil
				}
				run, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := run.(*obRun)
				if !r.SetPartitionDispatchGuardV1() || r.SetPartitionDispatchGuardV1() {
					t.Fatal("guard")
				}
				out, err := run.Run(t.Context())
				if !errors.Is(err, ErrBeforeStatement) || len(out.Pending) != 1 || out.Dispositions[1].Effect != NoWrite || out.Dispositions[1].Ack != NotDue || r.SetPartitionDispatchGuardV1() || f.writes.Load() != 0 || r.refreshedWave {
					t.Fatal("unsafe retry or lost reservation", err)
				}
			})
		})
	}
}

func TestOBDispatchRecoveryWidth(t *testing.T) {
	f := independentFixture(t, 8)
	p := obPipeline{obRun: &obRun{conns: f.conns}, width: 8}
	for _, want := range []int{4, 2, 2} {
		p.reduceWidth()
		if p.width != want || p.clean != 0 {
			t.Fatal(p.width)
		}
		p.recoverWidth(1)
	}
	p.halt.Store(true)
	p.recoverWidth(100)
	p.halt.Store(false)
	if p.width != 2 || p.clean != 1 {
		t.Fatal("drain increased width")
	}
	for want := 3; want <= 8; want++ {
		p.recoverWidth(8*p.width - p.clean - 1)
		if p.width != want-1 {
			t.Fatal("early increase")
		}
		p.recoverWidth(1)
		if p.width != want {
			t.Fatal("width failed to recover")
		}
	}
	p.recoverWidth(100)
	if p.width != 8 {
		t.Fatal("exceeded configured width")
	}
}

func TestOBDeleteDeadlineGuard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 5 * time.Second
		r := &obRun{pressure: true, recovery: &obRecovery{}, txLimit: limit}
		r.req.IndependentPartitions = true
		r.req.Remaining.Statement = limit
		r.learnWrite(&obJob{routeProbed: true, deleteDiag: OBDeleteDiagnostic{Elapsed: 2153826 * time.Microsecond}, routeElapsed: 108413 * time.Microsecond, commitElapsed: 33999 * time.Microsecond})
		if !r.SetPartitionDeleteBudgetV1() {
			t.Fatal("guard refused")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2510447*time.Microsecond)
		defer cancel()
		j := &obJob{writeCtx: ctx, beginRequested: time.Now().Add(-2452412 * time.Microsecond), txLimit: limit}
		j.sequence(nil)
		if err := r.dispatchBudget(ctx, j); err != errOBDispatchBudget {
			t.Fatalf("unsafe dispatch %v remaining %v reserve %v", err, j.remaining, j.reserve)
		}
	})
}
