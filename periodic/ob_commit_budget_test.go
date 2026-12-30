//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mysql "github.com/go-sql-driver/mysql"
)

// The permit is fresh at 1s. No single call takes 3s, but the proxy proof
// consumes the last 45ms after a 2s DELETE. A late COMMIT gets a server error.
func TestOBCommitBudgetAfterRoute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 2)
		f.emptyPartition = "p0"
		f.req.IndependentPartitions = false
		rows := int64(1)
		f.req.Remaining.Rows = &rows
		permit := f.hooks.BeforeStatementWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			time.Sleep(time.Second)
			return permit(ctx, bs)
		}
		f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { t.Fatal("unexpected pre-delete guard"); return nil }
		f.deleteResult = func(int64) (driver.Result, error) { time.Sleep(2 * time.Second); return driver.RowsAffected(1), nil }
		f.probe = func(_ int64, q string, _ bool) error {
			if f.writes.Load() > 0 && q == obRouteSQL {
				time.Sleep(45 * time.Millisecond)
			}
			return nil
		}
		f.commitError = func(int64) error { return &mysql.MySQLError{Number: 6002} }
		out, err := f.obRun()
		if f.commits.Load() != 0 || f.writes.Load() != 1 || out.Effect != RolledBack || out.Frozen || err != ErrOBCommitBudget || f.deleteRollbacks.Load() != 1 {
			d := out.Dispositions[1].Commit
			t.Fatalf("delete=%d commit=%d unknown=%t code=%d before=%v effect=%s", f.writes.Load(), f.commits.Load(), errors.Is(err, ErrCommitUnknown), d.ErrorNumber, d.Before, out.Effect)
		}
	})
}

func budgetSession(t *testing.T, f *obFixture, query, trx, idle int64) {
	t.Helper()
	configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
		original := s.query
		s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
			if q == obLimitsSQL {
				return mysqlRows("zone,q,t,i,l,a", []driver.Value{"+00:00", query, trx, idle, int64(1000000), int64(1)}), nil
			}
			return original(q, args)
		}
	})
}

func TestOBCommitBudgetLimits(t *testing.T) {
	for _, tc := range []struct {
		name             string
		query, trx, idle int64
		delay            time.Duration
		want             error
	}{
		{"normal", 3000000, 8000000, 8000000, 2100 * time.Millisecond, nil},
		{"application", 3000000, 8000000, 8000000, 2950 * time.Millisecond, ErrOBCommitBudget},
		{"idle", 3000000, 8000000, 3000000, 1100 * time.Millisecond, ErrOBCommitBudget},
		{"transaction", 3000000, 3000000, 8000000, 1100 * time.Millisecond, ErrOBCommitBudget},
		{"oversized", 3000000, 8000001, 8000000, 0, ErrIdentity},
		{"unsafe_query", 3000001, 8000000, 8000000, 0, ErrIdentity},
		{"unsafe_idle", 3000000, 8000000, 8000001, 0, ErrIdentity},
		{"query_timeout", 3000000, 8000000, 8000000, 2 * time.Second, ErrWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := obWriters(t, 1, false)
				rows := int64(1)
				f.req.Remaining.Rows = &rows
				f.req.Remaining.Statement = 5 * time.Second
				budgetSession(t, f, tc.query, tc.trx, tc.idle)
				permit := f.hooks.BeforeStatement
				f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
					time.Sleep(2 * time.Second)
					return permit(ctx, b)
				}
				f.deleteResult = func(int64) (driver.Result, error) {
					time.Sleep(tc.delay)
					if tc.name == "query_timeout" {
						return nil, &mysql.MySQLError{Number: 4012}
					}
					return driver.RowsAffected(1), nil
				}
				out, err := f.obRun()
				if !errors.Is(err, tc.want) || out.Frozen {
					t.Fatalf("err=%v frozen=%t", err, out.Frozen)
				}
				switch tc.want {
				case nil:
					if f.commits.Load() != 1 || out.ConfirmedRows != 1 {
						t.Fatal("healthy transaction stopped")
					}
				case ErrIdentity:
					if f.writes.Load() != 0 {
						t.Fatal("session mismatch accepted")
					}
				default:
					if f.commits.Load() != 0 || f.deleteRollbacks.Load() != 1 || out.Effect != RolledBack || len(out.Cursors) != 0 {
						t.Fatal("missing definite rollback")
					}
					if tc.want == ErrWrite && out.Dispositions[1].Delete.ErrorNumber != 4012 {
						t.Fatal("lost statement timeout")
					}
				}
			})
		})
	}
}

func TestOBCommitBudgetRecovery(t *testing.T) {
	for _, mode := range []string{"fresh", "repeat", "rollback", "route", "receipt", "commit", "connection", "pre_then_post", "post_then_pre"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				f.emptyPartition = "p0"
				rows := int64(1)
				f.req.Remaining.Rows = &rows
				var reads, starts atomic.Int32
				f.probe = func(_ int64, q string, _ bool) error {
					if strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && strings.Contains(q, "PARTITION (`p1`)") {
						reads.Add(1)
					}
					return nil
				}
				f.onPin = func() { starts.Add(1) }
				var issued []Batch
				grant := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					issued = append(issued, bs...)
					if mode == "pre_then_post" && len(issued) == 1 || mode == "post_then_pre" && len(issued) == 2 {
						time.Sleep(2100 * time.Millisecond)
					}
					return grant(ctx, bs)
				}
				var aged int
				f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { aged++; return nil }
				f.deleteResult = func(int64) (driver.Result, error) {
					if mode == "connection" {
						return nil, driver.ErrBadConn
					}
					if mode != "commit" && (f.writes.Load() == 1 || mode == "repeat") {
						time.Sleep(2950 * time.Millisecond)
					}
					return driver.RowsAffected(1), nil
				}
				switch mode {
				case "rollback":
					f.fault = "rollback"
				case "route":
					f.fault = "commit_drift"
				case "commit":
					f.commitError = func(int64) error { return &mysql.MySQLError{Number: 6002} }
				}
				runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				var released int
				r := runner.(*obRun)
				if !r.SetCommitBudgetRelease(func(_ context.Context, b Batch, terminal bool) error {
					released++
					if b.Number != released+aged || terminal != (b.Number == 2) || int(f.deleteRollbacks.Load()) != released {
						t.Error("invalid release")
					}
					if mode == "receipt" {
						return errors.New("unconfirmed receipt")
					}
					return nil
				}) {
					t.Fatal("budget callback not installed")
				}
				out, err := runner.Run(t.Context())
				switch mode {
				case "route", "rollback", "commit", "receipt", "connection":
					if !out.Frozen || len(out.Pending) != 1 || len(issued) != 1 || len(out.Cursors) != 0 || f.writes.Load() != 1 {
						t.Fatalf("unsafe retry err=%v", err)
					}
					if mode == "receipt" {
						if released != 1 || !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed {
							t.Fatal("lost acknowledgement")
						}
					} else if !errors.Is(err, ErrCommitUnknown) || out.Effect != Unknown || released != 0 {
						t.Fatal("ambiguous write released")
					}
					if mode == "commit" && (f.commits.Load() != 1 || out.Dispositions[1].Commit.ErrorNumber != 6002) {
						t.Fatal("lost commit failure")
					}
					return
				}
				if out.Frozen || len(out.Pending) > 0 || len(issued) != 2 || reads.Load() != 2 || starts.Load() != 2 || !slices.Equal(f.calls, []int{1, 2}) || issued[0].CandidateDigest == issued[1].CandidateDigest || issued[1].CommittedRows != 0 || issued[1].Limit != issued[0].Limit || r.lockWait.total != 0 {
					t.Fatalf("invalid refresh err=%v issued=%d reads=%d starts=%d", err, len(issued), reads.Load(), starts.Load())
				}
				if mode == "fresh" {
					if err != nil || released != 1 || out.ConfirmedRows != 1 || out.Cursors["p1"].Number != 2 || f.commits.Load() != 1 {
						t.Fatal("new permit did not commit")
					}
				} else {
					want, effect := ErrOBCommitBudget, RolledBack
					if mode == "post_then_pre" {
						want, effect = ErrOBTransactionBudget, NoWrite
					}
					if err != want || out.Ack != Durable || out.Effect != effect || released+aged != 2 || f.commits.Load() != 0 || len(out.Cursors) != 0 || out.Last.Number != 2 {
						t.Fatalf("retry not bounded err=%v releases=%d", err, released)
					}
				}
			})
		})
	}
}

func TestOBCommitBudgetPeerReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, ledger := obLockWriters(t, -1, nil)
		f.req.Remaining.Statement = 5 * time.Second
		rows := int64(2)
		f.req.Remaining.Rows = &rows
		f.deleteResult = func(id int64) (driver.Result, error) {
			if id == 1 {
				time.Sleep(2950 * time.Millisecond)
			}
			return driver.RowsAffected(1), nil
		}
		runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		runner.(*obRun).SetCommitBudgetRelease(func(_ context.Context, b Batch, _ bool) error {
			*ledger = append(*ledger, -b.Number)
			return nil
		})
		out, err := runner.Run(t.Context())
		if err != ErrOBCommitBudget || !slices.Equal(*ledger, []int{-1, 2, -3}) || out.Batches != 1 || out.ConfirmedRows != 1 || out.CommittedRows != 1 || len(out.Cursors) != 1 || out.Cursors["p1"].Number != 2 || out.Last.Number != 3 || out.Frozen || len(out.Deferred) != 0 {
			t.Fatalf("err=%v receipts=%v rows=%d", err, *ledger, out.ConfirmedRows)
		}
	})
}

func TestOBCommitBudgetDeadlineAndBegin(t *testing.T) {
	now := time.Now()
	j := obJob{beginRequested: now.Add(-4950 * time.Millisecond), txStarted: now.Add(-2 * time.Second), txLimit: 5 * time.Second}
	if j.canCommit(t.Context(), now) {
		t.Fatal("BEGIN round trip ignored")
	}
	j.beginRequested = j.txStarted
	ctx, cancel := context.WithDeadline(t.Context(), now.Add(95*time.Millisecond))
	defer cancel()
	if j.canCommit(ctx, now) || j.canCommit(ctx, now.Add(time.Second)) || !j.canCommit(t.Context(), now) {
		t.Fatal("shorter statement deadline ignored")
	}
}

// A drained first rollback has no pending execution error. The caller
// must be able to distinguish the stop from a terminal budget failure.
func TestOBCommitBudgetDrain(t *testing.T) {
	for _, independent := range []bool{false, true} {
		for _, stop := range []string{"window", "duration", "soft"} {
			name := "wave"
			if independent {
				name = "independent"
			}
			t.Run(name+"/"+stop, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := independentFixture(t, 2)
					f.req.IndependentPartitions = independent
					f.txLimitMicros = 300000
					f.emptyPartition = "p1"
					read, cancel := context.WithCancel(t.Context())
					defer cancel()
					want := context.Canceled
					// A soft stop can also interrupt pacing after a committed peer.
					peer := stop == "soft" && !independent
					if peer {
						f.emptyPartition = ""
					}
					switch stop {
					case "window":
						f.req.Window.End = time.Now().UTC().Add(time.Second)
						want = ErrWindow
					case "duration":
						limit := time.Second
						f.req.Remaining.Duration = &limit
						want = context.DeadlineExceeded
					}
					f.deleteResult = func(id int64) (driver.Result, error) {
						if !peer || id == 1 {
							time.Sleep(285 * time.Millisecond)
						}
						return driver.RowsAffected(1), nil
					}
					runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
					if err != nil {
						t.Fatal(err)
					}
					releases := 0
					if !runner.(*obRun).SetCommitBudgetRelease(func(ctx context.Context, b Batch, terminal bool) error {
						releases++
						if terminal || b.Number != 1 || f.deleteRollbacks.Load() != 1 {
							t.Error("unexpected release")
						}
						if stop == "soft" {
							cancel()
							synctest.Wait()
						} else {
							time.Sleep(750 * time.Millisecond)
						}
						return ctx.Err()
					}) {
						t.Fatal("budget release unavailable")
					}
					out, err := runner.Run(readDrainParent{t.Context(), read})
					committed := 0
					if peer {
						committed = 1
						if out.Cursors["p1"].Number != 2 || len(f.receipts) != 1 || f.receipts[0].Number != 2 {
							t.Fatal("lost committed peer")
						}
					}
					if !errors.Is(err, want) || out.Phase != "" || out.Last != nil || out.LastReceipt != nil ||
						out.Effect != RolledBack || out.Ack != Durable || out.Frozen || len(out.Pending) != 0 || len(out.Deferred) != 0 ||
						len(out.Cursors) != committed || out.ConfirmedRows != int64(committed) || out.NextNumber != 2+committed ||
						int(f.writes.Load()) != 1+committed || int(f.commits.Load()) != committed || releases != 1 {
						t.Fatalf("stop=%v phase=%q last=%t effect=%s ack=%s releases=%d writes=%d", err, out.Phase, out.Last != nil, out.Effect, out.Ack, releases, f.writes.Load())
					}
				})
			})
		}
	}
}

func TestOBBudgetMixedDrain(t *testing.T) {
	for _, mode := range []string{"refresh", "repeat", "lost_aged", "lost_prefix", "terminal_wait"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				var reads, writes atomic.Int32
				f.probe = func(id int64, q string, inTx bool) error {
					if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads.Add(1)%2 == 0 {
						time.Sleep(10 * time.Millisecond)
					}
					return nil
				}
				grant := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					if n := bs[0].Number; n == 2 || mode == "repeat" && n == 4 {
						time.Sleep(2100 * time.Millisecond)
					}
					return grant(ctx, bs)
				}
				f.deleteResult = func(int64) (driver.Result, error) {
					if mode == "terminal_wait" {
						time.Sleep(2950 * time.Millisecond)
						return nil, &mysql.MySQLError{Number: 1205}
					}
					if writes.Add(1) == 1 || mode == "repeat" {
						time.Sleep(2950 * time.Millisecond)
					}
					return driver.RowsAffected(1), nil
				}
				var ledger []int
				if mode == "terminal_wait" {
					f.hooks.ReleaseLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error { return ErrReceipt }
					f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, _ OBDeleteDiagnostic) error {
						ledger = append(ledger, -b.Number)
						return nil
					}
				}
				f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
					if mode == "lost_aged" {
						return ErrReceipt
					}
					ledger = append(ledger, b.Number)
					return nil
				}
				runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := runner.(*obRun)
				if mode == "terminal_wait" {
					r.lockWait.streak = 3
				}
				r.SetCommitBudgetRelease(func(_ context.Context, b Batch, stop bool) error {
					if stop != (b.Number == 3) {
						t.Error("wrong terminal flag")
					}
					if mode == "lost_prefix" {
						return ErrReceipt
					}
					ledger = append(ledger, -b.Number)
					return nil
				})
				out, err := runner.Run(t.Context())
				if mode == "terminal_wait" {
					if err != ErrWrite || out.Frozen || out.Ack != Durable || out.Last == nil || out.Last.Number != 1 || out.Phase != "execute" || out.Effect != RolledBack || r.refreshedWave || !slices.Equal(ledger, []int{-1, 2}) {
						t.Fatalf("terminal wait err=%v ledger=%v", err, ledger)
					}
					return
				}
				if mode == "lost_aged" && (out.Phase != "guard" || out.Effect != NoWrite || out.Last == nil || out.Last.Number != 2 || out.Ack != Unconfirmed) {
					t.Fatal("lost aged receipt attribution")
				}
				if strings.HasPrefix(mode, "lost") {
					if !out.Frozen || !errors.Is(err, ErrReceipt) || r.refreshedWave || len(out.Pending) != 2-len(ledger) || out.Pending[len(out.Pending)-1].Number != 2 {
						t.Fatalf("lost gap err=%v pending=%d ledger=%v", err, len(out.Pending), ledger)
					}
					return
				}
				if out.Frozen || out.Ack != Durable || len(out.Pending) != 0 || !r.refreshedWave {
					t.Fatalf("err=%v frozen=%t ledger=%v", err, out.Frozen, ledger)
				}
				if mode == "repeat" {
					if err != ErrOBCommitBudget || out.Last == nil || out.Last.Number != 3 || out.Phase != "execute" || out.Effect != RolledBack || !slices.Equal(ledger, []int{-1, 2, -3, 4}) {
						t.Fatalf("terminal err=%v ledger=%v", err, ledger)
					}
				} else if err != nil || out.ConfirmedRows != 4 || !slices.Equal(ledger, []int{-1, 2}) {
					t.Fatalf("refresh err=%v ledger=%v rows=%d", err, ledger, out.ConfirmedRows)
				}
			})
		})
	}
}

func TestOBBudgetPrefix(t *testing.T) {
	for _, mode := range []string{"wave", "stream", "pause", "lost", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 3)
				f.req.IndependentPartitions = mode != "wave"
				end := time.Now().UTC().Add(3 * time.Second)
				f.req.Window.End = end
				f.probe = func(id int64, q string, inTx bool) error {
					if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
						time.Sleep(time.Duration(id) * time.Millisecond)
					}
					return nil
				}
				if mode == "unknown" {
					f.commitError = func(id int64) error {
						if id == 3 {
							return &mysql.MySQLError{Number: 6002}
						}
						return nil
					}
				}
				denied := errors.New("paused before issue")
				if mode == "pause" {
					before := f.hooks.BeforeBatch
					f.hooks.BeforeBatch = func(ctx context.Context, b Batch) error {
						if b.Number == 3 {
							return denied
						}
						return before(ctx, b)
					}
				}
				f.deleteResult = func(id int64) (driver.Result, error) {
					delay := []int{0, -40, -110, 5}[id]
					if mode == "unknown" && id == 3 {
						delay = -120
					}
					time.Sleep(time.Until(end.Add(time.Duration(delay) * time.Millisecond)))
					return driver.RowsAffected(1), nil
				}
				runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := runner.(*obRun)
				r.refreshedWave = true
				released := 0
				r.SetCommitBudgetRelease(func(_ context.Context, b Batch, stop bool) error {
					if b.Number != 1 || stop || len(f.receipts) != 0 {
						t.Error("prefix release out of order")
					}
					released++
					if mode == "lost" {
						return ErrReceipt
					}
					return nil
				})
				out, err := runner.Run(t.Context())
				if mode == "unknown" {
					if !out.Frozen || !errors.Is(err, ErrCommitUnknown) || out.Effect != Unknown || released != 0 || out.ConfirmedRows != 0 || out.Dispositions[3].Commit.ErrorNumber != 6002 {
						t.Fatalf("uncertain peer err=%v releases=%d", err, released)
					}
					return
				}
				if mode == "lost" {
					if !out.Frozen || len(out.Deferred) != 1 || out.ConfirmedRows != 0 || !errors.Is(err, ErrReceipt) {
						t.Fatal("crossed failed receipt")
					}
					return
				}
				want := ErrWindow
				if mode == "pause" {
					want = denied
				}
				if !errors.Is(err, want) || out.Frozen || released != 1 || len(out.Deferred) != 0 || len(out.Pending) != 1 || out.Pending[0].Number != 3 || out.ConfirmedRows != 1 || out.Cursors["p1"].Number != 2 || len(f.receipts) != 1 || f.receipts[0].Number != 2 {
					t.Fatalf("err=%v release=%d pending=%d deferred=%d rows=%d", err, released, len(out.Pending), len(out.Deferred), out.ConfirmedRows)
				}
			})
		})
	}
}

func TestOBBudgetZeroTiming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 2)
		counts := map[string]int{}
		f.req.OnPhaseTiming = func(name string, d time.Duration) {
			if d == 0 {
				counts[name]++
			}
		}
		out, err := f.obRun()
		if err != nil || out.Batches != 4 || counts["post_delete_route"] != 4 || counts["commit"] != 4 {
			t.Fatalf("err=%v samples=%v", err, counts)
		}
	})
}

func TestOBRecoveryAdmissionRace(t *testing.T) {
	for _, phase := range []string{"preflight", "register", "undo_lost"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				var reads, writes atomic.Int32
				f.probe = func(_ int64, q string, inTx bool) error {
					if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads.Add(1) == 2 {
						time.Sleep(100 * time.Millisecond)
					}
					return nil
				}
				f.deleteResult = func(int64) (driver.Result, error) {
					if writes.Add(1) == 1 {
						time.Sleep(2950 * time.Millisecond)
					}
					return driver.RowsAffected(1), nil
				}
				holds := 0
				before := f.hooks.BeforeBatch
				f.hooks.BeforeBatch = func(ctx context.Context, b Batch) error {
					holds++
					if holds == 2 && phase != "register" {
						time.Sleep(2880 * time.Millisecond)
					}
					return before(ctx, b)
				}
				var registered, released, undone []int
				permit := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					for _, b := range bs {
						registered = append(registered, b.Number)
					}
					if bs[0].Number == 2 && phase == "register" {
						time.Sleep(2880 * time.Millisecond)
					}
					return permit(ctx, bs)
				}
				f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
					released = append(released, b.Number)
					return nil
				}
				runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := runner.(*obRun)
				r.SetCommitBudgetRelease(func(_ context.Context, b Batch, stop bool) error {
					if stop {
						t.Error("unexpected stop")
					}
					released = append(released, b.Number)
					return nil
				})
				confirmed := 0
				r.SetPartitionRecoveryV1(func(_ context.Context, event int, stop string, bs []Batch, es []Effect, _ int64, next int) error {
					confirmed++
					if event != 1 || stop != "" || next != len(released)+1 || len(bs) != len(released) || es[0] != RolledBack {
						t.Error("wrong event")
					}
					return nil
				}, func(_ context.Context, bs []Batch) error {
					for _, b := range bs {
						undone = append(undone, b.Number)
					}
					if phase == "undo_lost" {
						return ErrReceipt
					}
					return nil
				})
				out, err := r.Run(t.Context())
				if phase == "undo_lost" {
					if !out.Frozen || confirmed != 0 || len(registered) != 1 || !errors.Is(err, ErrOBRecoveryUnconfirmed) {
						t.Fatalf("undo=%v frozen=%v err=%v", undone, out.Frozen, err)
					}
					return
				}
				if err != nil || confirmed != 1 || out.ConfirmedRows != 4 || out.Frozen || len(registered) != 4+len(released) {
					t.Fatalf("%v rows=%d events=%d registered=%v released=%v undo=%v", err, out.ConfirmedRows, confirmed, registered, released, undone)
				}
				for i, n := range registered {
					if n != i+1 {
						t.Fatal("noncontiguous", registered)
					}
				}
				if phase == "register" && (!slices.Equal(released, []int{1, 2}) || len(undone) > 0) || phase == "preflight" && (!slices.Equal(undone, []int{2}) || len(released) != 1) {
					t.Fatal(undone, released)
				}
			})
		})
	}
}

// Both t2 (already committed) and r1 (ready to register) appear during
// the first receipt. Dispatch r1 immediately, then persist t2 even though
// r1 cannot finish until that receipt arrives.
func TestOBRecoveryReadyAndFlushable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 3)
		rows := int64(3)
		f.req.Remaining.Rows = &rows
		f.probe = func(id int64, q string, inTx bool) error {
			if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				time.Sleep(time.Duration(id) * 10 * time.Millisecond)
			}
			return nil
		}
		var order []string
		wait := make(chan struct{})
		permit, receipt := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			for _, b := range bs {
				order = append(order, "permit"+b.Writer.Worker)
			}
			return permit(ctx, bs)
		}
		f.hooks.AfterCommitWave = func(ctx context.Context, rcs []Receipt) error {
			for _, rc := range rcs {
				order = append(order, "receipt"+rc.Batch.Writer.Worker)
				if rc.Number == 1 {
					time.Sleep(100 * time.Millisecond)
				}
				if rc.Number == 2 {
					close(wait)
				}
			}
			return receipt(ctx, rcs)
		}
		f.deleteResult = func(id int64) (driver.Result, error) {
			switch id {
			case 1:
				time.Sleep(15 * time.Millisecond)
			case 2:
				time.Sleep(20 * time.Millisecond)
			case 3:
				awaitOBPeer(t, wait, "t2 receipt")
			}
			return driver.RowsAffected(1), nil
		}
		runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
		if err != nil || !runner.(*obRun).SetPartitionCoalescingV1() {
			t.Fatal(err)
		}
		out, err := runner.Run(t.Context())
		if err != nil || out.ConfirmedRows != 3 || !slices.Equal(order, []string{"permit1", "permit2", "receipt1", "permit3", "receipt2", "receipt3"}) {
			t.Fatal(err, order)
		}
	})
}

func TestOBRecoveryInterruptedDrain(t *testing.T) {
	for _, mode := range []string{"aged_pause", "preflight_peer_failed"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				signal, cancel := context.WithCancel(t.Context())
				defer cancel()
				parent := readDrainParent{Context: t.Context(), read: signal}
				var released, undone int
				if mode == "aged_pause" {
					f.emptyPartition = "p0"
					permit := f.hooks.BeforeStatementWave
					f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
						cancel()
						time.Sleep(2100 * time.Millisecond)
						return permit(ctx, bs)
					}
				} else {
					f.probe = func(id int64, q string, inTx bool) error {
						if id == 2 && !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
							time.Sleep(time.Millisecond)
						}
						return nil
					}
					f.deleteResult = func(int64) (driver.Result, error) {
						time.Sleep(5 * time.Millisecond)
						return nil, &mysql.MySQLError{Number: 1064}
					}
					f.hooks.BeforeBatch = func(ctx context.Context, b Batch) error {
						if b.Number == 2 {
							time.Sleep(10 * time.Millisecond)
						}
						return nil
					}
				}
				f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { released++; return nil }
				rr, err := f.engine.NewRun(parent, f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				r := rr.(*obRun)
				r.SetCommitBudgetRelease(func(context.Context, Batch, bool) error { return ErrReceipt })
				r.SetPartitionRecoveryV1(func(context.Context, int, string, []Batch, []Effect, int64, int) error {
					t.Error("mixed recovery")
					return ErrReceipt
				}, func(_ context.Context, bs []Batch) error { undone += len(bs); return nil })
				out, err := r.Run(parent)
				if out.Frozen || r.recovery.total != 0 || errors.Is(err, ErrOBRecoveryUnconfirmed) || mode == "aged_pause" && (released != 1 || !errors.Is(err, context.Canceled)) || mode != "aged_pause" && (undone != 1 || !errors.Is(err, ErrWrite)) {
					t.Fatalf("err=%v frozen=%v released=%d undone=%d", err, out.Frozen, released, undone)
				}
			})
		})
	}
}

func TestOBRecoveryMixedLockWait(t *testing.T) {
	for _, v1 := range []bool{false, true} {
		for _, waitFirst := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 2)
				var reads, writes atomic.Int32
				f.probe = func(id int64, q string, inTx bool) error {
					if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads.Add(1) == 2 {
						time.Sleep(10 * time.Millisecond)
					}
					return nil
				}
				f.deleteResult = func(int64) (driver.Result, error) {
					first := writes.Add(1) == 1
					time.Sleep(2950 * time.Millisecond)
					if first == waitFirst {
						return nil, &mysql.MySQLError{Number: 1205}
					}
					return driver.RowsAffected(1), nil
				}
				reject := func(context.Context, Batch, OBDeleteDiagnostic) error {
					t.Error("unexpected lock retry or terminal")
					return ErrReceipt
				}
				f.hooks.ReleaseLockWait = reject
				f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { t.Error("unexpected aged"); return ErrReceipt }
				f.hooks.ReleaseTerminalLockWait = reject
				rr, e := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if e != nil {
					t.Fatal(e)
				}
				r := rr.(*obRun)
				released := 0
				r.SetCommitBudgetRelease(func(_ context.Context, b Batch, stop bool) error {
					if stop || b.Number != 1 {
						t.Error("wrong prefix or terminal")
					}
					released++
					return nil
				})
				if v1 && !r.SetPartitionRecoveryV1(func(context.Context, int, string, []Batch, []Effect, int64, int) error {
					t.Error("unexpected recovery")
					return ErrReceipt
				}, func(context.Context, []Batch) error { return nil }) {
					t.Fatal("install")
				}
				out, err := r.Run(t.Context())
				if !errors.Is(err, ErrWrite) || writes.Load() != 2 || r.lockWait.total != 0 || released > 1 || (released == 0) != waitFirst || out.Frozen {
					t.Fatalf("v1=%v waitFirst=%v writes=%d released=%d err=%v frozen=%v", v1, waitFirst, writes.Load(), released, err, out.Frozen)
				}
			})
		}
	}
}

// Batch 1 rolls back for budget, batch 2 reaches COMMIT, batch 3 hits
// 1205 and batch 4 ages during registration. No gap can be crossed.
func TestOBRecoveryMixedPeers(t *testing.T) {
	for _, v1 := range []bool{false, true} {
		for _, fault := range []string{"known", "unknown", "lost_release", "lost_commit_receipt"} {
			t.Run(fault, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f := independentFixture(t, 4)
					f.probe = func(id int64, q string, inTx bool) error {
						if !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
							time.Sleep(time.Duration(id) * 10 * time.Millisecond)
						}
						return nil
					}
					grant := f.hooks.BeforeStatementWave
					f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
						if bs[0].Number == 4 {
							time.Sleep(2100 * time.Millisecond)
						}
						return grant(ctx, bs)
					}
					var writes atomic.Int32
					f.deleteResult = func(id int64) (driver.Result, error) {
						writes.Add(1)
						switch id {
						case 1:
							time.Sleep(2950 * time.Millisecond)
						case 2:
							time.Sleep(2500 * time.Millisecond)
						case 3:
							time.Sleep(2900 * time.Millisecond)
							return nil, &mysql.MySQLError{Number: 1205}
						default:
							t.Error("unexpected delete")
						}
						return driver.RowsAffected(1), nil
					}
					if fault == "unknown" {
						f.commitError = func(int64) error { return &mysql.MySQLError{Number: 6002} }
					}
					if fault == "lost_commit_receipt" {
						f.hooks.AfterCommit = func(context.Context, Receipt) error { return ErrReceipt }
					}
					reject := func(context.Context, Batch, OBDeleteDiagnostic) error {
						t.Error("unexpected 1205 retry")
						return ErrReceipt
					}
					f.hooks.ReleaseLockWait = reject
					f.hooks.ReleaseTerminalLockWait = reject
					f.hooks.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { t.Error("crossed gap"); return ErrReceipt }
					rr, e := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
					if e != nil {
						t.Fatal(e)
					}
					r := rr.(*obRun)
					released := 0
					r.SetCommitBudgetRelease(func(_ context.Context, b Batch, stop bool) error {
						if stop || b.Number != 1 {
							t.Error("invalid budget release")
						}
						released++
						if fault == "lost_release" {
							return ErrReceipt
						}
						return nil
					})
					if v1 && !r.SetPartitionRecoveryV1(func(context.Context, int, string, []Batch, []Effect, int64, int) error {
						t.Error("mixed recovery")
						return ErrReceipt
					}, func(context.Context, []Batch) error { return nil }) {
						t.Fatal("install")
					}
					out, err := r.Run(t.Context())
					wantAck := Unconfirmed
					if fault == "unknown" {
						wantAck = NotDue
					}
					if err == nil || !out.Frozen || writes.Load() != 3 || r.lockWait.total != 0 || released > 1 || (released == 0) != (fault == "unknown") || (out.ConfirmedRows == 1) != (fault == "known") || out.Dispositions[4].Ack != wantAck || fault == "unknown" && !errors.Is(err, ErrCommitUnknown) || strings.HasPrefix(fault, "lost") && !errors.Is(err, ErrReceipt) {
						t.Fatalf("v1=%v err=%v frozen=%v writes=%d released=%d confirmed=%d aged=%v", v1, err, out.Frozen, writes.Load(), released, out.ConfirmedRows, out.Dispositions[4].Ack)
					}
				})
			})
		}
	}
}
