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

// Model the interval between a hard deadline and delivery of its timer.
// A child with a later deadline inherits this one without arming a new timer.
type obDelayedDeadline struct {
	context.Context
	end time.Time
}

func (c obDelayedDeadline) Deadline() (time.Time, bool) { return c.end, true }

func TestOBWriteProofDeadline(t *testing.T) {
	for _, tc := range []struct {
		name, expireAt  string
		direct, success bool
	}{
		{"failed_delete", "delete", false, false},
		{"lock_wait", "delete", false, false},
		{"proxy_route", obRouteSQL, false, false},
		{"proxy_state", obTxStateSQL, false, false},
		{"rows_affected", obTxMarkerSQL, false, false},
		{"rollback_failure", "delete", false, false},
		{"proxy_marker", obTxMarkerSQL, false, false},
		{"successful_delete", obTxMarkerSQL, false, true},
		{"direct_route", "SHOW COUNT(*) WARNINGS", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := obWriters(t, 1, !tc.direct)
				if tc.name == "rollback_failure" {
					f.fault = "rollback"
				}
				// The run timer fires at the same instant as the hard deadline,
				// while the write context still reports a nil Err.
				duration := time.Second
				f.req.Remaining.Duration = &duration
				parent := obDelayedDeadline{t.Context(), time.Now().Add(duration)}
				var op, write context.Context
				before := f.hooks.BeforeStatement
				f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
					op = ctx
					return before(ctx, b)
				}
				expired, lateQueries := false, 0
				expire := func() {
					<-op.Done()
					end, ok := write.Deadline()
					if !ok || !end.Equal(parent.end) || !time.Now().Equal(end) || write.Err() != nil ||
						!errors.Is(op.Err(), context.DeadlineExceeded) {
						t.Errorf("expected operation timeout before write cancellation")
					}
					expired = true
				}
				editDrainScript(t, f.conns[0], func(s *mysqlScript) {
					s.observeSQL = func(ctx context.Context, q string) {
						if strings.HasPrefix(q, "DELETE ") {
							write = ctx
						}
					}
				})
				f.deleteResult = func(int64) (driver.Result, error) {
					if tc.expireAt == "delete" {
						expire()
					}
					if tc.success {
						return driver.RowsAffected(1), nil
					}
					if tc.name == "rows_affected" {
						return driver.ResultNoRows, nil
					}
					if tc.name == "lock_wait" {
						return nil, &mysql.MySQLError{Number: 1205}
					}
					return nil, errors.New("private DELETE failure")
				}
				f.probe = func(_ int64, q string, inTx bool) error {
					if inTx && write != nil {
						if expired {
							lateQueries++
						} else if q == tc.expireAt {
							expire()
						}
					}
					return nil
				}
				runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				out, err := runner.Run(parent)
				if !expired || !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrCommitUnknown) ||
					!tc.success && !errors.Is(err, ErrWrite) || !out.Frozen || out.Effect != Unknown ||
					out.Dispositions[1].Effect != Unknown || len(out.Pending) != 1 || out.StructureStage != "ob_tx_commit_route" ||
					len(out.Cursors) != 0 || len(f.receipts) != 0 || out.ConfirmedRows != 0 ||
					f.writes.Load() != 1 || f.commits.Load() != 0 || f.deleteRollbacks.Load() != 1 ||
					strings.Contains(err.Error(), "private") {
					t.Fatalf("err=%v expired=%t frozen=%t effect=%s pending=%d stage=%s", err, expired, out.Frozen, out.Effect, len(out.Pending), out.StructureStage)
				}
				if !errors.Is(err, ErrIdentity) || errors.Is(err, ErrRollback) != (tc.name == "rollback_failure") {
					t.Fatalf("lost proof or rollback classification: %v", err)
				}
				if lateQueries != 0 {
					t.Fatalf("%d queries after proof deadline", lateQueries)
				}
			})
		})
	}
	t.Run("partition_lock_wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f, ledger := obLockWriters(t, 2, &mysql.MySQLError{Number: 1205})
			// Leave both op.Err and write.Err nil at the hard deadline.
			// A normally retryable 1205 must not release the second batch.
			parent := obDelayedDeadline{t.Context(), time.Now().Add(time.Second)}
			exec := f.deleteResult
			f.deleteResult = func(id int64) (driver.Result, error) {
				res, err := exec(id)
				if id == 2 {
					time.Sleep(time.Until(parent.end))
				}
				return res, err
			}
			released := 0
			f.hooks.ReleaseLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error {
				released++
				return nil
			}
			f.hooks.ReleaseTerminalLockWait = f.hooks.ReleaseLockWait
			runner, err := f.engine.NewRun(t.Context(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			out, err := runner.Run(parent)
			if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrCommitUnknown) ||
				!out.Frozen || len(out.Pending) != 1 || out.Pending[0].Number != 2 ||
				out.Dispositions[2].Effect != Unknown || out.Dispositions[2].Delete.ErrorNumber != 1205 ||
				released != 0 || f.writes.Load() != 2 || f.commits.Load() != 1 || f.deleteRollbacks.Load() != 1 ||
				len(*ledger) != 1 || (*ledger)[0] != 1 || out.ConfirmedRows != 1 {
				t.Fatalf("err=%v frozen=%t pending=%d released=%d ledger=%v", err, out.Frozen, len(out.Pending), released, *ledger)
			}
		})
	})
}

// The run fence can close before the write deadline. A failed DELETE may
// still prove rollback until the hard fence, even with just 1ns remaining.
func TestOBWriteProofCancellation(t *testing.T) {
	for _, mode := range []string{"duration", "window", "stop", "hard_cancel", "just_in_time"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := obWriters(t, 1, true)
				parent, cancel := context.WithCancel(t.Context())
				defer cancel()
				duration := time.Second
				if mode == "duration" {
					f.req.Remaining.Duration = &duration
				} else if mode == "window" {
					f.req.Window.End = time.Now().UTC().Add(duration)
				}
				var runner OBRunner
				var err error
				f.deleteResult = func(int64) (driver.Result, error) {
					switch mode {
					case "duration", "window":
						time.Sleep(duration + time.Nanosecond)
					case "stop":
						runner.Stop()
					case "hard_cancel":
						cancel()
					case "just_in_time":
						time.Sleep(f.req.Remaining.Statement - time.Nanosecond)
					}
					return nil, errors.New("private DELETE failure")
				}
				markers := 0
				f.probe = func(_ int64, q string, inTx bool) error {
					if inTx && f.writes.Load() > 0 && q == obTxMarkerSQL {
						markers++
					}
					return nil
				}
				runner, err = f.engine.NewRun(parent, f.conns, f.req, f.hooks)
				if err != nil {
					t.Fatal(err)
				}
				out, err := runner.Run(parent)
				if !errors.Is(err, ErrWrite) || f.writes.Load() != 1 || f.deleteRollbacks.Load() != 1 ||
					f.commits.Load() != 0 || len(f.receipts) != 0 || len(out.Cursors) != 0 {
					t.Fatalf("unexpected write or rollback: %v", err)
				}
				if mode == "hard_cancel" {
					if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrCommitUnknown) ||
						!out.Frozen || out.Effect != Unknown || markers != 0 || len(out.Pending) != 1 {
						t.Fatalf("hard cancellation accepted proof: %v", err)
					}
				} else if markers != 1 || errors.Is(err, ErrCommitUnknown) || out.Frozen || out.Effect != RolledBack {
					t.Fatalf("timely proof rejected: markers=%d effect=%s err=%v", markers, out.Effect, err)
				}
			})
		})
	}
}
