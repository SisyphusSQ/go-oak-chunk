package periodic

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

func independentFixture(t *testing.T, writers int) *obFixture {
	t.Helper()
	return independentPartitions(t, writers, writers)
}

func independentPartitions(t *testing.T, writers, partitions int) *obFixture {
	t.Helper()
	f := obPartitionFixture(t, writers, partitions, true, "")
	f.req = f.engine.WithIndependentPartitions(f.req, nil)
	f.req.CatalogRecheckInterval = time.Minute
	f.req.Remaining.Statement = 5 * time.Second
	f.hooks.BeforeStatement = func(context.Context, Batch) (StatementPermit, error) {
		t.Error("independent writer bypassed atomic registration")
		return StatementPermit{}, ErrBeforeStatement
	}
	f.hooks.BeforeStatementWave = func(_ context.Context, batches []Batch) ([]StatementPermit, error) {
		permits := make([]StatementPermit, len(batches))
		for i, b := range batches {
			permits[i] = StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}
		}
		return permits, nil
	}
	f.hooks.AfterCommitWave = func(_ context.Context, receipts []Receipt) error {
		f.receipts = append(f.receipts, receipts...)
		return nil
	}
	return f
}

func configureOBDrivers(t *testing.T, f *obFixture, setup func(uint64, *mysqlScript)) {
	t.Helper()
	for i, c := range f.conns {
		if err := c.Raw(func(raw any) error {
			setup(f.req.Writers[i].ConnectionID, raw.(*mysqlScript))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// Timers only guard against a deadlock. Progress is asserted by an event
// from the other writer, never by sleeping for a scheduling interval.
func awaitOBPeer(t *testing.T, event <-chan struct{}, stage string) {
	t.Helper()
	select {
	case <-event:
	case <-time.After(3 * time.Second):
		t.Errorf("timed out waiting for %s", stage)
	}
}

func TestOBIndependentSlowPartition(t *testing.T) {
	for _, stage := range []string{"candidate", "prepare"} {
		t.Run(stage, func(t *testing.T) {
			f := independentFixture(t, 2)
			entered, fastDone := make(chan struct{}), make(chan struct{})
			var stalled atomic.Bool
			f.probe = func(id int64, q string, inTx bool) error {
				candidate := !inTx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)")
				prepare := inTx && strings.HasSuffix(q, "LIMIT 0 FOR UPDATE")
				if stage == "candidate" && candidate || stage == "prepare" && prepare {
					if id == 1 && !stalled.Swap(true) {
						close(entered)
						awaitOBPeer(t, fastDone, "two durable pages from the fast partition")
					} else if id == 2 {
						awaitOBPeer(t, entered, "blocked first writer")
					}
				}
				return nil
			}
			record := f.hooks.AfterCommitWave
			f.hooks.AfterCommitWave = func(ctx context.Context, receipts []Receipt) error {
				if err := record(ctx, receipts); err != nil {
					return err
				}
				if len(f.receipts) == 2 {
					close(fastDone)
				}
				return nil
			}
			out, err := f.obRun()
			if err != nil || out.Reason != oak.ControlledExhausted || out.ConfirmedRows != 4 || len(f.receipts) != 4 ||
				len(out.Cursors) != 2 || !stalled.Load() || f.commits.Load() != 4 {
				t.Fatalf("err=%v rows=%d commits=%d receipts=%d", err, out.ConfirmedRows, f.commits.Load(), len(f.receipts))
			}
			first, second := f.receipts[0].Batch, f.receipts[1].Batch
			if first.Writer.ConnectionID != 2 || first.Next.Partition != second.Next.Partition ||
				!obAdvances(f.req.Plan, first.Next, second.Next) || second.CommittedRows != 1 {
				t.Fatal("fast partition did not advance from its first durable cursor")
			}
		})
	}
}

// The second writer cannot finish until a fresh permit has been requested
// for the first partition. A read-ahead-only implementation deadlocks here.
func TestOBIndependentSlowDelete(t *testing.T) {
	f := independentFixture(t, 2)
	maxRows := int64(3)
	f.req.Remaining.Rows = &maxRows
	entered, next := make(chan struct{}), make(chan struct{})
	var numbers [3]atomic.Int32
	var first string
	authorize := f.hooks.BeforeStatementWave
	f.hooks.BeforeStatementWave = func(ctx context.Context, batches []Batch) ([]StatementPermit, error) {
		for _, b := range batches {
			numbers[b.Writer.ConnectionID].Store(int32(b.Number))
			switch b.Number {
			case 1:
				first = b.Next.Partition
			case 3:
				if b.Next.Partition != first || b.CommittedRows != 1 || len(f.receipts) != 1 {
					t.Error("third permit without the durable prefix or on the still busy partition")
				}
				close(next)
			}
		}
		return authorize(ctx, batches)
	}
	f.deleteResult = func(id int64) (driver.Result, error) {
		switch numbers[id].Load() {
		case 1:
			awaitOBPeer(t, entered, "second DELETE in flight")
		case 2:
			close(entered)
			awaitOBPeer(t, next, "third permit")
		}
		return driver.RowsAffected(1), nil
	}
	out, err := f.obRun()
	if err != nil || out.Reason != oak.ControlledBudgetReached || out.ConfirmedRows != 3 ||
		f.writes.Load() != 3 || len(f.receipts) != 3 || len(out.Pending) != 0 {
		t.Fatalf("err=%v rows=%d writes=%d receipts=%d", err, out.ConfirmedRows, f.writes.Load(), len(f.receipts))
	}
	for i, rc := range f.receipts {
		if rc.Number != i+1 || rc.CommittedRows != int64(i+1) || rc.Batch.Next.Confirmed != rc.CommittedRows {
			t.Fatalf("receipt %d crossed a gap", rc.Number)
		}
	}
}

func TestOBIndependentGap(t *testing.T) {
	for _, fault := range []string{"commit", "receipt"} {
		t.Run(fault, func(t *testing.T) {
			f := independentFixture(t, 2)
			var first atomic.Uint64
			register := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, batches []Batch) ([]StatementPermit, error) {
				if batches[0].Number == 1 {
					first.Store(batches[0].Writer.ConnectionID)
				}
				return register(ctx, batches)
			}
			peer, receiptFailed := make(chan struct{}), make(chan struct{})
			// Inject the lost acknowledgement by registration number, not slot.
			configureOBDrivers(t, f, func(id uint64, s *mysqlScript) {
				commit := s.commit
				s.commit = func() error {
					if first.Load() == id {
						awaitOBPeer(t, peer, "peer commit")
						if fault == "commit" {
							return &mysql.MySQLError{Number: 6002, Message: "private commit reply"}
						}
						return commit()
					}
					if fault == "receipt" {
						// The second commit can only be reported after losing the
						// first receipt. Its evidence must not close the gap.
						close(peer)
						awaitOBPeer(t, receiptFailed, "first receipt attempt")
						return commit()
					}
					err := commit()
					close(peer)
					return err
				}
			})
			var audited int
			f.hooks.AfterCommit = func(ctx context.Context, rc Receipt) error {
				if !OBReceiptDeferred(ctx) || rc.Number != 2 || len(rc.Batch.Next.Key) != 0 || rc.CommittedRows != 0 {
					t.Error("deferred receipt contained a usable checkpoint")
				}
				audited++
				return nil
			}
			wantErr, wantEffect, committed := ErrCommitUnknown, Unknown, int64(1)
			if fault == "receipt" {
				wantErr, wantEffect, committed = ErrReceipt, Committed, 2
				f.hooks.AfterCommitWave = func(_ context.Context, rs []Receipt) error {
					if len(rs) != 1 || rs[0].Number != 1 {
						t.Error("unexpected receipt past gap")
					}
					close(receiptFailed)
					return errors.New("private receipt")
				}
			}
			out, err := f.obRun()
			if d := out.Dispositions[1].Commit; fault == "commit" && (d.Kind != "server" || d.ErrorNumber != 6002) ||
				out.Dispositions[2].Commit != (OBCommitDiagnostic{}) {
				t.Fatal("commit error attributed to the wrong writer")
			}
			if !errors.Is(err, wantErr) || !out.Frozen || out.Dispositions[1].Effect != wantEffect ||
				len(out.Pending) != 2 || out.ConfirmedRows != 0 || out.CommittedRows != committed || len(out.Cursors) != 0 ||
				len(out.Deferred) != 1 || audited != 1 || len(f.receipts) != 0 || f.writes.Load() != 2 {
				t.Fatalf("err=%v frozen=%t confirmed=%d committed=%d pending=%d deferred=%d audited=%d",
					err, out.Frozen, out.ConfirmedRows, out.CommittedRows, len(out.Pending), len(out.Deferred), audited)
			}
		})
	}
}

func TestOBIndependentRequiresAtomicHooks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		missing error
	}{
		{"nonpartitioned", ErrPlan},
		{"missing_permit", ErrBeforeStatement},
		{"missing_receipt", ErrAfterCommit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := independentFixture(t, 2)
			switch tc.name {
			case "nonpartitioned":
				f = obTest(t, false)
				f.req = f.engine.WithIndependentPartitions(f.req, nil)
			case "missing_permit":
				f.hooks.BeforeStatementWave = nil
			case "missing_receipt":
				f.hooks.AfterCommitWave = nil
			}
			_, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
			if !errors.Is(err, tc.missing) || f.writes.Load() > 0 || len(f.calls) != 0 {
				t.Fatalf("unexpected admission: err=%v", err)
			}
		})
	}
}

func TestOBIndependentPermitAndReceipt(t *testing.T) {
	t.Run("pin rejection before registration", func(t *testing.T) {
		f := independentFixture(t, 2)
		f.emptyPartition, f.fault = "p0", "pin"
		out, err := f.obRun()
		d := out.Dispositions[1]
		if err == nil || out.Frozen || out.NextNumber != 2 || len(out.Pending) != 1 || out.Pending[0].Number != 1 ||
			out.StructureStage != "ob_batch_pin" || !d.BeforeGuard || d.Effect != NoWrite || d.Ack != NotDue ||
			d.Phase != "structure" || len(f.calls) != 0 || f.writes.Load() != 0 || len(out.Cursors) != 0 {
			t.Fatalf("err=%v rejection=%+v pending=%d", err, d, len(out.Pending))
		}
	})
	t.Run("fresh authorization for each page", func(t *testing.T) {
		f := independentFixture(t, 2)
		f.emptyPartition = "p0"
		authorize := f.hooks.BeforeStatementWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, batches []Batch) ([]StatementPermit, error) {
			ps, err := authorize(ctx, batches)
			if batches[0].Number == 2 {
				ps[0].Authorized = false
			}
			return ps, err
		}
		out, err := f.obRun()
		if !errors.Is(err, ErrBeforeStatement) || f.writes.Load() != 1 || out.ConfirmedRows != 1 ||
			out.Cursors["p1"].Number != 1 || len(f.receipts) != 1 || out.Dispositions[2].Effect != NoWrite {
			t.Fatalf("err=%v writes=%d confirmed=%d", err, f.writes.Load(), out.ConfirmedRows)
		}
	})
	t.Run("lost receipt freezes before next page", func(t *testing.T) {
		f := independentFixture(t, 2)
		f.emptyPartition = "p0"
		f.hooks.AfterCommitWave = func(context.Context, []Receipt) error {
			return errors.New("private receipt")
		}
		out, err := f.obRun()
		if !errors.Is(err, ErrReceipt) || !out.Frozen || f.writes.Load() != 1 || out.CommittedRows != 1 ||
			out.ConfirmedRows != 0 || len(out.Cursors) != 0 || len(out.Pending) != 1 || out.Dispositions[1].Ack != Unconfirmed {
			t.Fatalf("err=%v frozen=%t writes=%d confirmed=%d", err, out.Frozen, f.writes.Load(), out.ConfirmedRows)
		}
	})
}

func TestOBIndependentGuardPanicRollsBack(t *testing.T) {
	for _, stage := range []string{"prepare", "permit"} {
		t.Run(stage, func(t *testing.T) {
			f := independentFixture(t, 2)
			want := ErrBeforeBatch
			if stage == "prepare" {
				f.hooks.BeforeBatch = func(context.Context, Batch) error { panic("private prepare") }
			} else {
				want = ErrBeforeStatement
				f.hooks.BeforeStatementWave = func(context.Context, []Batch) ([]StatementPermit, error) { panic("private permit") }
			}
			r, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			var pinned, rolled atomic.Int32
			f.onPin = func() { pinned.Add(1) }
			configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
				rb := s.rollback
				s.rollback = func() error { rolled.Add(1); return rb() }
			})
			out, err := r.Run(context.Background())
			if !errors.Is(err, want) || strings.Contains(err.Error(), "private") || len(out.Cursors) != 0 ||
				pinned.Load() == 0 || pinned.Load() != rolled.Load() || f.writes.Load() != 0 {
				t.Fatalf("err=%v pins=%d rollbacks=%d", err, pinned.Load(), rolled.Load())
			}
		})
	}
}

func TestOBIndependentConcurrentLockWait(t *testing.T) {
	for _, victim := range []int64{1, 0} {
		f, ledger := obLockWriters(t, victim, &mysql.MySQLError{Number: 1205})
		f.req = f.engine.WithIndependentPartitions(f.req, nil)
		limit := int64(2)
		f.req.Remaining.Rows = &limit
		f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
			if b.Writer.ConnectionID != uint64(victim) || d.ErrorNumber != 1205 || f.deleteRollbacks.Load() != 1 || f.commits.Load() == 0 {
				t.Error("lock-wait release without joined peer outcomes")
			}
			*ledger = append(*ledger, -b.Number)
			return nil
		}
		out, err := f.obRun()
		if victim == 0 { // Two rollbacks cannot be treated as one recoverable lock wait.
			if !errors.Is(err, ErrWrite) || f.writes.Load() != 2 || len(*ledger) != 0 || len(out.Pending) != 2 {
				t.Fatalf("err=%v writes=%d ledger=%v", err, f.writes.Load(), *ledger)
			}
		} else if err != nil || out.Frozen || out.ConfirmedRows != limit || f.writes.Load() != 3 ||
			!slices.Equal(*ledger, []int{-1, 2, 3}) && !slices.Equal(*ledger, []int{1, -2, 3}) {
			t.Fatalf("err=%v rows=%d writes=%d ledger=%v", err, out.ConfirmedRows, f.writes.Load(), *ledger)
		}
	}
}

func TestOBIndependentTerminalLockWait(t *testing.T) {
	f, ledger := obLockWriters(t, 0, &mysql.MySQLError{Number: 1205})
	f.req = f.engine.WithIndependentPartitions(f.req, nil)
	f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
		if d.ErrorNumber != 1205 || f.deleteRollbacks.Load() != 2 {
			t.Fatal("terminal release before both verified rollbacks")
		}
		*ledger = append(*ledger, -b.Number)
		return nil
	}
	out, err := f.obRun()
	if !errors.Is(err, ErrWrite) || out.Ack != Durable || out.Effect != RolledBack || out.Frozen ||
		out.Last == nil || out.Last.Number != 1 || len(out.Pending)+len(out.Cursors) != 0 ||
		!slices.Equal(*ledger, []int{-1, -2}) || f.writes.Load() != 2 {
		t.Fatalf("terminal waits were retried or not settled in order: err=%v ledger=%v", err, *ledger)
	}
}

func TestOBIndependentLockWait(t *testing.T) {
	for _, fault := range []string{"recover", "rollback", "commit_drift"} {
		t.Run(fault, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.emptyPartition = "p0"
			f.fault = fault
			var reads, tries atomic.Int32
			f.probe = func(_ int64, q string, _ bool) error {
				if strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && strings.Contains(q, "PARTITION (`p1`)") {
					reads.Add(1)
				}
				return nil
			}
			f.deleteResult = func(int64) (driver.Result, error) {
				if tries.Add(1) == 1 {
					return nil, &mysql.MySQLError{Number: 1205, Message: "private conflict"}
				}
				return driver.RowsAffected(1), nil
			}
			var releases int
			f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
				if d.Kind != "server" || d.ErrorNumber != 1205 || b.Number != 1 || f.deleteRollbacks.Load() != 1 {
					t.Error("missing confirmed lock wait rollback")
				}
				releases++
				return nil
			}
			var issued []Batch
			register := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, batches []Batch) ([]StatementPermit, error) {
				if batches[0].Number == 2 && (releases != 1 || reads.Load() < 2) {
					t.Error("stale lock retry")
				}
				issued = append(issued, batches...)
				return register(ctx, batches)
			}
			out, err := f.obRun()
			if fault != "recover" {
				if err == nil || releases != 0 || !out.Frozen || tries.Load() != 1 || len(out.Cursors) != 0 || out.Dispositions[1].Effect != Unknown {
					t.Fatalf("unsafe recovery err=%v attempts=%d released=%d frozen=%t", err, tries.Load(), releases, out.Frozen)
				}
				return
			}
			if err != nil || out.Frozen || len(issued) != 3 || releases != 1 || out.ConfirmedRows != 2 ||
				out.Cursors["p1"].Number != 3 || issued[0].CandidateDigest == issued[1].CandidateDigest ||
				!slices.EqualFunc(issued[0].Next.Key, issued[1].Next.Key, bytes.Equal) || !slices.Equal(f.calls, []int{1, 2, 3}) {
				t.Fatalf("err=%v permits=%d released=%d confirmed=%d", err, len(issued), releases, out.ConfirmedRows)
			}
		})
	}
}

func TestOBIndependentBudgetAndResume(t *testing.T) {
	f := independentFixture(t, 8)
	limit := int64(9)
	f.req.Remaining.Rows = &limit
	out, err := f.obRun()
	if err != nil || out.Reason != oak.ControlledBudgetReached || out.ConfirmedRows != limit ||
		out.NextNumber != 10 || f.writes.Load() != 9 || len(out.Pending) != 0 {
		t.Fatalf("err=%v confirmed=%d writes=%d", err, out.ConfirmedRows, f.writes.Load())
	}
	f.req.Resume, f.req.Confirmed, f.req.NextNumber = out.Cursors, out.ConfirmedRows, out.NextNumber
	f.req.Remaining.Rows = nil
	resumed, err := f.obRun()
	if err != nil || resumed.Reason != oak.ControlledExhausted || resumed.ConfirmedRows != 16 ||
		resumed.Batches != 7 || f.writes.Load() != 16 || len(f.receipts) != 16 || len(resumed.Cursors) != 8 {
		t.Fatalf("resume err=%v confirmed=%d writes=%d", err, resumed.ConfirmedRows, f.writes.Load())
	}
	for i, rc := range f.receipts {
		if rc.Number != i+1 || rc.CommittedRows != int64(i+1) || rc.Batch.Next.Confirmed != rc.CommittedRows {
			t.Fatalf("bad receipt %d after resume", rc.Number)
		}
	}
}

func TestOBIndependentRetryDoesNotRaisePeerLimit(t *testing.T) {
	f := independentFixture(t, 2)
	f.req.Remaining.BatchSize = 600
	r, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	// Reproduce the first dispatch after a confirmed lock-wait release.
	// Spare row credit cannot enlarge the approved batch on a sibling.
	r.(*obRun).lockWait.partitions = map[string]*obLockWaitPartition{"p0": {attempts: 1, size: 300}}
	var observed atomic.Int32
	configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
		query := s.query
		s.query = func(q string, args []driver.NamedValue) (driver.Rows, error) {
			if strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				observed.Add(1)
				want := int64(600)
				if strings.Contains(q, "PARTITION (`p0`)") {
					want = 300
				}
				if limit := args[len(args)-1].Value; limit != want {
					t.Errorf("LIMIT %v, want %d", limit, want)
				}
			}
			return query(q, args)
		}
	})
	out, err := r.Run(context.Background())
	if err != nil || out.ConfirmedRows != 4 || observed.Load() < 4 {
		t.Fatalf("err=%v confirmed=%d reads=%d", err, out.ConfirmedRows, observed.Load())
	}
}

func TestOBIndependentEmptyAndShortPagesReturnCredit(t *testing.T) {
	f := independentFixture(t, 2)
	f.emptyPartition = "p0"
	limit := int64(1)
	f.req.Remaining.Rows = &limit
	f.req.Remaining.BatchSize = 600
	f.deleteResult = func(int64) (driver.Result, error) {
		// The only candidate from the first page disappeared before DELETE.
		if f.writes.Load() == 1 {
			return driver.RowsAffected(0), nil
		}
		return driver.RowsAffected(1), nil
	}
	out, err := f.obRun()
	if err != nil || out.Reason != oak.ControlledBudgetReached || out.ConfirmedRows != 1 ||
		out.Batches != 2 || len(f.receipts) != 2 || f.receipts[0].CommittedRows != 0 ||
		!obAdvances(f.req.Plan, f.receipts[0].Batch.Next, f.receipts[1].Batch.Next) {
		t.Fatalf("err=%v confirmed=%d writes=%d", err, out.ConfirmedRows, f.writes.Load())
	}
}

func TestOBIndependentDuplicateBackend(t *testing.T) {
	f := independentFixture(t, 2)
	r, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	// Rotate two distinct proxies onto the same backend inside the first
	// transactions. Keep any earlier writer active until its peer is rejected.
	f.fault = "duplicate_backend"
	rejected := make(chan struct{})
	var once sync.Once
	configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
		rollback := s.rollback
		s.rollback = func() error {
			once.Do(func() { close(rejected) })
			return rollback()
		}
	})
	f.deleteResult = func(int64) (driver.Result, error) {
		awaitOBPeer(t, rejected, "duplicate backend refusal")
		return driver.RowsAffected(1), nil
	}
	out, err := r.Run(context.Background())
	if !errors.Is(err, ErrIdentity) || f.writes.Load() > 1 || out.ConfirmedRows > 1 {
		t.Fatalf("duplicate backend admitted: err=%v writes=%d confirmed=%d", err, f.writes.Load(), out.ConfirmedRows)
	}
}

func TestOBIndependentDrainWithActiveRead(t *testing.T) {
	f := independentFixture(t, 2)
	entered := make(chan struct{})
	drain := errors.New("controller draining")
	f.hooks.BeforeBatch = func(context.Context, Batch) error {
		awaitOBPeer(t, entered, "active speculative read")
		return drain
	}
	configureOBDrivers(t, f, func(id uint64, s *mysqlScript) {
		s.observeSQL = func(ctx context.Context, q string) {
			if id == 1 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				close(entered)
				awaitOBPeer(t, ctx.Done(), "speculative read cancellation")
			}
		}
	})
	out, err := f.obRun()
	// The controller must distinguish a locally refused admission from
	// cancellation of the outer execution. No peer entered its guard.
	if !errors.Is(err, drain) || errors.Is(err, context.Canceled) || out.Frozen || f.writes.Load() != 0 ||
		len(out.Pending) != 1 || !out.Dispositions[1].BeforeGuard {
		t.Fatalf("err=%v frozen=%t writes=%d pending=%d", err, out.Frozen, f.writes.Load(), len(out.Pending))
	}
}

func TestOBIndependentStopWait(t *testing.T) {
	f := independentFixture(t, 2)
	var active atomic.Int32
	bothReading, unblock := make(chan struct{}), make(chan struct{})
	f.probe = func(_ int64, q string, _ bool) error {
		if strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
			if active.Add(1) == 2 {
				close(bothReading)
			}
			defer active.Add(-1)
			awaitOBPeer(t, unblock, "stop during reads")
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	r, _, err := f.engine.NewBoundRun(ctx, f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := r.Run(ctx)
		done <- err
	}()
	awaitOBPeer(t, bothReading, "two simultaneous reads")
	r.Stop()
	close(unblock)
	if err := r.Wait(ctx); err != nil || active.Load() != 0 {
		t.Fatalf("Wait failed to join all readers: active=%d err=%v", active.Load(), err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) || len(f.calls) != 0 || f.writes.Load() != 0 {
		t.Fatalf("stop err=%v permits=%d writes=%d", err, len(f.calls), f.writes.Load())
	}
}

func TestOBIndependentStopAfterCommit(t *testing.T) {
	f := independentFixture(t, 2)
	f.emptyPartition = "p0"
	r, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
		commit := s.commit
		s.commit = func() error {
			err := commit()
			r.Stop() // target committed, receipt not yet delivered
			return err
		}
	})
	out, err := r.Run(context.Background())
	if !errors.Is(err, context.Canceled) || out.Frozen || len(out.Pending) != 0 || out.ConfirmedRows != 1 ||
		len(f.receipts) != 1 || f.writes.Load() != 1 || out.Cursors["p1"].Number != 1 {
		t.Fatalf("err=%v frozen=%t confirmed=%d receipts=%d", err, out.Frozen, out.ConfirmedRows, len(f.receipts))
	}
}

// Exercise the queue invariant without a clock or scheduler dependency.
func TestOBIndependentRateCancellationRequeuesNonemptyPage(t *testing.T) {
	ctx := context.Background()
	f := independentFixture(t, 2)
	runner, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	p := &obPipeline{
		obRun: runner.(*obRun), out: &OBResult{}, readCtx: ctx,
		events: make(chan *obTurn, 1), running: 1, reserved: 1,
	}
	// Hold the entire bucket so a real page must enter the canceled wait.
	p.rate.init(1, 1)
	p.rate.take(1)
	p.rateCtx, p.stopRate = context.WithCancel(ctx)
	p.stopRate()
	turn := &obTurn{obJob: obJob{conn: f.conns[0], part: "p0", limit: 1, phase: "select", effect: NoWrite}}
	p.start(ctx, turn, nil)
	if err := p.drain(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p.parts, []string{"p0"}) || p.reserved != 0 || len(p.free) != 1 || len(f.calls) != 0 || f.writes.Load() != 0 {
		t.Fatalf("parts=%v reserved=%d free=%v registrations=%v writes=%d", p.parts, p.reserved, p.free, f.calls, f.writes.Load())
	}
}

func TestIndependentDeleteTimeout(t *testing.T) {
	for _, mode := range []string{"retry", "terminal", "receipt", "wrapped", "rollback", "opt_out"} {
		t.Run(mode, func(t *testing.T) {
			var fault error = &mysql.MySQLError{Number: 4012}
			if mode == "wrapped" {
				fault = errors.Join(fault, context.Canceled)
			}
			victim := int64(1)
			if mode == "terminal" {
				victim = 0
			}
			f, ledger := obLockWriters(t, victim, fault)
			f.req = f.engine.WithIndependentPartitions(f.req, nil)
			limit := int64(2)
			f.req.Remaining.Rows = &limit
			if mode == "rollback" {
				f.fault = "rollback"
			}
			release := func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
				if d.ErrorNumber != 4012 || d.Kind != "server" || f.deleteRollbacks.Load() == 0 {
					t.Error("missing rollback evidence")
				}
				*ledger = append(*ledger, -b.Number)
				if mode == "receipt" {
					return ErrReceipt
				}
				return nil
			}
			f.hooks.RecoverDeleteTimeout = mode != "opt_out"
			f.hooks.ReleaseLockWait = release
			f.hooks.ReleaseTerminalLockWait = release
			out, err := f.obRun()
			switch mode {
			case "retry":
				if err != nil || out.Frozen || len(out.Pending)+len(out.Deferred) != 0 || out.ConfirmedRows != 2 || f.writes.Load() != 3 || !slices.Equal(*ledger, []int{-1, 2, 3}) && !slices.Equal(*ledger, []int{1, -2, 3}) {
					t.Fatalf("retry %v ledger=%v writes=%d", err, *ledger, f.writes.Load())
				}
			case "terminal":
				if !errors.Is(err, ErrWrite) || out.Frozen || out.Ack != Durable || out.Effect != RolledBack || len(out.Pending)+len(out.Deferred) != 0 || !slices.Equal(*ledger, []int{-1, -2}) || f.writes.Load() != 2 {
					t.Fatalf("terminal %v ledger=%v", err, *ledger)
				}
			case "receipt":
				if !errors.Is(err, ErrReceipt) || !out.Frozen || f.writes.Load() != 2 {
					t.Fatalf("receipt %v frozen=%t", err, out.Frozen)
				}
			default:
				if err == nil || f.writes.Load() > 2 || slices.ContainsFunc(*ledger, func(n int) bool { return n < 0 }) {
					t.Fatalf("unsafe release %v %v", err, *ledger)
				}
			}
		})
	}
}
