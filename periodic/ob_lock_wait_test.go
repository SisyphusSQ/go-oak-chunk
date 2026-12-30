package periodic

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

// Both writes enter ExecContext before either returns. A conflict on the first
// writer must not skip the second receipt or move the failed partition's cursor.
func obLockWriters(t *testing.T, victim int64, conflict error) (*obFixture, *[]int) {
	t.Helper()
	f := obWriters(t, 2, true)
	rows := int64(3)
	f.req.Remaining.Rows = &rows
	f.req.CatalogRecheckInterval = time.Minute
	var arrived atomic.Int32
	ready := make(chan struct{})
	f.deleteResult = func(id int64) (driver.Result, error) {
		n := arrived.Add(1)
		if n == 2 {
			close(ready)
		}
		select {
		case <-ready:
		case <-time.After(time.Second):
			t.Error("writers failed to overlap")
		}
		if n <= 2 && (victim == 0 || id == victim) {
			return nil, conflict
		}
		return driver.RowsAffected(1), nil
	}
	var ledger []int
	f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
		permits := make([]StatementPermit, len(bs))
		for i, b := range bs {
			permits[i] = StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}
		}
		return permits, nil
	}
	f.hooks.AfterCommit = func(ctx context.Context, rc Receipt) error {
		if !OBReceiptDeferred(ctx) {
			ledger = append(ledger, rc.Number)
		}
		return nil
	}
	f.hooks.AfterCommitWave = func(ctx context.Context, receipts []Receipt) error {
		for _, rc := range receipts {
			ledger = append(ledger, rc.Number)
		}
		return nil
	}
	f.hooks.ReleaseLockWait = func(ctx context.Context, b Batch, d OBDeleteDiagnostic) error {
		if d.Kind != "server" || d.ErrorNumber != 1205 || b.Next.Partition == "" || b.Number != int(victim) || f.deleteRollbacks.Load() != 1 || f.commits.Load() != 1 {
			t.Error("invalid lock release")
		}
		ledger = append(ledger, -b.Number)
		return nil
	}
	return f, &ledger
}

func TestOBLockWaitRechecksCandidates(t *testing.T) {
	for _, victim := range []int64{1, 2} {
		t.Run(fmt.Sprint(victim), func(t *testing.T) {
			f, ledger := obLockWriters(t, victim, &mysql.MySQLError{Number: 1205, Message: "private"})
			var issued []Batch
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				issued = append(issued, bs...)
				return permit(ctx, bs)
			}
			out, err := f.obRun()
			want := []int{1, 2, 3, 4}
			want[victim-1] *= -1
			if err != nil || out.Frozen || len(out.Pending) != 0 || len(out.Dispositions) != 0 || len(out.Deferred) != 0 || out.Batches != 3 ||
				out.ConfirmedRows != 3 || out.CommittedRows != 3 || out.NextNumber != 5 || !slices.Equal(*ledger, want) ||
				!slices.Equal(f.calls, []int{1, 2, 3, 4}) || len(issued) != 4 || out.Reason != oak.ControlledBudgetReached {
				t.Fatalf("err=%v frozen=%v calls=%v ledger=%v confirmed=%d", err, out.Frozen, f.calls, *ledger, out.ConfirmedRows)
			}
			first, next := issued[victim-1], issued[victim+1]
			if first.Next.Partition != next.Next.Partition || !slices.EqualFunc(first.Next.Key, next.Next.Key, bytes.Equal) || first.CandidateDigest == next.CandidateDigest ||
				next.CommittedRows != 1 || next.Number != first.Number+2 || out.Cursors[first.Next.Partition].Number != next.Number {
				t.Fatal("stale admission, candidate or cursor")
			}
		})
	}
}

func TestOBLockWaitOtherWriterRemovedRows(t *testing.T) {
	f, ledger := obLockWriters(t, 2, &mysql.MySQLError{Number: 1205})
	release := f.hooks.ReleaseLockWait
	f.hooks.ReleaseLockWait = func(ctx context.Context, b Batch, d OBDeleteDiagnostic) error {
		f.emptyPartition = b.Next.Partition
		return release(ctx, b, d)
	}
	out, err := f.obRun()
	if err != nil || out.Reason != oak.ControlledExhausted || f.writes.Load() != 3 || !slices.Equal(*ledger, []int{1, -2, 3}) ||
		out.ConfirmedRows != 2 || len(out.Cursors) != 1 || out.Cursors[f.emptyPartition].Number != 0 {
		t.Fatalf("stale page replayed err=%v writes=%d ledger=%v rows=%d", err, f.writes.Load(), *ledger, out.ConfirmedRows)
	}
}

func TestOBLockWaitLimitsAndCancellation(t *testing.T) {
	for _, cancelAtRelease := range []bool{false, true} {
		f, _ := obLockWriters(t, 2, &mysql.MySQLError{Number: 1205})
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		var released []int
		f.hooks.ReleaseLockWait = func(_ context.Context, b Batch, _ OBDeleteDiagnostic) error {
			released = append(released, b.Number)
			if cancelAtRelease {
				cancel()
			}
			return nil
		}
		original := f.deleteResult
		var attempts atomic.Int32
		f.deleteResult = func(id int64) (driver.Result, error) {
			if id == 2 && attempts.Add(1) > 1 {
				return nil, &mysql.MySQLError{Number: 1205}
			}
			return original(id)
		}
		// The third wave would have only the locked partition. Its writer
		// slot can change. Follow the registered partition, not a slot.
		f.req.Remaining.Rows = nil
		guard := f.hooks.BeforeStatementWave
		var wave int
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			wave++
			f.rendezvous = nil
			if wave == 2 {
				f.rendezvous = make(chan struct{})
			}
			if wave == 3 {
				f.deleteResult = func(int64) (driver.Result, error) { return nil, &mysql.MySQLError{Number: 1205} }
			}
			return guard(ctx, bs)
		}
		runner, _, err := f.engine.NewBoundRun(ctx, f.conns, f.req, f.hooks)
		if err != nil {
			t.Fatal(err)
		}
		out, err := runner.Run(ctx)
		if cancelAtRelease {
			if !errors.Is(err, context.Canceled) || f.writes.Load() != 2 || len(released) != 1 || out.ConfirmedRows != 1 || len(out.Pending) != 0 {
				t.Fatalf("cancel err=%v released=%v writes=%d", err, released, f.writes.Load())
			}
		} else if !errors.Is(err, ErrWrite) || !slices.Equal(released, []int{2, 4}) || out.Frozen || len(out.Pending) != 1 || out.Pending[0].Number != 5 || out.Dispositions[5].Delete.ErrorNumber != 1205 || f.writes.Load() != 5 {
			t.Fatalf("cap err=%v released=%v writes=%d pending=%d", err, released, f.writes.Load(), len(out.Pending))
		}
	}
}

func TestOBLockWaitBudget(t *testing.T) {
	f, _ := obLockWriters(t, 2, &mysql.MySQLError{Number: 1205})
	f.req.Remaining.BatchSize = 600
	runner, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
	if err != nil {
		t.Fatal(err)
	}
	r := runner.(*obRun)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	j := obJob{part: "p1", guardEntered: true, effect: RolledBack, phase: "execute", err: ErrWrite, lockWait: true, deleteDiag: OBDeleteDiagnostic{Kind: "server", ErrorNumber: 1205}}
	j.batch.Number, j.batch.Limit, j.batch.Next.Partition = 2, 600, "p1"
	if candidate, terminal := r.lockWaitCandidate([]obJob{j}, false); candidate == nil || terminal {
		t.Fatal("missing candidate")
	}
	r.catalogCheckedAt = time.Now()
	r.verifiedBackends[1] = time.Now()
	r.explainCheckedAt[obExplainKey{part: "p1"}] = time.Now()
	if !errors.Is(r.afterLockWait(ctx, []obJob{j}), context.Canceled) || !r.catalogCheckDue() || r.backendSafetyFresh(1) || !r.explainDue("p1", false) ||
		r.lockWait.limit("p1", 600) != 300 || r.lockWait.limit("p1", 50) != 50 || r.lockWait.limit("p2", 600) != 600 {
		t.Fatal("backoff, checks or per-partition page ceiling")
	}
	if fresh, status, reason := r.backendSafetyStatus(1); fresh || status != "miss" || reason != "lock_wait" {
		t.Fatal(fresh, status, reason)
	}
	for i := 1; i <= 10; i++ {
		if err = r.afterLockWait(context.Background(), []obJob{{part: "p1", effect: Committed}}); err != nil {
			t.Fatal(err)
		}
		if i < 10 && r.lockWait.limit("p1", 600) != 300 {
			t.Fatal("early growth")
		}
	}
	r.lockWait.total = 10
	if candidate, terminal := r.lockWaitCandidate([]obJob{j}, false); r.lockWait.limit("p1", 600) != 600 || candidate == nil || terminal {
		t.Fatal("growth or unbounded total after progress")
	}
	r.lockWait.streak = 3
	if candidate, terminal := r.lockWaitCandidate([]obJob{j}, false); candidate != nil || terminal {
		t.Fatal("consecutive streak cap")
	}
}

func TestOBLockWaitFailClosed(t *testing.T) {
	for _, fault := range []string{"opt-out", "other", "opaque", "joined", "route", "rollback", "multiple", "lost_commit", "prefix", "release", "panic", "later_receipt", "denied"} {
		t.Run(fault, func(t *testing.T) {
			var conflict error = &mysql.MySQLError{Number: 1205, Message: "private"}
			victim := int64(2)
			switch fault {
			case "other":
				conflict = &mysql.MySQLError{Number: 4012, Message: "private"}
			case "opaque":
				conflict = errors.New("private 1205")
			case "joined":
				conflict = errors.Join(conflict, context.Canceled)
			case "multiple":
				victim = 0
			case "later_receipt":
				victim = 1
			}
			f, ledger := obLockWriters(t, victim, conflict)
			var released int
			release := f.hooks.ReleaseLockWait
			f.hooks.ReleaseLockWait = func(ctx context.Context, b Batch, d OBDeleteDiagnostic) error {
				released++
				if fault == "panic" {
					panic("private")
				}
				if fault == "release" {
					return errors.New("private")
				}
				return release(ctx, b, d)
			}
			switch fault {
			case "opt-out":
				f.hooks.ReleaseLockWait = nil
			case "route":
				f.driftWriter = victim
			case "rollback":
				f.fault = "rollback"
			case "lost_commit":
				f.fault = "commit"
			case "prefix", "later_receipt":
				f.hooks.AfterCommit = func(context.Context, Receipt) error { return errors.New("private") }
			case "denied":
				before := f.hooks.BeforeStatementWave
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					if bs[0].Number > 2 {
						return nil, errors.New("private")
					}
					return before(ctx, bs)
				}
			}
			out, err := f.obRun()
			if err == nil || strings.Contains(err.Error(), "private") || f.writes.Load() != 2 {
				t.Fatalf("unexpected run err=%v writes=%d ledger=%v", err, f.writes.Load(), *ledger)
			}
			switch fault {
			case "release", "panic", "later_receipt":
				if !out.Frozen || !errors.Is(err, ErrReceipt) || released != 1 {
					t.Fatalf("lost receipt err=%v frozen=%t released=%d", err, out.Frozen, released)
				}
			case "denied":
				if released != 1 || out.ConfirmedRows != 1 || out.NextNumber <= 3 {
					t.Fatal("new authorization missed")
				}
			default:
				if released != 0 {
					t.Fatalf("unsafe release ledger=%v", *ledger)
				}
			}
		})
	}
}
