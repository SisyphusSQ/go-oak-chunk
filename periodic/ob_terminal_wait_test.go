package periodic

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
	mysql "github.com/go-sql-driver/mysql"
)

// The third wait can precede committed siblings. Stopping must not make a
// durable rollback a permanent gap, or silently authorize another page.
func TestOBTerminalLockWaitOrder(t *testing.T) {
	for _, tc := range []struct {
		name     string
		victim   int64
		code     uint16
		pressure bool
		streak   int
		attempts int
		ledger   []int
		first    int
	}{
		{"first", 1, 1205, false, 2, 2, []int{-1, 2}, 1},
		{"last", 2, 1205, false, 2, 2, []int{1, -2}, 2},
		{"runner_limit", 0, 4012, true, 3, 0, []int{-1, -2}, 1},
		{"concurrent", 0, 1205, false, 0, 0, []int{-1, -2}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, ledger := obLockWriters(t, tc.victim, &mysql.MySQLError{Number: tc.code, Message: "private"})
			f.hooks.RecoverDeleteTimeout = tc.code == 4012
			f.hooks.ReleaseLockWait = func(context.Context, Batch, OBDeleteDiagnostic) error { t.Error("retry at terminal wait"); return nil }
			f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, d OBDeleteDiagnostic) error {
				if d.Kind != "server" || d.ErrorNumber != tc.code || f.commits.Load()+f.deleteRollbacks.Load() != 2 {
					t.Error("not fully joined")
				}
				*ledger = append(*ledger, -b.Number)
				return nil
			}
			runner, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			r := runner.(*obRun)
			r.pressure = tc.pressure
			r.lockWait.streak = tc.streak
			if tc.attempts > 0 {
				r.lockWait.partitions = map[string]*obLockWaitPartition{f.req.Plan.Partitions[tc.first-1]: {attempts: tc.attempts, size: 1}}
			}
			out, err := runner.Run(context.Background())
			n := int64(1)
			if tc.victim == 0 {
				n = 0
			}
			if err != ErrWrite || out.Reason != oak.ControlledFailed || out.Phase != "execute" || out.Last == nil || out.Last.Number != tc.first || out.LastReceipt != nil ||
				out.Effect != RolledBack || out.Ack != Durable || out.Frozen || len(out.Pending)+len(out.Deferred)+len(out.Dispositions) != 0 ||
				out.ConfirmedRows != n || out.CommittedRows != n || int64(out.Batches) != n || out.NextNumber != 3 || f.writes.Load() != 2 ||
				out.Cursors[out.Last.Next.Partition].Number != 0 || int64(len(out.Cursors)) != n || !slices.Equal(*ledger, tc.ledger) || r.lockWait.streak != tc.streak {
				t.Fatalf("terminal result err=%v phase=%s effect=%v ack=%v frozen=%v pending=%d next=%d calls=%v", err, out.Phase, out.Effect, out.Ack, out.Frozen, len(out.Pending), out.NextNumber, *ledger)
			}
		})
	}
}

func TestOBTerminalLockWaitRequiresProof(t *testing.T) {
	for _, fault := range []string{"opt_out", "recovery_disabled", "route", "rollback", "unknown_commit", "wrapped", "different_code", "prefix", "tail", "release", "panic", "second_release", "recoverable"} {
		t.Run(fault, func(t *testing.T) {
			victim := int64(1)
			if fault == "prefix" || fault == "unknown_commit" {
				victim = 2
			}
			if fault == "second_release" {
				victim = 0
			}
			var cause error = &mysql.MySQLError{Number: 1205, Message: "private"}
			if fault == "wrapped" {
				cause = errors.Join(cause, context.Canceled)
			}
			if fault == "different_code" {
				cause = &mysql.MySQLError{Number: 1213, Message: "private"}
			}
			f, _ := obLockWriters(t, victim, cause)
			var called int
			f.hooks.ReleaseTerminalLockWait = func(_ context.Context, b Batch, _ OBDeleteDiagnostic) error {
				called++
				if fault == "panic" {
					panic("private")
				}
				if fault == "release" || fault == "second_release" && b.Number == 2 {
					return errors.New("private")
				}
				return nil
			}
			switch fault {
			case "opt_out":
				f.hooks.ReleaseTerminalLockWait = nil
			case "recovery_disabled":
				f.hooks.ReleaseLockWait = nil
			case "route":
				f.driftWriter = victim
			case "rollback":
				f.fault = "rollback"
			case "unknown_commit":
				f.fault = "commit"
			case "prefix", "tail":
				f.hooks.AfterCommit = func(context.Context, Receipt) error { return errors.New("private") }
			}
			runner, err := f.engine.NewRun(context.Background(), f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			if fault != "recoverable" {
				runner.(*obRun).lockWait.streak = 3
				if fault != "second_release" && fault != "prefix" && fault != "unknown_commit" {
					runner.(*obRun).lockWait.partitions = map[string]*obLockWaitPartition{f.req.Plan.Partitions[victim-1]: {attempts: 2, size: 1}}
				} else if fault == "prefix" || fault == "unknown_commit" {
					runner.(*obRun).lockWait.partitions = map[string]*obLockWaitPartition{f.req.Plan.Partitions[victim-1]: {attempts: 2, size: 1}}
				}
			}
			out, err := runner.Run(context.Background())
			if fault == "recoverable" {
				if err != nil || called != 0 || out.ConfirmedRows != 3 {
					t.Fatal("terminal hook consumed a retry")
				}
				return
			}
			if err == nil || strings.Contains(err.Error(), "private") || f.writes.Load() != 2 || len(out.Pending) == 0 || out.Ack == Durable && out.Effect == RolledBack {
				t.Fatalf("unsafe settlement err=%v calls=%d", err, called)
			}
			switch fault {
			case "prefix", "tail", "release", "panic", "second_release":
				want := 1
				if fault == "prefix" {
					want = 0
				}
				if fault == "second_release" {
					want = 2
				}
				if !errors.Is(err, ErrReceipt) || !out.Frozen || called != want {
					t.Fatalf("gap err=%v frozen=%v calls=%d", err, out.Frozen, called)
				}
			default:
				if called != 0 {
					t.Fatal("unexpected terminal receipt")
				}
			}
		})
	}
}
