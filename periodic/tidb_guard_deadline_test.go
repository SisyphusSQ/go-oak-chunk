package periodic

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func newGuardDeadlineFixture(t *testing.T) *tidbFixture {
	t.Helper()
	f := newTiDBFixture(t)
	f.single = true
	f.highID = "9"
	f.pages = [][][]driver.Value{{{int64(1)}}, {{int64(1)}}, {{int64(2)}}}
	f.locked = f.pages
	f.conn = newScriptConn(t, &mysqlScript{
		query: func(q string, a []driver.NamedValue) (driver.Rows, error) {
			if strings.HasSuffix(q, "FOR UPDATE") {
				return mysqlRows("id", f.locked[f.reads-1]...), nil
			}
			return f.query(q, a)
		},
		exec: func(q string, a []driver.NamedValue) (driver.Result, error) {
			f.writes++
			return driver.RowsAffected(int64(len(f.locked[f.reads-1]))), nil
		},
		begin: func() error { f.trx = true; return nil },
		commit: func() error {
			f.commits++
			f.trx = false
			if f.fault == "commit" {
				return errors.New("lost commit response")
			}
			return nil
		},
		rollback: func() error {
			f.rollbacks++
			f.trx = false
			if f.fault == "rollback" {
				return errors.New("lost rollback response")
			}
			return nil
		},
	})
	if err := f.setup(); err != nil {
		t.Fatal(err)
	}
	f.req.Remaining.Statement = 80 * time.Millisecond
	f.req.Remaining.BatchSize = 4
	one := int64(1)
	f.req.Remaining.Rows = &one
	return f
}

func TestTiDBGuardDeadlineStopsWithoutOptIn(t *testing.T) {
	f := newGuardDeadlineFixture(t)
	f.hooks.BeforeCommit = func(ctx context.Context, b Batch) error { <-ctx.Done(); return ctx.Err() }
	f.hooks.ReleaseLockWait = func(context.Context, Batch, BatchDiagnostic) error {
		t.Fatal("regular lock release called")
		return nil
	}
	out, err := f.runner().Run(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) || out.Phase != "guard" || out.Effect != RolledBack || out.Ack != NotDue || f.writes != 1 || f.rollbacks != 1 || f.receipts != 0 || f.commits != 0 || out.DurableCursor != nil || out.ConfirmedRows != 0 {
		t.Fatal("missing original stop", err)
	}
}

func TestTiDBGuardDeadlineRecovery(t *testing.T) {
	for _, scenario := range []string{"recover", "late_nil", "no_release", "release_panic", "commit_ack", "rollback_ack", "short_run", "cancel", "stop_before_release", "stop_in_release", "double", "changed_owner", "denied", "wrapped", "early", "before_statement", "receipt", "shared_limit", "consecutive_limit", "commit_not_started"} {
		t.Run(scenario, func(t *testing.T) {
			f := newGuardDeadlineFixture(t)
			f.pages = [][][]driver.Value{{{int64(2)}, {int64(3)}}, {{int64(1)}, {int64(2)}}, {{int64(3)}, {int64(4)}}}
			f.locked = f.pages
			limit := int64(4)
			f.req.Remaining.Rows = &limit
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			signal, stop := context.WithCancel(parent)
			defer stop()
			if scenario == "short_run" {
				budget := time.Second
				f.req.Remaining.Duration = &budget
			}
			var releases, checks, prepared int
			var first Batch
			if scenario == "commit_ack" {
				f.fault = "commit"
			}
			if scenario == "rollback_ack" {
				f.fault = "rollback"
			}
			if scenario == "receipt" {
				f.fault = "receipt"
			}
			if scenario == "commit_not_started" {
				f.locked = [][][]driver.Value{{}}
			}
			f.hooks.BeforeBatch = func(ctx context.Context, b Batch) error {
				prepared++
				if b.Number != prepared || prepared > 1 && (releases != 1 || b.Limit != 2) {
					t.Fatal("wrong admission", b.Number, b.Limit, releases)
				}
				if prepared == 1 {
					first = copyBatch(b)
				}
				if prepared == 2 {
					if b.CandidateDigest == first.CandidateDigest || b.CommittedRows != 0 || b.Next.Number != 2 || string(b.Next.Key[0]) != "2" {
						t.Fatal("no fresh selection")
					}
					if scenario == "changed_owner" {
						return ErrIdentity
					}
				}
				return ctx.Err()
			}
			original := f.hooks.BeforeStatement
			f.hooks.BeforeStatement = func(ctx context.Context, b Batch) (StatementPermit, error) {
				if scenario == "before_statement" {
					<-ctx.Done()
					return StatementPermit{}, ctx.Err()
				}
				return original(ctx, b)
			}
			f.hooks.BeforeCommit = func(ctx context.Context, b Batch) error {
				checks++
				if scenario == "commit_ack" || checks > 1 && scenario != "double" {
					return nil
				}
				if scenario == "early" {
					return context.DeadlineExceeded
				}
				<-ctx.Done()
				switch scenario {
				case "late_nil":
					return nil
				case "denied":
					return ErrBeforeStatement
				case "wrapped":
					return errors.Join(ctx.Err(), ErrIdentity)
				case "cancel":
					cancel()
				case "stop_before_release":
					stop()
				}
				return ctx.Err()
			}
			f.hooks.ReleaseLockWait = func(context.Context, Batch, BatchDiagnostic) error { t.Fatal("server callback used"); return nil }
			f.hooks.ReleaseTerminalLockWait = f.hooks.ReleaseLockWait
			f.hooks.ReleaseGuardTimeout = func(ctx context.Context, b Batch, d BatchDiagnostic) error {
				releases++
				if releases != 1 || ctx.Err() != nil || f.trx || f.rollbacks != 1 || f.writes != 1 || f.commits != 0 || f.receipts != 0 ||
					b.ControlledBatch != first.ControlledBatch || b.Binding != f.req.Binding || b.Writer.ConnectionID != f.req.Writer.ConnectionID || b.CandidateDigest != first.CandidateDigest ||
					!d.Registered || d.Phase != "guard" || d.Kind != "deadline" || d.ErrorNumber != 0 {
					t.Fatal("unproven release", d)
				}
				switch scenario {
				case "no_release":
					return errors.New("lost acknowledgement")
				case "release_panic":
					panic("release")
				case "stop_in_release":
					stop()
				}
				return nil
			}
			r := f.runner().(*tidbRun)
			r.lockWait.backoffBase = time.Millisecond
			switch scenario {
			case "shared_limit":
				r.lockWait.total = serialLockWaitMaxTotal
			case "consecutive_limit":
				r.lockWait.streak = serialLockWaitMaxConsecutive
			}
			out, err := r.Run(readDrainParent{Context: parent, read: signal})
			switch scenario {
			case "recover", "late_nil":
				if err != nil || releases != 1 || out.Batches != 2 || out.ConfirmedRows != 4 || out.NextNumber != 4 || f.rollbacks != 1 || f.commits != 2 ||
					f.receipts != 2 || out.DurableCursor == nil || out.DurableCursor.Number != 3 || r.lockWait.total != 1 || checks != 3 || out.Diagnostic != nil {
					t.Fatal("not recovered", err, out.Batches, out.ConfirmedRows, releases)
				}
			case "no_release", "release_panic":
				if !errors.Is(err, ErrReceipt) || out.Ack != Unconfirmed || f.reads != 1 || releases != 1 || out.DurableCursor != nil {
					t.Fatal("release was not mandatory", err)
				}
			case "stop_in_release":
				if err == nil || releases != 1 || prepared != 1 || f.writes != 1 || out.Ack != Durable || out.NextNumber != 2 {
					t.Fatal("ignored stop", err)
				}
			case "rollback_ack", "commit_ack":
				if !errors.Is(err, ErrCommitUnknown) || out.Effect != Unknown || releases != 0 || f.writes != 1 || prepared != 1 {
					t.Fatal("unknown result retried", err)
				}
			case "receipt":
				if !errors.Is(err, ErrReceipt) || f.commits != 1 || f.receipts != 1 || out.Ack != Unconfirmed || releases != 1 || out.ConfirmedRows != 0 {
					t.Fatal("lost receipt retried", err)
				}
			case "double":
				if err == nil || releases != 1 || prepared != 2 || f.rollbacks != 2 || f.commits != 0 || r.lockWait.total != 1 {
					t.Fatal("multiple retries", err)
				}
			case "changed_owner":
				if !errors.Is(err, ErrIdentity) || f.writes != 1 || prepared != 2 || releases != 1 || out.ConfirmedRows != 0 {
					t.Fatal("lost admission", err)
				}
			default:
				if err == nil || releases != 0 || prepared != 1 || f.commits != 0 || f.receipts != 0 || f.rollbacks != 1 || out.DurableCursor != nil {
					t.Fatal("unexpected recovery", err, releases)
				}
			}
		})
	}
}

func TestTiDBGuardDeadlineNeedsRollbackProof(t *testing.T) {
	f := newGuardDeadlineFixture(t)
	f.hooks.ReleaseGuardTimeout = func(context.Context, Batch, BatchDiagnostic) error { return nil }
	r := f.runner().(*tidbRun)
	ctx := context.Background()
	b := Batch{Binding: f.req.Binding, Writer: f.req.Writer, CandidateDigest: "digest"}
	b.Number, b.Limit = 1, 1
	last := copyBatch(b)
	out := Result{Last: &last, Phase: "guard", Ack: NotDue, Effect: RolledBack, Diagnostic: &BatchDiagnostic{Phase: "guard", Kind: "deadline", Registered: true}}
	proof := rolledBackGuardDeadline{context.DeadlineExceeded}
	if !r.canReleaseTiDBGuard(ctx, ctx, b, out, proof) {
		t.Fatal("fixture")
	}
	for _, cause := range []error{context.DeadlineExceeded, errors.Join(proof, ErrRollback), hookFailure{proof}, errors.Join(ErrIdentity, proof)} {
		if r.canReleaseTiDBGuard(ctx, ctx, b, out, cause) {
			t.Fatal("diagnostic accepted without direct proof")
		}
	}
	for _, tc := range []string{"owner", "run", "number", "digest", "total", "registration", "cursor", "writer", "receipt", "commit"} {
		candidate, result := b, out
		d := *out.Diagnostic
		result.Diagnostic = &d
		switch tc {
		case "owner":
			candidate.Binding.Epoch++
		case "run":
			candidate.Binding.RunID = "other"
		case "number":
			candidate.Number++
		case "digest":
			candidate.CandidateDigest += "2"
		case "total":
			result.CommittedRows++
		case "registration":
			d.Registered = false
		case "cursor":
			result.LastReceipt = &Receipt{}
		case "writer":
			candidate.Writer.ConnectionID++
		case "receipt":
			result.Ack = Unconfirmed
		case "commit":
			result.Phase = "commit"
		}
		if r.canReleaseTiDBGuard(ctx, ctx, candidate, result, proof) {
			t.Fatal("mismatched rollback proof", tc)
		}
	}
}
