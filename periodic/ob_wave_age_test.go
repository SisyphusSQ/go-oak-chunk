package periodic

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestOBAgedWave(t *testing.T) {
	for _, mode := range []string{"refresh", "repeat", "missing_ack", "panic", "late_ack", "rollback", "denied", "cancel", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			f, ledger := obLockWriters(t, -1, nil)
			f.txLimitMicros = 240000
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var waves int
			var pages []Batch
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(op context.Context, bs []Batch) ([]StatementPermit, error) {
				waves++
				pages = append(pages, bs...)
				if waves == 1 || mode == "repeat" {
					time.Sleep(170 * time.Millisecond)
				}
				if mode == "denied" {
					return nil, errors.New("admission rejected")
				}
				if mode == "rollback" {
					f.fault = "pin_rollback"
				}
				return permit(op, bs)
			}
			if mode != "disabled" {
				if mode == "late_ack" {
					f.req.Remaining.Receipt = 10 * time.Millisecond
				}
				f.hooks.ReleaseAgedBatch = func(op context.Context, b Batch, age time.Duration) error {
					if age < 160*time.Millisecond || f.writes.Load() != 0 || op.Err() != nil {
						t.Fatal("invalid no-write receipt")
					}
					*ledger = append(*ledger, -b.Number)
					if mode == "panic" {
						panic("lost receipt")
					}
					if mode == "late_ack" {
						<-op.Done()
					}
					if mode == "cancel" {
						cancel()
					}
					if mode == "missing_ack" && b.Number == 2 {
						return errors.New("lost acknowledgement")
					}
					return nil
				}
			}
			r, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			out, err := r.Run(ctx)
			if mode != "refresh" && mode != "disabled" && (f.writes.Load() != 0 || f.commits.Load() != 0 || len(out.Cursors) != 0 || out.ConfirmedRows != 0) {
				t.Fatal("expired or unauthorized group advanced")
			}
			switch mode {
			case "refresh":
				if err != nil || out.Frozen || out.Reason != oak.ControlledBudgetReached || !slices.Equal(*ledger, []int{-1, -2, 3, 4}) || waves != 2 ||
					out.ConfirmedRows != 2 || out.Batches != 2 || len(out.Pending) != 0 || out.NextNumber != 5 || f.writes.Load() != 2 ||
					pages[2].Next.Partition != pages[0].Next.Partition || pages[2].CandidateDigest == pages[0].CandidateDigest ||
					pages[2].CommittedRows != 0 || out.Cursors[pages[2].Next.Partition].Number != 3 {
					t.Fatalf("err=%v waves=%d receipts=%v", err, waves, *ledger)
				}
			case "repeat":
				if !errors.Is(err, ErrOBTransactionBudget) || out.Frozen || waves != 2 || out.NextNumber != 5 || !slices.Equal(*ledger, []int{-1, -2, -3, -4}) || out.Phase != "guard" || out.Ack != Durable {
					t.Fatalf("expired again: err=%v receipts=%v", err, *ledger)
				}
			case "panic", "late_ack":
				if !errors.Is(err, ErrReceipt) || !out.Frozen || waves != 1 || len(out.Pending) != 2 || len(*ledger) != 1 || out.Last.Number != 1 {
					t.Fatalf("failed receipt: err=%v pending=%d", err, len(out.Pending))
				}
				for _, b := range out.Pending {
					if d := out.Dispositions[b.Number]; d.Phase != "guard" || d.Effect != NoWrite || d.Ack != Unconfirmed || d.BeforeGuard {
						t.Fatalf("batch %d: %+v", b.Number, d)
					}
				}
			case "missing_ack":
				if !errors.Is(err, ErrReceipt) || !out.Frozen || waves != 1 || len(out.Pending) != 1 || out.Pending[0].Number != 2 || out.Dispositions[2].Ack != Unconfirmed {
					t.Fatalf("lost ack: err=%v pending=%d", err, len(out.Pending))
				}
			case "rollback":
				if !errors.Is(err, ErrRollback) || !out.Frozen || len(*ledger) != 0 || waves != 1 || len(out.Pending) != 2 {
					t.Fatalf("rollback: err=%v ledger=%v", err, *ledger)
				}
			case "denied":
				if err == nil || len(*ledger) != 0 || waves != 1 || len(out.Pending) != 2 {
					t.Fatalf("denial: err=%v ledger=%v", err, *ledger)
				}
			case "cancel":
				if !errors.Is(err, context.Canceled) || waves != 1 || !slices.Equal(*ledger, []int{-1, -2}) {
					t.Fatalf("canceled: err=%v ledger=%v", err, *ledger)
				}
			case "disabled":
				if err != nil || waves != 1 || out.ConfirmedRows != 2 || !slices.Equal(*ledger, []int{1, 2}) {
					t.Fatalf("opt-in changed old behavior: err=%v ledger=%v", err, *ledger)
				}
			}
		})
	}
}

func TestOBAgedWaveRequiresAtomicPartitionRun(t *testing.T) {
	f, _ := obLockWriters(t, -1, nil)
	for _, tc := range []struct {
		mode string
		want error
	}{
		{"number", ErrCursor},
		{"watermark", ErrCursor},
		{"resume", ErrCursor},
		{"plan", ErrBeforeStatement},
		{"register", ErrBeforeStatement},
		{"receipt", ErrBeforeStatement},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			q, h := f.req, f.hooks
			h.ReleaseAgedBatch = func(context.Context, Batch, time.Duration) error { return nil }
			switch tc.mode {
			case "number":
				q.NextNumber++
			case "watermark":
				q.Confirmed++
			case "resume":
				q.Resume = map[string]Cursor{"p1": {}}
			case "plan":
				q.Plan.Spec.Strategy = OBPrimary
			case "register":
				h.BeforeStatementWave = nil
			case "receipt":
				h.AfterCommitWave = nil
			}
			if _, err := f.engine.NewRun(context.Background(), f.conns, q, h); !errors.Is(err, tc.want) {
				t.Fatalf("unexpected admission: got %v want %v", err, tc.want)
			}
		})
	}
}

func TestOBAgedWaveUsesTightestObservedBudget(t *testing.T) {
	var r obRun
	r.req.Remaining.Statement = 5 * time.Second
	now := time.Now()
	active := []*obJob{{beginRequested: now, txLimit: 3 * time.Second}, {beginRequested: now, txLimit: time.Second}}
	if _, old := r.agedWave(active, now.Add(time.Second)); old {
		t.Fatal("fresh wave rejected")
	}
	active[1].txLimit = 0
	active[0].beginRequested = now.Add(-time.Second)
	if _, old := r.agedWave(active, time.Time{}); !old {
		t.Fatal("cached check lost tighter budget")
	}
	active[0].beginRequested = now
	if _, old := r.agedWave(active, now.Add(time.Millisecond)); !old {
		t.Fatal("client deadline ignored")
	}
}
