package periodic

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestOBIndependentAgedRefresh(t *testing.T) {
	for _, mode := range []string{"refresh", "repeat", "rollback_failed", "lost_ack"} {
		t.Run(mode, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.emptyPartition, f.txLimitMicros = "p0", 240000
			rows := int64(1)
			f.req.Remaining.Rows = &rows
			var reads, rollbacks atomic.Int32
			f.probe = func(_ int64, q string, _ bool) error {
				if strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && strings.Contains(q, "PARTITION (`p1`)") {
					reads.Add(1)
				}
				return nil
			}
			var issued []Batch
			var released int
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				issued = append(issued, bs...)
				if bs[0].Number == 1 || mode == "repeat" {
					time.Sleep(170 * time.Millisecond) // exceed 2/3 of the 240 ms session limit
				}
				return permit(ctx, bs)
			}
			f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, age time.Duration) error {
				released++
				if age < 160*time.Millisecond || b.Number != released || rollbacks.Load() != int32(released) || f.writes.Load() != 0 {
					t.Error("no-write receipt without a verified rollback")
				}
				if mode == "lost_ack" {
					return errors.New("missing no-write acknowledgement")
				}
				return nil
			}
			ctx := context.Background()
			r, err := f.engine.NewRun(ctx, f.conns, f.req, f.hooks)
			if err != nil {
				t.Fatal(err)
			}
			configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
				rb := s.rollback
				s.rollback = func() error {
					if mode == "rollback_failed" {
						return errors.New("rollback not confirmed")
					}
					err := rb()
					rollbacks.Add(1)
					return err
				}
			})
			out, err := r.Run(ctx)
			if mode == "rollback_failed" {
				if !errors.Is(err, ErrRollback) || !out.Frozen || len(out.Pending) != 1 || released != 0 || len(issued) != 1 || f.writes.Load() != 0 {
					t.Fatalf("unverified rollback err=%v frozen=%v released=%d", err, out.Frozen, released)
				}
				return
			}
			if mode == "lost_ack" {
				if !errors.Is(err, ErrReceipt) || !out.Frozen || len(out.Pending) != 1 || out.Dispositions[1].Ack != Unconfirmed ||
					released != 1 || len(issued) != 1 || reads.Load() != 1 || len(out.Cursors) != 0 || f.writes.Load() != 0 {
					t.Fatalf("unsafe refresh err=%v frozen=%v released=%d", err, out.Frozen, released)
				}
				return
			}
			if out.Frozen || len(out.Pending) != 0 || len(issued) != 2 || reads.Load() != 2 || !slices.Equal(f.calls, []int{1, 2}) ||
				issued[1].CommittedRows != 0 || issued[0].CandidateDigest == issued[1].CandidateDigest ||
				!slices.EqualFunc(issued[0].Next.Key, issued[1].Next.Key, bytes.Equal) {
				t.Fatalf("missing fresh page and permit err=%v reads=%d calls=%v", err, reads.Load(), f.calls)
			}
			if mode == "repeat" {
				if !errors.Is(err, ErrOBTransactionBudget) || released != 2 || out.Ack != Durable || out.Effect != NoWrite ||
					len(out.Cursors) != 0 || f.writes.Load() != 0 {
					t.Fatalf("repeat guard err=%v released=%d writes=%d", err, released, f.writes.Load())
				}
			} else if err != nil || released != 1 || f.writes.Load() != 1 || out.ConfirmedRows != 1 || out.Cursors["p1"].Number != 2 {
				t.Fatalf("refresh err=%v released=%d writes=%d", err, released, f.writes.Load())
			}
		})
	}
}

// Keep batch 1 inside COMMIT until batch 2 has aged during registration.
// The latter's successful rollback cannot close an earlier receipt gap.
func TestOBIndependentAgedAfterCommit(t *testing.T) {
	for _, mode := range []string{"confirmed", "lost_receipt"} {
		t.Run(mode, func(t *testing.T) {
			f := independentFixture(t, 2)
			f.txLimitMicros = 240000
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			committing, aged := make(chan struct{}), make(chan struct{})
			f.probe = func(id int64, q string, _ bool) error {
				if id == 2 && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
					awaitOBPeer(t, committing, "first commit")
				}
				return nil
			}
			f.commitError = func(_ int64) error {
				if f.commits.Load() == 1 {
					close(committing)
					awaitOBPeer(t, aged, "second registration")
				}
				return nil
			}
			permit := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				if bs[0].Number == 2 {
					time.Sleep(170 * time.Millisecond)
					close(aged)
				}
				return permit(ctx, bs)
			}
			var ledger []int
			f.hooks.AfterCommit = func(_ context.Context, r Receipt) error {
				ledger = append(ledger, r.Number)
				if mode == "lost_receipt" {
					return errors.New("missing commit receipt")
				}
				return nil
			}
			f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
				if len(rs) != 1 {
					t.Fatal("unexpected receipt group")
				}
				return f.hooks.AfterCommit(ctx, rs[0])
			}
			f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, _ time.Duration) error {
				ledger = append(ledger, -b.Number)
				return nil
			}
			out, err := f.obRun()
			if mode == "lost_receipt" {
				if !errors.Is(err, ErrReceipt) || !out.Frozen || len(out.Pending) != 2 || out.Dispositions[1].Effect != Committed ||
					out.Dispositions[2].Effect != NoWrite || len(out.Cursors) != 0 || f.writes.Load() != 1 || !slices.Equal(ledger, []int{1}) {
					t.Fatalf("crossed earlier gap err=%v pending=%d ledger=%v", err, len(out.Pending), ledger)
				}
			} else if err != nil || out.Frozen || out.ConfirmedRows != 2 || f.writes.Load() != 2 || !slices.Equal(ledger, []int{1, -2, 3}) {
				t.Fatalf("prior commit not settled in order err=%v ledger=%v", err, ledger)
			}
		})
	}
}
