package periodic

import (
	"context"
	"errors"
	"time"
)

const obRecoveryMaxConsecutive = 3

// ErrOBRecoveryUnconfirmed fences a runner even if all individual receipts succeeded.
var ErrOBRecoveryUnconfirmed = errors.New("OceanBase recovery confirmation unavailable")

// SupportsResumedPartitionRecoveryV1 advertises that OBPartition runs with
// validated resumed checkpoints accept ReleaseAgedBatch, SetPartitionRecoveryV1,
// pre-BEGIN parking, coalescing/grouping/pacing, and consecutive-only recovery
// without fixed total or rolling-window caps.
func (OBEngine) SupportsResumedPartitionRecoveryV1() bool { return true }

// OBConfirmRecovery runs after durable settlement of an eligible drain.
// limit is empty on a proposed restart, "consecutive" on budget exhaustion
// or "terminal" on a terminal mixed rollback (SetPartitionRollbackProofV1).
// Batches and effects are aligned, ordered and include committed siblings.
type OBConfirmRecovery = func(ctx context.Context, event int, limit string, batches []Batch, effects []Effect, confirmed int64, next int) error

type obRecovery struct {
	confirm       OBConfirmRecovery
	mixed         OBConfirmRecovery
	rollbackMixed OBConfirmRecovery
	undo          func(context.Context, []Batch) error
	streak        int
	total         int
	streakHit     bool
}

// SetPartitionRecoveryV1 opts an atomic independent partition pipeline
// (fresh or validly resumed) into consecutive-bounded recovery.
// BeforeBatch MUST be speculative. undo balances its holds after verified
// rollback if admission halted before the registration callback.
func (r *obRun) SetPartitionRecoveryV1(confirm OBConfirmRecovery, undo func(context.Context, []Batch) error) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if confirm == nil || undo == nil || r.control.started.Load() || r.recovery != nil || r.releaseBudget == nil || r.hooks.ReleaseAgedBatch == nil ||
		!r.req.IndependentPartitions || len(r.conns) < 2 || len(r.conns) > 8 {
		return false
	}
	r.recovery = &obRecovery{confirm: confirm, undo: undo}
	return true
}

// SetPartitionCoalescingV1 enables one nonblocking collection after receipt I/O.
func (r *obRun) SetPartitionCoalescingV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if !r.req.IndependentPartitions || r.control.started.Load() || r.coalesce {
		return false
	}
	r.coalesce = true
	return true
}

func (b *obRecovery) limit() string {
	b.streakHit = b.streak >= obRecoveryMaxConsecutive
	if b.streakHit {
		return "consecutive"
	}
	return ""
}
func (b *obRecovery) consume() {
	b.total++
	b.streak++
}

func (p *obPipeline) attest(ctx context.Context, fn func(context.Context) error) (err error) {
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.req.Remaining.Receipt)
	defer cancel()
	defer func() {
		if recover() != nil || err != nil || op.Err() != nil {
			p.out.Frozen, p.out.Ack = true, Unconfirmed
			err = ErrOBRecoveryUnconfirmed
		}
	}()
	return fn(op)
}

func (p *obPipeline) undoTentative(ctx context.Context) error {
	if len(p.tentative) == 0 {
		return nil
	}
	bs := make([]Batch, len(p.tentative))
	for i, t := range p.tentative {
		bs[i] = copyBatch(t.batch)
	}
	if err := p.attest(ctx, func(op context.Context) error { return p.recovery.undo(op, bs) }); err != nil {
		return err
	}
	for _, t := range p.tentative {
		t.batch = Batch{}
	}
	p.tentative = nil
	return nil
}

func (p *obPipeline) confirmDrain(ctx context.Context, jobs []obJob, aged []*obJob, limit string, confirm OBConfirmRecovery) error {
	return p.attest(ctx, func(op context.Context) error {
		if len(jobs)+len(aged) > len(p.conns) || p.out.Frozen || p.out.Ack != Durable || p.out.CommittedRows != p.out.ConfirmedRows || len(p.out.Pending)+len(p.out.Deferred) > 0 {
			return ErrReceipt
		}
		var bs []Batch
		var effects []Effect
		for _, j := range jobs {
			bs = append(bs, copyBatch(j.batch))
			effects = append(effects, j.effect)
		}
		for _, j := range aged {
			bs = append(bs, copyBatch(j.batch))
			effects = append(effects, NoWrite)
		}
		return confirm(op, p.recovery.total+1, limit, bs, effects, p.out.ConfirmedRows, p.out.NextNumber)
	})
}

func (p *obPipeline) resumeBudget(ctx context.Context, minimum time.Duration) error {
	check := func() error {
		if err := p.control.checkTime(ctx); err != nil {
			return err
		}
		return p.readCtx.Err()
	}
	if err := check(); err != nil {
		return err
	}
	p.refreshBudget()
	shift := min(max(p.recovery.streak, 0), obRecoveryMaxConsecutive-1)
	timer := time.NewTimer(max(minimum, (250*time.Millisecond)<<shift))
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-p.readCtx.Done():
	case <-timer.C:
	}
	if err := check(); err != nil {
		return err
	}
	p.recovery.consume()
	return nil
}

// PartitionRecoveryStatsV1 reports completed restarts and limit flags in
// total, rolling-rate and consecutive order. Read only after Wait.
// Fixed total and rolling-rate limits are removed, so those flags are always
// false. A canceled backoff and a terminal confirmation never count as restarts.
func (r *obRun) PartitionRecoveryStatsV1() (int, bool, bool, bool) {
	select {
	case <-r.control.done:
		if b := r.recovery; b != nil {
			return b.total, false, false, b.streakHit
		}
	default:
	}
	return 0, false, false, false
}
