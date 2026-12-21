package periodic

import (
	"context"
	"errors"
	"time"
)

// ErrOBRecoveryUnconfirmed fences a runner even if all individual receipts succeeded.
var ErrOBRecoveryUnconfirmed = errors.New("OceanBase recovery confirmation unavailable")

// OBConfirmRecovery runs after durable settlement of a pure budget drain.
// limit is empty on a proposed restart, or total/rate/consecutive on exhaustion.
// Batches and effects are aligned, ordered and include committed siblings.
type OBConfirmRecovery = func(ctx context.Context, event int, limit string, batches []Batch, effects []Effect, confirmed int64, next int) error

type obRecovery struct {
	confirm                      OBConfirmRecovery
	undo                         func(context.Context, []Batch) error
	streak, total                int
	totalHit, rateHit, streakHit bool
	recent                       [4]time.Time
}

// SetPartitionRecoveryV1 opts a fresh atomic pipeline into bounded recovery.
// BeforeBatch MUST be speculative. undo balances its holds after verified
// rollback if admission halted before the registration callback.
func (r *obRun) SetPartitionRecoveryV1(confirm OBConfirmRecovery, undo func(context.Context, []Batch) error) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if confirm == nil || undo == nil || r.control.started.Load() || r.recovery != nil || r.releaseBudget == nil || r.hooks.ReleaseAgedBatch == nil ||
		!r.req.IndependentPartitions || r.req.NextNumber != 1 || r.req.Confirmed != 0 || len(r.req.Resume) != 0 || len(r.conns) < 2 || len(r.conns) > 8 {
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

func (b *obRecovery) limit(now time.Time) string {
	b.totalHit = b.total >= 8
	b.rateHit = b.total >= len(b.recent) && now.Sub(b.recent[b.total%len(b.recent)]) < 5*time.Minute
	b.streakHit = b.streak >= 3
	switch {
	case b.totalHit:
		return "total"
	case b.rateHit:
		return "rate"
	case b.streakHit:
		return "consecutive"
	default:
		return ""
	}
}
func (b *obRecovery) consume(now time.Time) {
	b.recent[b.total%len(b.recent)] = now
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

func (p *obPipeline) confirmDrain(ctx context.Context, jobs []obJob, aged []*obJob, limit string) error {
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
		return p.recovery.confirm(op, p.recovery.total+1, limit, bs, effects, p.out.ConfirmedRows, p.out.NextNumber)
	})
}

func (p *obPipeline) resumeBudget(ctx context.Context) error {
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
	timer := time.NewTimer((250 * time.Millisecond) << p.recovery.streak)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-p.readCtx.Done():
	case <-timer.C:
	}
	if err := check(); err != nil {
		return err
	}
	p.recovery.consume(p.currentTime())
	return nil
}

// PartitionRecoveryStatsV1 reports completed restarts and every limit hit,
// in total, rolling-rate and consecutive order. Read only after Wait.
// A canceled backoff and a terminal confirmation never count as restarts.
func (r *obRun) PartitionRecoveryStatsV1() (int, bool, bool, bool) {
	select {
	case <-r.control.done:
		if b := r.recovery; b != nil {
			return b.total, b.totalHit, b.rateHit, b.streakHit
		}
	default:
	}
	return 0, false, false, false
}
