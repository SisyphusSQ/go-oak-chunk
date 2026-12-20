package periodic

import (
	"context"
	"errors"
	"time"
)

// ErrOBTransactionBudget means two registered waves in this run spent the
// write budget before dispatch. Neither wave issued a DELETE.
var ErrOBTransactionBudget = errors.New("OceanBase transaction budget exhausted before delete")

// Preserve the tightest observed limit across cached backend checks. Reserve
// the final third for DELETE, the route proof and COMMIT. A shorter client
// deadline is an independent upper bound.
func (r *obRun) agedWave(active []*obJob, deadline time.Time) (time.Duration, bool) {
	now := time.Now()
	var age time.Duration
	for _, j := range active {
		if j.txLimit > 0 && (r.txLimit == 0 || j.txLimit < r.txLimit) {
			r.txLimit = j.txLimit
		}
		// Include the BEGIN round trip in the conservative dispatch guard.
		age = max(age, now.Sub(j.beginRequested))
	}
	limit := min(r.txLimit, r.req.Remaining.Statement)
	return age, age >= limit*2/3 || !deadline.IsZero() && deadline.Sub(now) <= limit/3
}

func (r *obRun) releaseAgedWave(ctx context.Context, jobs []obJob, active []*obJob, cancels []context.CancelFunc, age time.Duration, out *OBResult) error {
	// No writer has entered obWrite. A failed rollback still precludes a
	// fresh permit, even for a sibling that rolled back successfully.
	var failed bool
	for i, j := range active {
		if err := j.rollback(); err != nil {
			failed = true
			j.err = err
		}
		cancels[i]()
	}
	if failed {
		for _, j := range active {
			if j.err == nil {
				j.err = ErrBeforeStatement
				j.peerStopped = true
			}
		}
		return r.obSettle(ctx, jobs, out)
	}
	return r.ackAgedWave(ctx, active, age, out)
}

func (r *obRun) ackAgedWave(ctx context.Context, active []*obJob, age time.Duration, out *OBResult) error {
	out.Phase, out.Effect, out.Ack = "guard", NoWrite, Durable
	out.Last, out.LastReceipt = nil, nil
	for i, j := range active {
		if err := r.ackAgedBatch(ctx, j.batch, age); err != nil {
			out.Ack, out.Last = Unconfirmed, &j.batch
			out.freezeAged(active[i:])
			return err
		}
	}
	if err := r.control.checkTime(ctx); err != nil {
		return err
	}
	if r.refreshedWave {
		out.Last = &active[0].batch
		return ErrOBTransactionBudget
	}
	r.refreshedWave = true
	// The main loop will re-read candidates from the old cursors, assign
	// new numbers, and require fresh route verification and authorization.
	r.catalogCheckedAt = time.Time{}
	clear(r.verifiedBackends)
	clear(r.explainCheckedAt)
	return nil
}

// A lost receipt also fences any later registered no-write transactions.
func (out *OBResult) freezeAged(active []*obJob) {
	out.Frozen = true
	if out.Dispositions == nil {
		out.Dispositions = make(map[int]OBDisposition, len(active))
	}
	for _, pending := range active {
		out.Pending = append(out.Pending, copyBatch(pending.batch))
		out.Dispositions[pending.batch.Number] = OBDisposition{Effect: NoWrite, Ack: Unconfirmed, Phase: "guard"}
	}
}

func (r *obRun) ackAgedBatch(ctx context.Context, b Batch, age time.Duration) (err error) {
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	defer func() {
		if recover() != nil {
			err = ErrReceipt
		}
	}()
	if err = r.hooks.ReleaseAgedBatch(op, copyBatch(b), age); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	if err = op.Err(); err != nil {
		return errors.Join(ErrReceipt, err)
	}
	return nil
}
