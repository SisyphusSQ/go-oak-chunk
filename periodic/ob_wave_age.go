package periodic

import (
	"context"
	"errors"
	"time"
)

// ErrOBTransactionBudget marks a second budget exhaustion, this
// time before dispatch. The current wave did not issue a DELETE.
var ErrOBTransactionBudget = errors.New("OceanBase transaction budget exhausted before delete")

// Preserve the tightest observed limit across cached backend checks. Reserve
// the final third for DELETE, the route proof and COMMIT. A shorter client
// deadline is an independent upper bound.
func (r *obRun) agedWave(active []*obJob, deadline time.Time) (time.Duration, bool) {
	now := time.Now()
	var age time.Duration
	for _, j := range active {
		r.rememberLimit(j.txLimit)
		// Include the BEGIN round trip in the conservative dispatch guard.
		age = max(age, now.Sub(j.beginRequested))
	}
	limit := r.transactionLimit()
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
	r.refreshBudget()
	return nil
}

func (r *obRun) refreshBudget() {
	r.refreshedWave = true
	// The main loop will re-read candidates from the old cursors, assign
	// new numbers, and require fresh route verification and authorization.
	r.catalogCheckedAt = time.Time{}
	clear(r.verifiedBackends)
	clear(r.explainCheckedAt)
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

// ErrOBCommitBudget is raised before Commit, never from a driver reply.
var ErrOBCommitBudget = errors.New("OceanBase transaction budget exhausted before commit")

// Remember the tightest observed session across cached backend checks.
// Independent readers can verify sessions while earlier writers are active.
func (r *obRun) rememberLimit(limit time.Duration) {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	if limit > 0 && (r.txLimit == 0 || limit < r.txLimit) {
		r.txLimit = limit
	}
}

func (r *obRun) transactionLimit() time.Duration {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	return min(r.txLimit, r.req.Remaining.Statement)
}

// Include the BEGIN round trip. The operation deadline also accounts for
// pre-BEGIN work and a shorter run window. Leave up to 100ms of headroom
// for dispatch; no local check can guarantee a subsequent commit reply.
func (j *obJob) canCommit(ctx context.Context, now time.Time) bool {
	if j.txLimit <= 0 || j.beginRequested.IsZero() || j.txStarted.Before(j.beginRequested) {
		return false
	}
	remaining := j.txLimit - now.Sub(j.beginRequested)
	if end, ok := ctx.Deadline(); ok {
		remaining = min(remaining, end.Sub(now))
	}
	return remaining > min(100*time.Millisecond, j.txLimit/10)
}

// SetCommitBudgetRelease opts an atomic partition runner into one shared
// refresh across both budget fences. Install before Run. The callback must
// durably retire this exact rollback without advancing a cursor. The final
// argument marks a terminal release, which never authorizes another retry.
func (r *obRun) SetCommitBudgetRelease(fn func(context.Context, Batch, bool) error) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if fn == nil || r.control.started.Load() || r.releaseBudget != nil || r.req.Plan.Spec.Strategy != OBPartition || r.hooks.BeforeStatementWave == nil || r.hooks.AfterCommitWave == nil {
		return false
	}
	r.releaseBudget = fn
	return true
}

// Never release across a failed peer or an unverified route. Settlement
// still serializes these receipts with commits in issue order.
func (r *obRun) budgetCandidate(jobs []obJob) *obJob {
	if r.releaseBudget == nil {
		return nil
	}
	var first *obJob
	for i := range jobs {
		j := &jobs[i]
		if j.effect == "" && j.err == nil && len(j.page) == 0 {
			continue
		}
		if !j.guardEntered || j.peerStopped || j.structureStage != "" || j.part == "" || j.batch.Number <= 0 || j.batch.Next.Partition != j.part || j.batch.Limit <= 0 {
			return nil
		}
		if j.effect == Committed && j.err == nil {
			continue
		}
		if j.effect != RolledBack || j.phase != "execute" || j.err != ErrOBCommitBudget {
			return nil
		}
		if first == nil {
			first = j
		}
	}
	return first
}

func (r *obRun) ackBudgetRollback(ctx context.Context, j *obJob) (err error) {
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	defer func() {
		if recover() != nil {
			err = ErrReceipt
		}
	}()
	if err = r.releaseBudget(op, copyBatch(j.batch), r.refreshedWave); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	if err = op.Err(); err != nil {
		return errors.Join(ErrReceipt, err)
	}
	return nil
}

func (r *obRun) observeWrites(jobs []obJob) {
	for i := range jobs {
		r.observeWrite(&jobs[i])
	}
}

func (r *obRun) observeWrite(j *obJob) {
	if j.deleteDiag.Kind != "" || j.deleteDiag.Elapsed > 0 || j.effect == Committed || j.effect == RolledBack {
		r.observePhase("delete", j.deleteDiag.Elapsed)
	}
	if j.routeElapsed > 0 {
		r.observePhase("post_delete_route", j.routeElapsed)
	}
	if j.commitElapsed > 0 {
		r.observePhase("commit", j.commitElapsed)
	}
}

// IsCommitBudgetError matches only a standalone pre-commit fence, never
// a joined rollback, route, or acknowledgement failure.
func (OBEngine) IsCommitBudgetError(err error) bool { return err == ErrOBCommitBudget }
