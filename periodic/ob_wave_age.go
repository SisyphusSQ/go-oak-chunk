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
// a recent write path for DELETE, the route proof and COMMIT. A shorter client
// deadline is an independent upper bound.
func (r *obRun) agedWave(active []*obJob, deadline time.Time) (time.Duration, bool) {
	now := time.Now()
	var age time.Duration
	for _, j := range active {
		// prepare already recorded the verified session ceiling. Avoid
		// feeding its statement-capped projection back as a server limit.
		if j.txLimit < r.req.Remaining.Statement {
			r.rememberLimit(j.txLimit)
		}
		// Include the BEGIN round trip in the conservative dispatch guard.
		age = max(age, now.Sub(j.beginRequested))
	}
	limit := r.transactionLimit()
	reserve := r.writeReserve(limit)
	remaining := limit - age
	if !deadline.IsZero() {
		remaining = min(remaining, deadline.Sub(now))
	}
	return age, remaining <= reserve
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
	round := obBudgetRound{alreadyRefreshed: r.refreshedWave}
	if err := r.ackAgedWave(ctx, active, age, out, &round, nil); err != nil {
		return err
	}
	return r.finishBudget(ctx, round)
}

// Issued writers and later expired permits in a single drain share the
// same snapshot. Invalidate cached proof only after all receipts are durable.
type obBudgetRound struct {
	alreadyRefreshed, refresh    bool
	forbidLockRetry              bool
	rollbackMixed, terminalMixed bool
}

func (r *obRun) finishBudget(ctx context.Context, round obBudgetRound) error {
	if !round.refresh {
		return nil
	}
	if err := r.control.checkTime(ctx); err != nil {
		return err
	}
	r.refreshBudget()
	return nil
}

func (r *obRun) ackAgedWave(ctx context.Context, active []*obJob, age time.Duration, out *OBResult, round *obBudgetRound, terminal error) error {
	if terminal == nil {
		out.Phase, out.Effect, out.Ack = "guard", NoWrite, Durable
		out.Last, out.LastReceipt = nil, nil
	}
	for i, j := range active {
		if err := r.ackAgedBatch(ctx, j.batch, age); err != nil {
			out.Ack = Unconfirmed
			out.freezeAged(active[i:])
			if terminal != nil {
				return errors.Join(terminal, err)
			}
			out.Last = &j.batch
			return err
		}
	}
	if terminal != nil {
		return terminal
	}
	if round.alreadyRefreshed {
		if err := r.control.checkTime(ctx); err != nil {
			return err
		}
		out.Last = &active[0].batch
		return ErrOBTransactionBudget
	}
	round.refresh = true
	return nil
}

func (r *obRun) refreshBudget() {
	r.refreshedWave = true
	// The main loop will re-read candidates from the old cursors, assign
	// new numbers, and require fresh route verification and authorization.
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	r.catalogCheckedAt = time.Time{}
	clear(r.verifiedBackends)
	r.lastCacheClear = "budget"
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

func (j *obJob) registeredBudgetJob() bool {
	return j.guardEntered && !j.peerStopped && j.structureStage == "" && j.part != "" && j.batch.Number > 0 && j.batch.Next.Partition == j.part && j.batch.Limit > 0
}

func (r *obRun) canReleaseBudgetJob(j *obJob) bool {
	return r.releaseBudget != nil && j.registeredBudgetJob() && j.effect == RolledBack && j.phase == "execute" && j.err == ErrOBCommitBudget
}

// A clean prefix may settle even when a later peer prevents a refresh.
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
		if j.effect == Committed && j.err == nil && j.registeredBudgetJob() {
			continue
		}
		if !r.canReleaseBudgetJob(j) {
			return nil
		}
		if first == nil {
			first = j
		}
	}
	return first
}

func (r *obRun) ackBudgetRollback(ctx context.Context, j *obJob, stop bool) (err error) {
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	defer func() {
		if recover() != nil {
			err = ErrReceipt
		}
	}()
	if err = r.releaseBudget(op, copyBatch(j.batch), stop); err != nil {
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
	r.learnWrite(j)
	if j.deleteStarted {
		if part := r.lockWait.partitions[j.part]; part != nil && part.retry4012 {
			part.retry4012 = false
			r.observePhase("delete_retry_4012", j.deleteDiag.Elapsed)
		}
	}
	if j.deleteDiag.Kind != "" || j.deleteDiag.Elapsed > 0 || j.effect == Committed || j.effect == RolledBack {
		r.observePhase("delete", j.deleteDiag.Elapsed)
		if j.deleteLoad != "" {
			r.observePhase(j.deleteLoad, j.deleteDiag.Elapsed)
			r.observePhase(j.deleteTable, j.deleteDiag.Elapsed)
		}
		if r.req.IndependentPartitions {
			switch j.proof.cache {
			case "hit":
				r.observePhase("delete_cached", j.deleteDiag.Elapsed)
			case "miss", "expired", "disabled":
				r.observePhase("delete_checked", j.deleteDiag.Elapsed)
			}
		}
	}
	if j.routeProbed {
		r.observePhase("post_delete_route", j.routeElapsed)
	}
	if j.commitAttempted {
		r.observePhase("commit", j.commitElapsed)
	}
}

// IsCommitBudgetError matches only a standalone pre-commit fence, never
// a joined rollback, route, or acknowledgement failure.
func (OBEngine) IsCommitBudgetError(err error) bool { return err == ErrOBCommitBudget }
