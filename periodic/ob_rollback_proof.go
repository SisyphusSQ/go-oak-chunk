package periodic

import (
	"context"
	"time"
)

const (
	obProofStatement = 5 * time.Second
	obProofExtension = 2 * time.Second
)

// SupportsPartitionRollbackProofV1 advertises the optional per-run contract.
func (OBEngine) SupportsPartitionRollbackProofV1() bool { return true }

// SetPartitionRollbackProofV1 allows the original post-DELETE proof to
// finish in a bounded rollback-only interval. confirm attests a drain
// containing direct 4012 and pre-commit budget rollbacks or verified
// NoWrite permits. A limit of "terminal" requires terminal 4012 receipts
// and forbids a restart.
// Neither timeout is sufficient evidence of rollback on its own.
func (r *obRun) SetPartitionRollbackProofV1(confirm OBConfirmRecovery) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if confirm == nil || r.control.started.Load() || !r.deleteBudget || r.recovery == nil || r.recovery.mixed == nil || r.recovery.rollbackMixed != nil {
		return false
	}
	if r.req.Remaining.Statement != obProofStatement || len(r.req.Writers) < 2 {
		return false
	}
	for _, w := range r.req.Writers {
		if w.OBRoute.Proxy == 0 {
			return false
		}
	}
	r.recovery.rollbackMixed = confirm
	return true
}

// Use the same hard parent as statementContexts. Only a verified 8s
// session with a 5s statement can leave 2s for proof and at least 1s for
// ROLLBACK. Never restart a failed probe, detach a caller cancellation,
// or give this context to DELETE, admission or COMMIT.
func (r *obRun) rollbackProofContext(j *obJob) (context.Context, context.CancelFunc) {
	if r.recovery == nil || r.recovery.rollbackMixed == nil || !j.registeredBudgetJob() ||
		!j.deleteStarted || j.commitAttempted || j.writer.OBRoute.Proxy == 0 || j.txID == 0 ||
		j.txLimit != obProofStatement || j.runCtx == nil || obProofContextErr(j.writeCtx) != nil {
		return j.writeCtx, nil
	}
	r.metaMu.Lock()
	session := r.txLimit
	r.metaMu.Unlock()
	parent, ok := j.runCtx.Value(writeParentKey{}).(context.Context)
	if !ok || session != obGuardedTransactionLimit || j.beginRequested.IsZero() {
		return j.writeCtx, nil
	}
	end, ok := j.writeCtx.Deadline()
	if !ok || end.After(j.beginRequested.Add(j.txLimit)) {
		return j.writeCtx, nil
	}
	return context.WithDeadline(parent, end.Add(obProofExtension))
}
