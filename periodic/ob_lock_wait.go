package periodic

import (
	"context"
	"errors"
	"time"
)

type obLockWaitBudget struct {
	total      int
	partitions map[string]*obLockWaitPartition
}

type obLockWaitPartition struct {
	attempts, size, stable int
}

func (b *obLockWaitBudget) limit(part string, size int) int {
	if p := b.partitions[part]; p != nil {
		return min(size, p.size)
	}
	return size
}

// Called only after joining the writers. Never use a server number from a
// joined error or attempt recovery across an unconfirmed sibling outcome.
func (r *obRun) lockWaitCandidate(jobs []obJob) *obJob {
	if r.hooks.ReleaseLockWait == nil || r.hooks.BeforeStatementWave == nil || r.hooks.AfterCommitWave == nil ||
		r.req.Plan.Spec.Strategy != OBPartition || r.lockWait.total >= 8 {
		return nil
	}
	var candidate *obJob
	for i := range jobs {
		j := &jobs[i]
		if j.effect == "" && len(j.page) == 0 && j.err == nil {
			continue
		}
		if !j.guardEntered || j.peerStopped || j.structureStage != "" || j.part == "" || j.batch.Number <= 0 ||
			j.batch.Next.Partition != j.part || j.batch.Limit <= 0 {
			return nil
		}
		if j.effect == Committed && j.err == nil {
			continue
		}
		if candidate != nil || j.effect != RolledBack || j.phase != "execute" || j.err != ErrWrite || !j.lockWait ||
			j.deleteDiag.Kind != "server" || j.deleteDiag.ErrorNumber != 1205 {
			return nil
		}
		if p := r.lockWait.partitions[j.part]; p != nil && p.attempts >= 2 {
			return nil
		}
		candidate = j
	}
	return candidate
}

func (r *obRun) releaseLockWait(ctx context.Context, j *obJob) (err error) {
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	defer func() {
		if recover() != nil {
			err = ErrReceipt
		}
	}()
	if err = r.hooks.ReleaseLockWait(op, copyBatch(j.batch), j.deleteDiag); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	if err = op.Err(); err != nil {
		return errors.Join(ErrReceipt, err)
	}
	return nil
}

// Only reached after the entire wave has durable receipts. Read a new page
// from the prior committed cursor with a new batch number and authorization.
// The normal loop also enforces the original deadline, row and rate budgets.
func (r *obRun) afterLockWait(ctx context.Context, jobs []obJob) error {
	if r.hooks.ReleaseLockWait == nil {
		return nil
	}
	var delay time.Duration
	for i := range jobs {
		j := &jobs[i]
		p := r.lockWait.partitions[j.part]
		switch j.effect {
		case RolledBack:
			if p == nil {
				if r.lockWait.partitions == nil {
					r.lockWait.partitions = make(map[string]*obLockWaitPartition)
				}
				p = &obLockWaitPartition{}
				r.lockWait.partitions[j.part] = p
			}
			r.lockWait.total++
			p.attempts++
			p.stable = 0
			p.size = max(1, j.batch.Limit/2)
			delay = time.Duration(p.attempts) * 250 * time.Millisecond
		case Committed:
			if p != nil && p.size < r.req.Remaining.BatchSize {
				p.stable++
				if p.stable >= 10 {
					p.size = min(r.req.Remaining.BatchSize, p.size*2)
					p.stable = 0
				}
			}
		}
	}
	if delay == 0 {
		return nil
	}
	// Readers and writers have joined. Force fresh checks even if a shared
	// catalog recheck interval is still valid.
	r.catalogCheckedAt = time.Time{}
	clear(r.verifiedBackends)
	clear(r.explainCheckedAt)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return r.control.checkTime(ctx)
	}
}
