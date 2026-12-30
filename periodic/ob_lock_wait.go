package periodic

import (
	"context"
	"errors"
	"time"
)

const obLockWaitMaxConsecutive = 3

type obLockWaitBudget struct {
	total      int
	streak     int
	partitions map[string]*obLockWaitPartition
}

type obLockWaitPartition struct {
	attempts, size, stable int
	retry4012              bool
}

func (b *obLockWaitBudget) limit(part string, size int) int {
	if p := b.partitions[part]; p != nil {
		return min(size, p.size)
	}
	return size
}

func (r *obRun) recoverableDeleteNumber(n uint16) bool {
	return n == 1205 || n == 4012 && r.hooks.RecoverDeleteTimeout &&
		r.req.Plan.Spec.Strategy == OBPartition && r.hooks.ReleaseLockWait != nil &&
		r.hooks.BeforeStatementWave != nil && r.hooks.AfterCommitWave != nil
}

// Called only after joining the writers. Never use a server number from a
// joined error or attempt settlement across an unconfirmed sibling outcome.
// The first wait identifies the failure. Terminal settlement never authorizes
// a retry, even when some other partition still has attempts left.
func (r *obRun) lockWaitCandidate(jobs []obJob, rollbackMixed bool) (first *obJob, terminal bool) {
	if r.hooks.ReleaseLockWait == nil || r.hooks.BeforeStatementWave == nil || r.hooks.AfterCommitWave == nil ||
		r.req.Plan.Spec.Strategy != OBPartition {
		return nil, false
	}
	// Validate every active writer before the first release. Only homogeneous
	// direct 4012s may share a retry.
	waits := 0
	committed := false
	onlyTimeouts := r.pressure && r.hooks.ReleaseTerminalLockWait != nil
	for i := range jobs {
		j := &jobs[i]
		if j.effect == "" && len(j.page) == 0 && j.err == nil {
			continue
		}
		if !j.guardEntered || j.peerStopped || j.structureStage != "" || j.part == "" || j.batch.Number <= 0 ||
			j.batch.Next.Partition != j.part || j.batch.Limit <= 0 {
			return nil, false
		}
		if j.effect == Committed && j.err == nil {
			committed = true
			continue
		}
		if rollbackMixed && r.canReleaseBudgetJob(j) {
			continue
		}
		if j.effect != RolledBack || j.phase != "execute" || j.err != ErrWrite || !j.lockWait ||
			j.deleteDiag.Kind != "server" || !r.recoverableDeleteNumber(j.deleteDiag.ErrorNumber) {
			return nil, false
		}
		p := r.lockWait.partitions[j.part]
		waits++
		onlyTimeouts = onlyTimeouts && j.deleteDiag.ErrorNumber == 4012
		if waits > 1 && onlyTimeouts {
			for k := 0; k < i; k++ {
				if jobs[k].part == j.part {
					return nil, false
				}
			}
		}
		if waits > 1 && !onlyTimeouts || p != nil && p.attempts >= 2 {
			if r.hooks.ReleaseTerminalLockWait == nil {
				return nil, false
			}
			terminal = true
		}
		if first == nil {
			first = j
		}
	}
	if first != nil && !committed && r.lockWait.streak >= obLockWaitMaxConsecutive {
		if r.hooks.ReleaseTerminalLockWait == nil {
			return nil, false
		}
		terminal = true
	}
	return first, terminal
}

func (r *obRun) releaseLockWait(ctx context.Context, j *obJob, terminal bool) (err error) {
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	defer func() {
		if recover() != nil {
			err = ErrReceipt
		}
	}()
	release := r.hooks.ReleaseLockWait
	if terminal {
		release = r.hooks.ReleaseTerminalLockWait
	}
	if err = release(op, copyBatch(j.batch), j.deleteDiag); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	if err = op.Err(); err != nil {
		return errors.Join(ErrReceipt, err)
	}
	return nil
}

func (r *obRun) recordLockWaitCommits(jobs []obJob) {
	if r.hooks.ReleaseLockWait == nil {
		return
	}
	for i := range jobs {
		j := &jobs[i]
		if j.effect != Committed {
			continue
		}
		r.lockWait.streak = 0
		if p := r.lockWait.partitions[j.part]; p != nil {
			p.attempts = 0
			if p.size < r.req.Remaining.BatchSize {
				p.stable++
				if p.stable >= 10 {
					p.size = min(r.req.Remaining.BatchSize, p.size*2)
					p.stable = 0
				}
			}
		}
	}
}

// Only reached after the entire wave has durable receipts. Read a new page
// from the prior committed cursor with a new batch number and authorization.
// The normal loop also enforces the original deadline, row and rate budgets.
func (r *obRun) recordLockWait(jobs []obJob) time.Duration {
	if r.hooks.ReleaseLockWait == nil {
		return 0
	}
	var delay time.Duration
	var hadCommit, hadLockWait bool
	for i := range jobs {
		j := &jobs[i]
		p := r.lockWait.partitions[j.part]
		switch j.effect {
		case RolledBack:
			if j.err == ErrOBCommitBudget {
				continue
			} // no lock-wait backoff or batch resizing
			if p == nil {
				if r.lockWait.partitions == nil {
					r.lockWait.partitions = make(map[string]*obLockWaitPartition)
				}
				p = &obLockWaitPartition{}
				r.lockWait.partitions[j.part] = p
			}
			hadLockWait = true
			r.lockWait.total++
			p.attempts++
			p.retry4012 = r.pressure && j.deleteDiag.ErrorNumber == 4012
			p.stable = 0
			p.size = max(1, j.batch.Limit/2)
			delay = max(delay, time.Duration(p.attempts)*250*time.Millisecond)
		case Committed:
			hadCommit = true
			if p != nil {
				p.attempts = 0
				if p.size < r.req.Remaining.BatchSize {
					p.stable++
					if p.stable >= 10 {
						p.size = min(r.req.Remaining.BatchSize, p.size*2)
						p.stable = 0
					}
				}
			}
		}
	}
	if hadCommit {
		r.lockWait.streak = 0
	} else if hadLockWait {
		r.lockWait.streak++
	}
	return delay
}

func (r *obRun) afterLockWait(ctx context.Context, jobs []obJob) error {
	delay := r.recordLockWait(jobs)
	if delay == 0 {
		return nil
	}
	// Readers and writers have joined. Force fresh checks even if a shared
	// catalog recheck interval is still valid.
	r.metaMu.Lock()
	r.catalogCheckedAt = time.Time{}
	clear(r.verifiedBackends)
	r.lastCacheClear = "lock_wait"
	clear(r.explainCheckedAt)
	r.metaMu.Unlock()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return r.control.checkTime(ctx)
	}
}
