package periodic

import (
	"slices"
	"time"
)

// SupportsPartitionMixedRecoveryV1 advertises the optional per-run opt-in.
func (OBEngine) SupportsPartitionMixedRecoveryV1() bool { return true }

// SetPartitionMixedRecoveryV1 requires explicit attestation of the whole
// drain, including rolled-back direct DELETE 4012s, confirmed commits and a
// contiguous budget-fenced NoWrite suffix. It shares the recovery event
// sequence with SetPartitionRecoveryV1. Neither callback can replace the other.
func (r *obRun) SetPartitionMixedRecoveryV1(confirm OBConfirmRecovery) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if confirm == nil || r.control.started.Load() || r.recovery == nil || r.recovery.mixed != nil ||
		!r.pressure || !r.recoverableDeleteNumber(4012) || r.hooks.ReleaseTerminalLockWait == nil {
		return false
	}
	r.recovery.mixed = confirm
	return true
}

// The coordinator has joined every writer and verified all rollbacks.
// Do not split off the dispatch suffix until the entire group is eligible.
// Otherwise settlement must see the original failures and fence the drain.
func (p *obPipeline) mixedDrain(jobs []obJob) ([]obJob, []*obJob, time.Duration, bool) {
	if p.recovery.mixed == nil || p.drainDue() || len(jobs)+len(p.aged) > len(p.conns) {
		return nil, nil, 0, false
	}
	prefix := jobs
	var tail []*obJob
	var age time.Duration
	if i := slices.IndexFunc(jobs, func(j obJob) bool { return j.err == errOBDispatchBudget }); i >= 0 {
		_, tail, age = splitOBDispatch(jobs[i:])
		if len(tail) != len(jobs)-i {
			return nil, nil, 0, false
		}
		prefix = jobs[:i]
	}
	if len(tail)+len(p.aged) == 0 || len(p.aged) > 0 && !p.agedByBudget {
		return nil, nil, 0, false
	}
	wait, terminal := p.lockWaitCandidate(prefix)
	if wait == nil || terminal {
		return nil, nil, 0, false
	}
	next := p.out.NextNumber - len(jobs) - len(p.aged)
	parts := make(map[string]bool, len(p.conns))
	valid := func(j *obJob) bool {
		if !j.registeredBudgetJob() || j.batch.Number != next || parts[j.part] {
			return false
		}
		parts[j.part] = true
		next++
		return true
	}
	progress := false
	for i := range prefix {
		j := &prefix[i]
		if !valid(j) || !j.deleteStarted || j.effect != Committed && (j.commitAttempted || j.deleteDiag.ErrorNumber != 4012) {
			return nil, nil, 0, false
		}
		progress = progress || j.effect == Committed
	}
	if !progress && p.recovery.streak >= obRecoveryMaxConsecutive {
		return nil, nil, 0, false
	}
	for _, j := range tail {
		if !valid(j) || j.deleteStarted || j.commitAttempted {
			return nil, nil, 0, false
		}
	}
	for _, j := range p.aged {
		if !valid(j) || j.effect != NoWrite || j.err != nil || j.deleteStarted || j.commitAttempted {
			return nil, nil, 0, false
		}
	}
	return prefix, append(tail, p.aged...), max(age, p.age), true
}
