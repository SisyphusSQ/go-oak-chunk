package periodic

import (
	"context"
	"errors"
	"time"
)

// Only an exact match after a successful rollback can join the no-write
// suffix. A joined rollback error or missing registration is not releasable.
var errOBDispatchBudget = errors.New("OceanBase insufficient time to dispatch delete")

// Keep the recent peak of complete write paths, not independent maxima
// from unrelated batches. Updated by the sole coordinator, read by writers.
type obWriteHistory struct {
	samples [64]time.Duration
	next    int
	peak    time.Duration
}

func (r *obRun) learnWrite(j *obJob) {
	if !j.routeProbed || j.structureStage != "" {
		return
	}
	elapsed := j.deleteDiag.Elapsed + j.routeElapsed + j.commitElapsed
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	h := &r.history
	removed := h.samples[h.next]
	h.samples[h.next] = elapsed
	h.next = (h.next + 1) % len(h.samples)
	if removed == h.peak && elapsed < h.peak {
		h.peak = 0
		for _, v := range h.samples {
			h.peak = max(h.peak, v)
		}
	}
	h.peak = max(h.peak, elapsed)
}

func (r *obRun) writeReserve(limit time.Duration) time.Duration {
	r.metaMu.Lock()
	peak := r.history.peak
	r.metaMu.Unlock()
	if r.deleteBudget {
		// Cover slow cold checks even while the write history is empty. Never
		// let a single outlier permanently disallow a fresh transaction.
		return max(limit*55/100, min(limit*4/5, peak+obProofReserve(limit)))
	}
	// Start with 40% (2s of a 5s statement). A near-timeout outlier
	// cannot permanently prevent sampling after a fresh, smaller admission.
	return max(limit*2/5, min(limit*4/5, peak+min(100*time.Millisecond, limit/10)))
}

// Prechecks remain parallel. Sequence only the dispatch decisions, never
// the SQL or its reply. A budget refusal must leave a contiguous suffix
// even across two overlapping permit groups.
type obDispatchGate struct {
	done    chan struct{}
	aged    bool
	allowed bool
}

func (j *obJob) sequence(prev *obDispatchGate) *obDispatchGate {
	j.previous = prev
	j.gate = &obDispatchGate{done: make(chan struct{})}
	return j.gate
}
func (j *obJob) finishDecision() {
	if j.gate != nil && !j.gate.allowed {
		close(j.gate.done)
	}
}

func (r *obRun) dispatchBudget(ctx context.Context, j *obJob) error {
	if j.previous != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-j.previous.done:
		}
		if !j.previous.allowed && !j.previous.aged {
			j.peerStopped = true
			return ErrBeforeStatement
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	limit := min(j.txLimit, r.transactionLimit())
	reserve := r.writeReserve(limit)
	now := time.Now()
	j.trace.dispatched = now
	j.remaining = j.timeLeft(ctx, now, limit)
	j.reserve = reserve
	if j.gate == nil && !r.guardOnly {
		return nil
	}
	if j.remaining <= reserve || j.previous != nil && j.previous.aged {
		return j.rejectDispatchBudget()
	}
	return nil
}

// Split only after joining all writers. Neither a failed peer nor a gap
// can become a no-write release. Empty partition reads have no batch.
func splitOBDispatch(jobs []obJob) ([]obJob, []*obJob, time.Duration) {
	var aged []*obJob
	var age time.Duration
	first := len(jobs)
	for i := range jobs {
		j := &jobs[i]
		switch {
		case j.err == errOBDispatchBudget && j.effect == NoWrite && j.registeredBudgetJob() && j.phase == "guard":
			first = min(first, i)
			aged = append(aged, j)
			age = max(age, j.budgetAt.Sub(j.beginRequested), time.Nanosecond)
		case j.err == nil && j.effect == "" && len(j.page) == 0:
		case len(aged) == 0 && j.effect == Committed && j.err == nil:
		case len(aged) == 0 && j.effect == RolledBack && j.err == ErrOBCommitBudget:
		default:
			return jobs, nil, 0
		}
	}
	return jobs[:first], aged, age
}

func (j *obJob) timeLeft(ctx context.Context, now time.Time, limit time.Duration) time.Duration {
	remaining := limit - now.Sub(j.beginRequested)
	if d, ok := ctx.Deadline(); ok {
		remaining = min(remaining, d.Sub(now))
	}
	if d, ok := j.writeCtx.Deadline(); ok {
		remaining = min(remaining, d.Sub(now))
	}
	return remaining
}

// SetPartitionDispatchGuardV1 also fences resumed independent writers.
// Without a fresh no-write release contract, stop for reconciliation.
// It never installs a retry or grants permission to release a reservation.
func (r *obRun) SetPartitionDispatchGuardV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if !r.req.IndependentPartitions || r.control.started.Load() || r.guardOnly {
		return false
	}
	r.guardOnly = true
	return true
}
