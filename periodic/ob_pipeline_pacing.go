package periodic

import (
	"context"
	"sync"
	"time"
)

// SetPartitionPacingV1 bounds cold starts and coalesces adjacent durable
// operations. It never relaxes an admission check or a timeout.
func (r *obRun) SetPartitionPacingV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.eventReception || r.pacing {
		return false
	}
	r.pacing = true
	return true
}

// SetPartitionPacingV2 opts independent runners into bounded DELETE
// concurrency and ordered multi-partition timeout recovery. V1 alone
// retains its original single-retry contract.
func (r *obRun) SetPartitionPacingV2() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.pacing || r.pressure {
		return false
	}
	r.pressure = true
	return true
}

// SetPartitionPacingV3 allows V2 to probe higher widths after sustained
// successful settlement. Older callers retain the four-partition cap.
func (r *obRun) SetPartitionPacingV3() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.pressure || r.adaptive {
		return false
	}
	r.adaptive = true
	return true
}

// Bound outstanding partitions before reading instead of parking open
// transactions behind a DELETE semaphore. Cold checks share this cap.
func (p *obPipeline) initialWidth() int {
	if p.pressure {
		return min(len(p.conns), 4)
	}
	return len(p.conns)
}

func (p *obPipeline) widthLimit() int {
	if p.adaptive {
		return min(len(p.conns), 8)
	}
	return p.initialWidth()
}

const obColdWidth = 2
const obReceiptGapLimit = 750 * time.Millisecond

// A completed follower cannot be acknowledged until the prefix closes.
// Keep new transactions behind that gap. Look only at coordinator-owned
// timestamps; a writer may still be updating every other field of its job.
func (p *obPipeline) receiptGap() bool {
	if !p.pressure || len(p.issued) < 2 || !p.issued[0].finished.IsZero() {
		return false
	}
	for _, t := range p.issued[1:] {
		if !t.finished.IsZero() {
			return true
		}
	}
	return false
}

// V4 may hide one candidate read behind a short reordering delay. The
// normal slot, row and rate charges apply. No repeated scans on an empty
// page. Only the coordinator inspects the completion timestamps.
func (p *obPipeline) allowGapRead(ctx context.Context) bool {
	if p.feedbackTarget == 0 || p.recovery == nil || p.groupRecovery ||
		p.issued[0].gapReadIssued || p.preparationStopped(ctx) {
		return false
	}
	now := time.Now()
	for _, t := range p.issued[1:] {
		if !t.finished.IsZero() && (now.Sub(t.finished) >= obReceiptGapLimit || t.deleteDiag.Elapsed >= obSlowDelete) {
			return false
		}
	}
	return true
}

// Use the same predicate when deciding whether to block on events and
// when granting BEGIN. Settlement can shrink the width under parked reads.
func (p *obPipeline) parkGapRead(t *obTurn) bool {
	return t.gapRead && (p.flushable() || p.receiptGap() ||
		len(p.issued)+len(p.ready)+p.preparing >= p.width)
}

// A slow DELETE or a long gap in an acknowledged prefix is a signal
// for future admissions only. Never retire or reorder an in-flight job.
func (p *obPipeline) tuneWidth(prefix []*obTurn, through time.Time) {
	if p.pressure {
		// V3 carries the prior high-water mark across callback groups, just
		// like receipt_order. V2 only compares writers within this prefix.
		if !p.adaptive {
			through = prefix[0].finished
		}
		var delayed, reduce bool
		var worstDelete, worstGap time.Duration
		for _, t := range prefix {
			if t.finished.After(through) {
				through = t.finished
			}
			slow := t.deleteDiag.Elapsed >= obSlowDelete
			worstDelete = max(worstDelete, t.deleteDiag.Elapsed)
			if slow || through.Sub(t.finished) >= obReceiptGapLimit {
				// Late followers may arrive in separate callbacks. Count the
				// same blocking head only once, without awarding clean credit.
				if !p.adaptive || slow || through.After(p.reducedThrough) {
					worstGap = max(worstGap, through.Sub(t.finished))
					p.reducedThrough = through
					reduce = true
				}
				delayed = true
			}
		}
		if delayed {
			if reduce {
				if worstDelete >= obSlowDelete {
					p.reduceFor("slow_delete", worstDelete)
				} else {
					p.reduceFor("receipt_gap", worstGap)
				}
			} else {
				p.clean = 0
				p.feedback = obFeedback{}
			}
			return
		}
	}
	if p.feedbackTarget > 0 {
		if !p.halt.Load() && !p.settlingDrain {
			p.observeFeedback(prefix, time.Now())
		}
		return
	}
	p.recoverWidth(len(prefix))
}

// A proxy may rotate. This hint only schedules unpinned work. The actual
// transaction must prove its own backend and table as before.
func (p *obPipeline) predictCold(t *obTurn) bool {
	return p.pacing && !p.pressure && !p.backendSafetyFresh(p.lastPreparedBackend[t.slot])
}

// Keep the V2 preparation ceiling even when DELETE concurrency grows.
// Backend rotation can make a predicted cache hit cold. Bound all starts
// before BEGIN, releasing the slot as soon as preparation completes.
func (p *obPipeline) prepareFull() bool {
	return p.adaptive && p.preparing >= 4
}

// When only throttled starts remain, block on a completion instead of
// spinning. Every occupied slot publishes exactly one event, including on stop.
func (p *obPipeline) canPrepare() bool {
	if p.prepareFull() {
		return false
	}
	for _, t := range p.beforeBegin {
		if !p.parkGapRead(t) && (p.cold < obColdWidth || !p.predictCold(t)) {
			return true
		}
	}
	return false
}

// Per run, count concurrent client calls, not database lock waits. Never
// hold the lock across SQL, notification or an observer callback.
type obSQLLoad struct {
	mu              sync.Mutex
	tables, deletes int
	starts          uint64
}

func (l *obSQLLoad) trackTable(j *obJob) func() {
	l.mu.Lock()
	l.starts++
	start, parallel := l.starts, l.tables > 0
	l.tables++
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.tables--
		j.tableLoad = "prepare_table_solo"
		if parallel || start != l.starts {
			j.tableLoad = "prepare_table_parallel"
		}
	}
}
func (l *obSQLLoad) trackDelete(j *obJob) func() {
	l.mu.Lock()
	start, overlap := l.starts, l.tables > 0
	l.deletes++
	j.deleteActive = l.deletes
	switch {
	case l.deletes == 1:
		j.deleteLoad = "delete_active_1"
	case l.deletes <= 4:
		j.deleteLoad = "delete_active_2_4"
	default:
		j.deleteLoad = "delete_active_5_plus"
	}
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.deletes--
		j.deleteTable = "delete_without_table"
		if overlap || start != l.starts {
			j.deleteTable = "delete_with_table"
		}
	}
}

// permitBudgetDelay classifies a confirmed no-write refresh. It never
// authorizes a retry. A single registration wave must explain the entire
// suffix, with time still left when the budget guard declined dispatch.
// Count only serial ledger callbacks after each transaction was prepared.
func (p *obPipeline) permitBudgetDelay(jobs []obJob, aged []*obJob) time.Duration {
	if p.feedbackTarget == 0 || p.recovery == nil || p.width < 5 || p.groupRecovery || p.recovery.streak != 0 ||
		p.feedback.pressure != obNoPressure || p.feedback.cooldown != 0 || len(aged) == 0 || len(jobs) > len(p.issued) {
		return 0
	}
	cost := p.lastPermit.end.Sub(p.lastPermit.start)
	measured := cost
	if cost < 150*time.Millisecond {
		return 0
	}
	for i := range jobs {
		j := &jobs[i]
		// splitOBDispatch removed the rolled-back suffix from jobs.
		// Its early exit cannot create a gap between commit receipts.
		if j.effect != Committed || j.err != nil || j.lockWait || j.deleteDiag.Elapsed >= obSlowDelete ||
			p.issued[i].receiptOrder >= obReceiptGapLimit {
			return 0
		}
	}
	direct := false
	for i, j := range aged {
		if !j.registeredBudgetJob() || j.effect != NoWrite || j.deleteStarted || j.commitAttempted ||
			j.lockWait || j.phase != "guard" || j.trace.registered != p.lastPermit.end ||
			j.beginRequested.IsZero() || j.beginRequested.After(p.lastPermit.start) ||
			j.remaining <= 0 || j.reserve <= 0 {
			return 0
		}
		// A common guard can reject the whole wave, or an ordered
		// dispatch can follow a rejected gate. Neither is evidence of
		// permit pressure without a direct shortfall in this same wave.
		short := j.remaining <= j.reserve
		at := j.trace.registered
		switch {
		case j.err == errOBDispatchBudget && !j.budgetAt.Before(at):
			at = j.budgetAt
			if !short && (i == 0 || j.previous == nil || !j.previous.aged || j.previous != aged[i-1].gate) {
				return 0
			}
		case j.err == nil && p.agedByBudget && j.permitRolledBack && j.trace.point == "after_permit":
			if short && j.trace.reason != "budget" || !short && j.trace.reason != "peer_budget" {
				return 0
			}
		default:
			return 0
		}
		direct = direct || short
		// Preserve the permit-only path. For a split delay the earlier
		// hooks are disjoint and end before this registration. Never credit
		// the whole queue, a sibling's wait, preparation or route checks.
		age := at.Sub(j.beginRequested)
		explains := func(d time.Duration) bool {
			return d >= 500*time.Millisecond && age <= 2*d && j.remaining+d > j.reserve+100*time.Millisecond
		}
		if !explains(cost) {
			prior := j.receiptOverlap + j.permitOverlap
			if prior <= 0 || prior > p.lastPermit.start.Sub(j.beginRequested) || !explains(cost+prior) {
				return 0
			}
			measured = max(measured, cost+prior)
		}
	}
	if !direct {
		return 0
	}
	return measured
}
