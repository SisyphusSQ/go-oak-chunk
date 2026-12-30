package periodic

import (
	"context"
	"time"
)

// SetPartitionGroupingV1 opts a new recovery run into short, bounded
// collections of already launched peers. All hooks still run on one goroutine.
func (r *obRun) SetPartitionGroupingV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || r.grouping || !r.coalesce || r.recovery == nil {
		return false
	}
	r.grouping = true
	return true
}

// SetPartitionCatalogSharingV1 joins concurrent refreshes of the run-wide
// catalog cache only. A zero refresh interval still checks every writer.
func (r *obRun) SetPartitionCatalogSharingV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.grouping || r.shareCatalog {
		return false
	}
	r.shareCatalog = true
	return true
}

// SetPartitionBurstGroupingV1 allows multiple adjacent completions within
// the original grace period. A group still has one synchronous callback.
func (r *obRun) SetPartitionBurstGroupingV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.grouping || r.burstGrouping {
		return false
	}
	r.burstGrouping = true
	return true
}

// Return the oldest completion only when another peer can join. Inspect
// writer state only after accept has transferred ownership to us.
func (p *obPipeline) groupStart(receipt bool) time.Time {
	if !receipt {
		if len(p.ready) == 0 || p.preparing == 0 || p.flushable() || (!p.burstGrouping && len(p.ready) != 1) {
			return time.Time{}
		}
		first := p.ready[0].preparedAt
		for _, t := range p.ready[1:] {
			first = minDeadline(first, t.preparedAt)
		}
		return first
	}
	if len(p.ready) != 0 || len(p.beforeBegin) != 0 || p.preparing != 0 || len(p.issued) < 2 || !p.flushable() {
		return time.Time{}
	}
	first := p.issued[0].finished
	gap := false
	for _, t := range p.issued[1:] {
		if t.finished.IsZero() {
			gap = true
			continue
		}
		if gap || !p.burstGrouping || t.err != nil {
			return time.Time{}
		}
		first = minDeadline(first, t.finished)
	}
	if !gap {
		return time.Time{}
	}
	return first
}

func (p *obPipeline) groupHasBudget(now time.Time, cost, wait time.Duration) bool {
	for _, t := range p.ready {
		limit := min(t.txLimit, p.transactionLimit())
		if t.op.Err() != nil || t.timeLeft(t.op, now, limit) <= p.writeReserve(limit)+cost+wait+100*time.Millisecond {
			return false
		}
	}
	return true
}

// groupStart has already checked that the finished prefix has no holes.
func (p *obPipeline) sparseWave(receipt bool) bool {
	if receipt {
		return len(p.issued) < 3 || p.issued[2].finished.IsZero()
	}
	// Once two permits can share registration, don't spend the extended
	// grace on a third while a five-slot candidate is parked before BEGIN.
	if p.width == 5 && len(p.beforeBegin) > 0 {
		return len(p.ready) < 2
	}
	return len(p.ready) < 3
}

func (p *obPipeline) allowSparseGrouping() bool {
	return p.feedbackTarget > 0 && !p.groupRecovery &&
		p.feedback.pressure == obNoPressure && p.feedback.cooldown == 0 &&
		(p.width > 4 || p.width == p.widthLimit())
}

func (p *obPipeline) groupDeadline(first time.Time, wait time.Duration) time.Time {
	until := first.Add(wait)
	if !p.drainAt.IsZero() {
		until = minDeadline(until, time.Now().Add(p.drainAt.Sub(p.currentTime())))
	}
	if w := p.req.Window; !w.Unlimited {
		until = minDeadline(until, w.End)
	}
	return until
}

// A short speculative read racing a long registration usually spends
// the rest of the call parked before BEGIN. Let the next fill start it
// alongside the authorized writers. Explicit reader alignment can still
// reuse a slot now, and slow reads retain their full overlap.
func (p *obPipeline) overlapPermitRead() bool {
	if len(p.ready) == 0 {
		return false
	}
	return !p.shortRead(false)
}

func (p *obPipeline) shortRead(receipt bool) bool {
	w := p.feedback.window
	if p.feedbackTarget == 0 || p.groupRecovery || p.feedback.pressure != obNoPressure ||
		p.width < 4 || p.width > 8 || !w.hasHeadroom(p.width) {
		return false
	}
	cost, threshold := p.lastPermit.end.Sub(p.lastPermit.start), 150*time.Millisecond
	if receipt {
		cost, threshold = p.lastReceipts[1].end.Sub(p.lastReceipts[1].start), 96*time.Millisecond
	}
	read := w.stages.candidate / time.Duration(w.batches)
	if cost < threshold || read <= 0 || read > cost/4 {
		return false
	}
	// At high width, only defer the specific fragmented callback.
	// Long reads and saturated writers still benefit from overlap.
	if p.width >= 7 {
		// Keep overlapping when the acknowledged window is already
		// on target. Reducing BEGIN wait alone need not improve throughput.
		elapsed := time.Since(w.start)
		if w.start.IsZero() || elapsed <= 0 || w.rows <= 0 ||
			float64(w.rows) >= float64(p.feedbackTarget)*elapsed.Seconds() {
			return false
		}
		if p.feedback.cooldown != 0 || !w.fragmented(p.width, receipt) ||
			w.stages.beginWait/time.Duration(w.batches) < 120*time.Millisecond {
			return false
		}
		mean, tail := w.total/time.Duration(w.batches), w.deleteP95()
		return mean > 0 && mean < obSlowDelete/2 && tail > 0 && tail < obProbeTailLimit
	}
	if p.feedback.cooldown == 0 && (p.width == 6 || (p.width == 5 && !receipt)) {
		return true
	}
	// Else require measured fragmentation in this specific hook.
	// In cooldown this only changes read timing, never the grace.
	return p.width <= 5 && p.fragmentedWaves(receipt)
}

// If a contiguous prefix is already due, settle it before refilling.
// Readers freed together can share the next registration without
// spending a receipt round trip waiting for BEGIN.
func (p *obPipeline) deferRefill() bool {
	return p.eventReception && p.flushable() && p.shortRead(true)
}

// Refill slots from a settled prefix before granting BEGIN to waiting
// readers. This gives the next candidate a chance to share registration,
// without opening a transaction or allocating a provisional batch.
func (p *obPipeline) alignBeforeBegin() bool {
	if p.width == 5 {
		return p.fiveReadGrace() > 0
	}
	return p.width >= 6 && p.allowSparseGrouping() && p.fragmentedWaves(false) &&
		p.lastPermit.end.Sub(p.lastPermit.start) >= 150*time.Millisecond &&
		p.lastReceipts[1].end.Sub(p.lastReceipts[1].start) >= 96*time.Millisecond
}

// At five, a single reader can align both permit and receipt waves.
// Do not wait for a third reader. Require a measured peer that can fit
// inside the grace, even when the callback itself was unusually slow.
func (p *obPipeline) fiveReadGrace() time.Duration {
	if len(p.beforeBegin) != 1 || !p.allowSparseGrouping() ||
		(!p.fragmentedWaves(false) && !p.fragmentedWaves(true)) {
		return 0
	}
	t := p.beforeBegin[0]
	permit, receipt := p.lastPermit, p.lastReceipts[1]
	cost := receipt.end.Sub(receipt.start)
	if t.throttle > 0 || t.gapRead || !t.catalog.IsZero() || permit.end.Sub(permit.start) < 150*time.Millisecond || cost < 96*time.Millisecond {
		return 0
	}
	w := p.feedback.window
	candidate := w.stages.candidate / time.Duration(w.batches)
	bound := min(cost/5, 25*time.Millisecond)
	// Include read jitter even when the mean fits the shorter grace.
	if p.fragmentedWaves(false) && p.fragmentedWaves(true) {
		bound = min(cost/4, 35*time.Millisecond)
	}
	if candidate <= 0 || candidate > bound {
		return 0
	}
	return min(candidate+3*time.Millisecond, bound)
}

// No open preparation, gap or ready hook can be delayed here. Stop at
// the first event. A pair can wait only with measured permit fragmentation.
func (p *obPipeline) groupBeforeBegin(ctx context.Context) {
	if len(p.beforeBegin) == 0 || len(p.beforeBegin) > 2 || p.preparing != 0 || len(p.ready) != 0 ||
		p.running <= len(p.issued) || p.flushable() || p.receiptGap() ||
		!p.allowSparseGrouping() || p.preparationStopped(ctx) {
		return
	}
	cost := min(p.lastPermit.end.Sub(p.lastPermit.start), p.lastReceipts[1].end.Sub(p.lastReceipts[1].start))
	if cost < 96*time.Millisecond {
		return
	}
	wait := min(cost/12, 10*time.Millisecond)
	if w := p.feedback.window; p.width == 5 && w != nil && w.batches >= 2*int64(p.width) {
		wait = p.fiveReadGrace()
		if wait == 0 {
			return
		}
	} else if p.alignBeforeBegin() {
		wait = min(cost/6, 25*time.Millisecond)
		// A measured candidate read can outlast the fixed grace. Only
		// wait for a peer that can plausibly join inside one third of the
		// cheaper hook. No transaction or permit is held by these readers.
		w := p.feedback.window
		candidate := w.stages.candidate / time.Duration(w.batches)
		bound := min(cost/3, 45*time.Millisecond)
		if candidate > wait && candidate <= bound {
			wait = min(bound, candidate+5*time.Millisecond)
		}
	} else if len(p.beforeBegin) > 1 {
		return
	}
	first := p.beforeBegin[0].beginReady
	for _, t := range p.beforeBegin {
		if t.throttle > 0 || t.gapRead || !t.catalog.IsZero() {
			return
		}
		first = minDeadline(first, t.beginReady)
	}
	until := p.groupDeadline(first, wait)
	if !time.Now().Before(until) {
		return
	}
	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	case <-p.readCtx.Done():
	case peer := <-p.events:
		p.accept(peer)
		p.receiveReady()
	}
}

// Only spend more grace when this hook has averaged at most two
// batches per call and registration is competing with BEGIN for time.
func (p *obPipeline) fragmentedWaves(receipt bool) bool {
	return p.feedback.window.fragmented(p.width, receipt)
}

func (w *obFeedbackWindow) fragmented(width int, receipt bool) bool {
	if !w.hasHeadroom(width) || w.batches < int64(2*width) ||
		w.stages.beginWait/time.Duration(w.batches) < 80*time.Millisecond {
		return false
	}
	groups := w.permits
	if receipt {
		groups = w.receipts
	}
	return 2*int64(groups) >= w.batches
}

func (p *obPipeline) extendLoneReceipt() bool {
	return p.issued[1].finished.IsZero() && (p.width == 5 ||
		(p.width == 6 && p.lastPermit.end.Sub(p.lastPermit.start) >= 150*time.Millisecond))
}

func (p *obPipeline) groupPeers(ctx context.Context, receipt bool) {
	if !p.grouping || p.halt.Load() || p.running == 0 || ctx.Err() != nil || p.readCtx.Err() != nil || p.drainDue() {
		return
	}
	first := p.groupStart(receipt)
	if first.IsZero() {
		return
	}
	last, phase := p.lastPermit, "permit_group_wait"
	if receipt {
		last, phase = p.lastReceipts[1], "receipt_group_wait"
	}
	cost := last.end.Sub(last.start)
	// Collect skewed completions before paying another full synchronous
	// ledger round trip. Keep the deadline anchored at the oldest completion.
	if p.pacing && last.end.IsZero() {
		cost = 96 * time.Millisecond
	}
	if cost < 64*time.Millisecond {
		return
	}
	wait := min(cost/32, 5*time.Millisecond)
	if p.pacing {
		wait = min(cost/8, 20*time.Millisecond)
	}
	// V4: a sparse wave can save a full ledger round trip. Only
	// stretch for peers already in flight. Use the original anchor,
	// budget the entire grace, and never renew it on another arrival.
	baseWait := wait
	now := time.Now()
	if cost >= 96*time.Millisecond && p.allowSparseGrouping() && p.sparseWave(receipt) {
		wait = min(cost/4, 40*time.Millisecond)
		if p.fragmentedWaves(receipt) {
			extra := min(cost/3, 50*time.Millisecond)
			// A lone receipt has no pending BEGIN or permit (groupStart).
			// Give an adjacent writer a little more skew within the same cap.
			if receipt && !last.end.IsZero() && p.extendLoneReceipt() {
				extra = min(cost/5*2, 50*time.Millisecond)
			}
			if receipt || p.groupHasBudget(now, cost, extra) {
				wait = extra
			}
		}
	}
	until := p.groupDeadline(first, wait)
	if !until.After(now) || p.halt.Load() || (!receipt && !p.groupHasBudget(now, cost, wait)) {
		return
	}
	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()
	defer p.phaseTimer(phase)()
	for {
		select {
		case <-timer.C:
			return
		case <-ctx.Done():
			return
		case <-p.readCtx.Done():
			return
		case t := <-p.events:
			joined := t.writing == receipt && (receipt || t.preparedOK)
			p.accept(t)
			p.receiveReady()
			// Never turn an unrelated event into another opportunity to wait.
			// A newly received transaction can have a tighter deadline.
			if !p.burstGrouping || !joined || p.halt.Load() || p.running == 0 || ctx.Err() != nil || p.readCtx.Err() != nil || p.drainDue() {
				return
			}
			oldest := p.groupStart(receipt)
			if oldest.IsZero() || oldest.Before(first) {
				return
			}
			// A second receipt ends the lone-receipt grace. A full
			// group ends all extensions. Never move the anchor.
			bound := wait
			if !p.sparseWave(receipt) {
				bound = baseWait
			} else if receipt && (p.width == 5 || p.width == 6) && !p.issued[1].finished.IsZero() {
				bound = cost / 3
			}
			if bound < wait {
				wait = bound
				until = minDeadline(until, first.Add(wait))
				if !time.Now().Before(until) {
					return
				}
				timer.Reset(time.Until(until))
			}
			now = time.Now()
			if !now.Before(until) || (!receipt && !p.groupHasBudget(now, cost, until.Sub(now))) {
				return
			}
		}
	}
}

func minDeadline(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}
