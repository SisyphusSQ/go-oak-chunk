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

// One timer for the entire group, anchored at the first completion (not
// when the coordinator got around to reading it). Never extend any deadline.
func (p *obPipeline) groupPeers(ctx context.Context, receipt bool) {
	if !p.grouping || p.halt.Load() || p.running == 0 || ctx.Err() != nil || p.readCtx.Err() != nil || p.drainDue() {
		return
	}
	last, phase := p.lastPermit, "permit_group_wait"
	var first time.Time
	if receipt {
		// No pinned reader may be delayed to collect more receipts. Only
		// extend the immediately contiguous prefix, never wait across a gap.
		if len(p.ready) != 0 || len(p.beforeBegin) != 0 || p.preparing != 0 || len(p.issued) < 2 || !p.flushable() {
			return
		}
		for _, peer := range p.issued[1:] {
			if !peer.finished.IsZero() {
				return
			}
		}
		last, phase = p.lastReceipts[1], "receipt_group_wait"
		first = p.issued[0].finished
	} else {
		if len(p.ready) != 1 || p.preparing == 0 || p.flushable() {
			return
		}
		first = p.ready[0].preparedAt
	}
	cost := last.end.Sub(last.start)
	// Spend at most 1/32 of the previous call, only for a potential
	// saving of at least 64 ms. Cap intentional delay at 5 ms.
	if cost < 64*time.Millisecond {
		return
	}
	wait := min(cost/32, 5*time.Millisecond)
	now := time.Now()
	until := first.Add(wait)
	if !p.drainAt.IsZero() {
		until = minDeadline(until, now.Add(p.drainAt.Sub(p.currentTime())))
	}
	if w := p.req.Window; !w.Unlimited {
		until = minDeadline(until, w.End)
	}
	if !receipt {
		t := p.ready[0]
		limit := min(t.txLimit, p.transactionLimit())
		if t.timeLeft(t.op, now, limit) <= p.writeReserve(limit)+cost+wait+100*time.Millisecond {
			return
		}
	}
	if !until.After(now) || p.halt.Load() {
		return
	}
	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()
	defer p.phaseTimer(phase)()
	// End the grace period on the first event (including stops or a
	// writer completing out of order). Sweep only already published peers.
	select {
	case <-timer.C:
	case <-ctx.Done():
	case <-p.readCtx.Done():
	case t := <-p.events:
		p.accept(t)
		p.receiveReady()
	}
}

func minDeadline(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}
