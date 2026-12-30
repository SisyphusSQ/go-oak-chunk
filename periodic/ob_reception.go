package periodic

import "time"

// SetPartitionEventReceptionV1 keeps reception live during the two durable
// hooks. Only independent runners with the pre-BEGIN barrier can opt in.
func (r *obRun) SetPartitionEventReceptionV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.burstGrouping || !r.shareCatalog || r.eventReception {
		return false
	}
	r.eventReception = true
	return true
}

// duringIO lends the event queue and slot bookkeeping to one receiver.
// The coordinator retains the issued prefix, active hook arguments, ledger,
// observers and all decisions. No new workers are launched until the join:
// the number of arrivals is bounded by running at entry. Never abandon a
// hook on cancellation or pass an unresolved result to the next hook.
func (p *obPipeline) duringIO(call func() error) error {
	if !p.eventReception || p.running == 0 {
		return call()
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	var arrived []*obTurn
	go func() {
		defer close(done)
		for p.running > 0 {
			select {
			case <-stop:
				return
			case t := <-p.events:
				p.routeEvent(t)
				arrived = append(arrived, t)
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
		for _, t := range arrived {
			p.observeEvent(t)
		}
	}()
	return call()
}

// ready is the instant the entire prefix finished, including prior groups.
// The join overlap excludes time spent waiting for an earlier writer.
// Report the full wait in just one cohort, in addition to the legacy total.
func (p *obPipeline) observeReceipt(t *obTurn, ready, now time.Time) {
	wait, order, coordinator := now.Sub(t.finished), ready.Sub(t.finished), now.Sub(ready)
	p.observePhase("receipt_wait", wait)
	p.observePhase("receipt_order", order)
	p.observePhase("receipt_coordinator", coordinator)
	p.observePhase("receipt_permit_overlap", p.lastPermit.since(ready))
	p.observePhase("receipt_previous_overlap", p.lastReceipts[0].since(ready)+p.lastReceipts[1].since(ready))
	if !p.eventReception {
		return
	}
	suffix := "_normal"
	if p.settlingDrain {
		suffix = "_drain"
		p.observePhase("receipt_drain_join", p.join.since(ready))
	}
	p.observePhase("receipt_wait"+suffix, wait)
	p.observePhase("receipt_order"+suffix, order)
	p.observePhase("receipt_coordinator"+suffix, coordinator)
	p.observePhase("receipt_receive"+suffix, t.arrivedAt.Sub(t.finished))
}

func (r *obRun) receiptTimer() func() {
	start := time.Now()
	return func() {
		elapsed := time.Since(start)
		r.observePhase("receipt", elapsed)
		if r.eventReception {
			if r.settlingDrain {
				r.observePhase("receipt_drain", elapsed)
			} else {
				r.observePhase("receipt_normal", elapsed)
			}
		}
	}
}
