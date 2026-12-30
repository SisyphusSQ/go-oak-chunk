package periodic

import (
	"fmt"
	"time"
)

// Per committed batch, including the wait each member experienced in a
// shared permit or settlement. These are not sums of serial wall time.
type obStageTotals struct {
	candidate, throttle, beginWait, prepare       time.Duration
	queue, permit, precheck, gate                 time.Duration
	proof, commit, order, coordinator, settlement time.Duration
	gapReads                                      int64
}

func (s *obStageTotals) add(t *obTurn) {
	s.candidate += t.candidate
	s.throttle += t.throttle
	s.beginWait += t.beginWait
	s.prepare += t.prepare
	s.queue += t.queued
	s.permit += t.permit
	if !t.trace.checked.IsZero() && !t.trace.registered.IsZero() {
		s.precheck += t.trace.checked.Sub(t.trace.registered)
		if !t.trace.dispatched.IsZero() {
			s.gate += t.trace.dispatched.Sub(t.trace.checked)
		}
	}
	s.proof += t.routeElapsed
	s.commit += t.commitElapsed
	s.order += t.receiptOrder
	s.coordinator += t.receiptCoordinator
	s.settlement += t.settlement
	if t.gapRead {
		s.gapReads++
	}
}

func (s obStageTotals) summary(batches int64) string {
	mean := func(total time.Duration) int64 { return total.Microseconds() / max(batches, 1) }
	return fmt.Sprintf(" candidate_mean_us=%d throttle_mean_us=%d begin_wait_mean_us=%d prepare_mean_us=%d"+
		" queue_mean_us=%d permit_mean_us=%d precheck_mean_us=%d gate_mean_us=%d"+
		" post_delete_proof_mean_us=%d commit_mean_us=%d receipt_order_mean_us=%d receipt_coordinator_mean_us=%d settlement_mean_us=%d gap_read_batches=%d",
		mean(s.candidate), mean(s.throttle), mean(s.beginWait), mean(s.prepare),
		mean(s.queue), mean(s.permit), mean(s.precheck), mean(s.gate),
		mean(s.proof), mean(s.commit), mean(s.order), mean(s.coordinator), mean(s.settlement), s.gapReads)
}
