package periodic

import (
	"context"
	"errors"
	"time"
)

// OBWriteDiagnosticV1 reports one registered partition writer, in issue
// order, before settlement. These observations are never receipt evidence.
// Durations are owned by the callback. Negative remaining means expired.
type OBWriteDiagnosticV1 = func(batch, slot int, point, reason, deleteKind string, code, deleteCode uint16, rollbackFailed bool, timings map[string]time.Duration)

func (r *obRun) SetPartitionWriteDiagnosticV1(fn OBWriteDiagnosticV1) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if fn == nil || r.control.started.Load() || r.writeDiagnostic != nil || !r.req.IndependentPartitions {
		return false
	}
	r.writeDiagnostic = fn
	return true
}

type obWriteTrace struct {
	permitLeft, hardLeft                     time.Duration
	point, reason                            string
	code                                     uint16
	registered, checked, dispatched          time.Time
	routeRead, warnings, binding, afterProof time.Duration
}

func (s *obWriteTrace) failure(err error) {
	var detail *obIdentityFailure
	if errors.As(err, &detail) {
		s.code = detail.number
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		s.reason = "deadline"
	case errors.Is(err, context.Canceled):
		s.reason = "canceled"
	case errors.As(err, &detail) && detail.binding != "":
		s.reason = detail.binding
	case obConnectionLost(err):
		s.reason = "connection_lost"
	case s.code != 0:
		s.reason = "server"
	default:
		s.reason = "read_failed"
	}
}

func (p *obPipeline) reportWrite(t *obTurn) {
	if t.trace.registered.IsZero() {
		return
	}
	p.observePhase("queue", t.queued)
	p.observePhase("queue_receive", t.receiveWait)
	p.observePhase("queue_ready", t.readyWait)
	p.observePhase("queue_issue", t.issueWait)
	p.observePhase("queue_receipt_overlap", t.receiptOverlap)
	p.observePhase("queue_permit_overlap", t.permitOverlap)
	if !t.trace.checked.IsZero() {
		p.observePhase("precheck", t.trace.checked.Sub(t.trace.registered))
	}
	if !t.trace.dispatched.IsZero() {
		p.observePhase("gate", t.trace.dispatched.Sub(t.trace.checked))
	}
	if p.writeDiagnostic == nil {
		return
	}
	defer func() { _ = recover() }()
	s := t.trace
	m := map[string]time.Duration{"permitLeft": s.permitLeft, "queue": t.queued, "permit": t.permit, "limit": t.txLimit, "reserve": t.reserve, "remaining": t.remaining}
	t.queueTimes(m)
	if !s.checked.IsZero() {
		m["precheck"] = s.checked.Sub(s.registered)
	}
	if !s.dispatched.IsZero() {
		m["gate"] = s.dispatched.Sub(s.checked)
		m["age"] = s.dispatched.Sub(t.beginRequested)
	} else {
		m["age"] = s.registered.Sub(t.beginRequested)
	}
	if t.routeProbed {
		m["delete"] = t.deleteDiag.Elapsed
		m["route"] = t.routeElapsed
		m["read"] = s.routeRead
		m["warnings"] = s.warnings
		m["binding"] = s.binding
		m["afterProof"] = s.afterProof
		m["hardLeft"] = s.hardLeft
	}
	if t.commitAttempted {
		m["commit"] = t.commitElapsed
	}
	switch {
	case errors.Is(t.err, ErrRollback) && s.reason == "":
		s.point, s.reason = "rollback", "unconfirmed"
	case t.err == ErrOBCommitBudget:
		s.point, s.reason = "before_commit", "budget"
	case t.err == errOBDispatchBudget:
		s.point, s.reason = "before_delete", "budget"
		if t.previous != nil && t.previous.aged {
			s.reason = "peer_budget"
		}
	case t.effect == Committed:
		s.point, s.reason = "commit", "ok"
	case t.commitAttempted:
		s.point, s.reason, s.code = "commit", t.commitDiag.Kind, t.commitDiag.ErrorNumber
	case s.reason != "":
	case t.peerStopped:
		s.point, s.reason = "before_delete", "peer_stop"
	case t.deleteDiag.Kind != "":
		s.point, s.reason, s.code = "delete", t.deleteDiag.Kind, t.deleteDiag.ErrorNumber
	default:
		if s.point == "" {
			s.point = "before_delete"
		}
		s.failure(t.err)
	}
	p.writeDiagnostic(t.batch.Number, t.slot+1, s.point, s.reason, t.deleteDiag.Kind, s.code, t.deleteDiag.ErrorNumber, errors.Is(t.err, ErrRollback), m)
}

func (t *obTurn) queueTimes(m map[string]time.Duration) {
	if !t.beginReady.IsZero() {
		m["beginWait"] = t.beginWait
	}
	m["receiptOverlap"], m["permitOverlap"] = t.receiptOverlap, t.permitOverlap
	m["queueReceive"], m["queueReady"], m["queueIssue"] = t.receiveWait, t.readyWait, t.issueWait
}

type obIOInterval struct{ start, end time.Time }

func (i obIOInterval) since(ready time.Time) time.Duration {
	if !i.end.After(ready) {
		return 0
	}
	if ready.Before(i.start) {
		ready = i.start
	}
	return i.end.Sub(ready)
}
