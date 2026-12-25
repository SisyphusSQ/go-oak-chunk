package periodic

import (
	"context"
	"errors"
	"time"
)

var errOBBindingRows = errors.Join(ErrIdentity, errors.New("non-unique binding observation"))

func (b obTxBinding) failure(ctx context.Context, stage string, cause error) error {
	err := obIdentityError(ctx, stage, cause)
	var detail *obIdentityFailure
	if errors.As(err, &detail) {
		switch {
		case errors.Is(err, context.DeadlineExceeded) || detail.number == 4012:
			detail.binding = "timeout"
		case cause == errOBBindingRows:
			detail.binding = "row_count"
		case b.reason != "":
			detail.binding = b.reason
		default:
			detail.binding = "read_failed"
		}
	}
	return err
}

// InitializationBindingReason returns only a redacted, bounded category.
func (OBEngine) InitializationBindingReason(err error) string {
	if e, ok := err.(*obInitFailure); ok && e != nil {
		return e.binding
	}
	return ""
}

// OBPartitionDiagnosticV1 is called only by the coordinator. Timings are
// optional. Age and remaining can refer to different slots for a permit wave.
type OBPartitionDiagnosticV1 = func(point, reason string, batch, slot, deadlineSlot int, registered bool, timings map[string]time.Duration)

func (r *obRun) SetPartitionDiagnosticV1(fn OBPartitionDiagnosticV1) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if fn == nil || r.control.started.Load() || r.diagnostic != nil || r.diagnosticV2 != nil || !r.req.IndependentPartitions {
		return false
	}
	r.diagnostic = fn
	return true
}

func (p *obPipeline) report(t *obTurn, point, reason string, n, deadlineSlot int, at, deadline time.Time) {
	if p.diagnostic == nil && p.diagnosticV2 == nil {
		return
	}
	defer func() { _ = recover() }()
	m := map[string]time.Duration{}
	if !at.IsZero() {
		if !t.beginRequested.IsZero() {
			m["age"] = at.Sub(t.beginRequested)
		}
		if !deadline.IsZero() {
			m["remaining"] = deadline.Sub(at)
		}
		limit := t.txLimit
		if point == "before_delete" {
			limit = p.transactionLimit()
		}
		if limit > 0 {
			m["limit"] = limit
		}
		if t.guardEntered {
			t.queueTimes(m)
			if point == "before_delete" {
				m["reserve"] = t.reserve
			}
			m["queue"] = t.queued
			m["permit"] = t.permit
		}
		if t.routeProbed {
			m["route"] = t.routeElapsed
		}
	}
	if p.diagnosticV2 != nil {
		var proof map[string]string
		if reason != "budget" {
			proof = t.proof.fields()
		}
		p.diagnosticV2(point, reason, n, t.slot+1, deadlineSlot, t.guardEntered, m, proof)
		return
	}
	p.diagnostic(point, reason, n, t.slot+1, deadlineSlot, t.guardEntered, m)
}

// Only registered turns have an operation and own this budget sample.
// Later arrivals in p.ready may not even have opened a transaction.
func (p *obPipeline) reportAge(wave []*obTurn, deadline time.Time) {
	if p.diagnostic == nil && p.diagnosticV2 == nil {
		return
	}
	oldest := wave[0]
	slot := 0
	for _, t := range wave {
		if t.beginRequested.Before(oldest.beginRequested) {
			oldest = t
		}
		if d, ok := t.op.Deadline(); ok && d.Equal(deadline) {
			slot = t.slot + 1
		}
	}
	p.report(oldest, "before_delete", "budget", oldest.batch.Number, slot, time.Now(), deadline)
}
func (p *obPipeline) reportFailures(jobs []obJob) {
	if p.diagnostic == nil && p.diagnosticV2 == nil {
		return
	}
	turns := append(p.issued[:len(p.issued):len(p.issued)], p.ready...)
	for i := range jobs {
		j := &jobs[i]
		var detail *obIdentityFailure
		if j.err != errOBDispatchBudget && j.err != ErrOBCommitBudget && (!errors.As(j.err, &detail) || detail.binding == "") {
			continue
		}
		for _, t := range turns {
			if t.batch.Number != j.batch.Number || t.slot < 0 {
				continue
			}
			if j.err == errOBDispatchBudget {
				p.report(t, "before_delete", "budget", j.batch.Number, t.slot+1, j.budgetAt, j.budgetAt.Add(j.remaining))
			} else if j.err == ErrOBCommitBudget {
				end, _ := t.op.Deadline()
				p.report(t, "before_commit", "budget", j.batch.Number, t.slot+1, j.budgetAt, end)
			} else {
				point := t.bindingPoint
				if point == "" {
					point = "before_begin"
				}
				p.report(t, point, detail.binding, j.batch.Number, 0, time.Time{}, time.Time{})
			}
			break
		}
	}
}
