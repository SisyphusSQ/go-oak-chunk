package periodic

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

// PrimaryEngine requires explicit MySQLPrimary approval. It never falls back
// from a time-index plan. Use the same borrowed, locked session as M1.
type PrimaryEngine struct{ MySQLEngine }

const (
	PrimaryMaxSpan  int64 = 100_000
	PrimaryIntent         = "primary_scan_intent"
	PrimaryRollback       = "primary_scan_rollback"
	PrimaryAdvance        = "primary_scan_advance"
	PrimaryReceipt        = "primary_scan_receipt"
	PrimaryYield          = "primary_scan_yield"
	PrimaryWrap           = "primary_scan_wrap"
)

var (
	ErrPrimaryMaxRows    = errors.New("periodic: primary scan matching rows exceed allowance")
	ErrPrimaryCheckpoint = errors.New("periodic: primary checkpoint not confirmed")
)

// Span is the maximum integer width (visible rows for BoundedScan) of a segment. Rows and Duration
// bound visible rows inspected and cumulative read time for the entire pass,
// independently of the DELETE allowance. All three must be positive.
type PrimaryLimits struct {
	Span, Rows int64
	Duration   time.Duration
}

// PrimaryCursor is a trusted, durable checkpoint, not caller-supplied task
// input. High is inclusive, After exclusive. Key strings are canonical decimal for v1 and opaque for bounded scans.
type PrimaryCursor struct {
	Version, RunID, Digest, High, After string
	Number                              int
	Confirmed, Scanned                  int64
	Elapsed                             time.Duration
	Complete, Pending, Blocked          bool
}

type PrimaryRequest struct {
	MySQLRequest
	Scan               PrimaryLimits
	Checkpoint         *PrimaryCursor
	EnforceTotalBudget bool
	YieldAt            time.Time
}

type PrimaryEvent struct {
	Phase                 string
	Cursor                PrimaryCursor
	Lower, Upper          string
	SpanRows, VisibleRows int64
	Duration              time.Duration
	Batch                 int
}

type PrimaryHooks struct {
	MySQLHooks
	// Save durably records non-receipt transitions. Persist receipt progress
	// atomically with the batch in AfterCommit using PrimaryProgress(ctx).
	Save func(context.Context, PrimaryEvent) error
}

type primaryEventKey struct{}

// PrimaryProgress returns a copy of the scan evidence bound to the hook.
// The receipt event is final only if the controller confirms persistence.
func PrimaryProgress(ctx context.Context) (PrimaryEvent, bool) {
	if ctx == nil {
		return PrimaryEvent{}, false
	}
	e, ok := ctx.Value(primaryEventKey{}).(PrimaryEvent)
	return e, ok
}

func primaryInspect(ctx context.Context, q mysqlQuery, s Spec) (Plan, error) {
	if ctx == nil || q == nil || validateSpecFor(s, MySQLPrimary) != nil {
		return Plan{}, ErrPlan
	}
	if strings.EqualFold(s.KeyIndex, "PRIMARY") {
		s.KeyIndex = ""
	}
	fields, err := planSafety(ctx, q, s.Target)
	if err != nil {
		return Plan{}, sessionError(ctx, err)
	}
	if s.BoundedScan {
		return inspectBounded(ctx, q, s, fields)
	}
	cols, err := planColumns(ctx, q, s)
	if err != nil {
		return Plan{}, sessionError(ctx, err)
	}
	indexes, err := planIndexes(ctx, q, s.Target, fields)
	if err != nil {
		return Plan{}, sessionError(ctx, err)
	}
	pk := cols["id"]
	if len(indexes["PRIMARY"]) != 1 || indexes["PRIMARY"][0] != "id" || pk.Name != "id" || !planPK(pk) || mysqlIntegerBits(pk.SQLType) == 0 {
		return Plan{}, ErrStructure
	}
	s.CutoffUTC = s.CutoffUTC.UTC()
	s.Filters = append([]Filter(nil), s.Filters...)
	for i := range s.Filters {
		s.Filters[i].Values = append([]string(nil), s.Filters[i].Values...)
	}
	p := Plan{Spec: s, Version: string(MySQLPrimary), Time: cols[strings.ToLower(s.TimeColumn)].Column, PK: []Column{pk.Column}, Index: "PRIMARY"}
	if !p.validMySQLClockRule() {
		return Plan{}, ErrStructure
	}
	p.Shape, err = planHash(p.Version, "InnoDB/base/no-delete-trigger/no-mutating-inbound", s.Target.TableID, cols, pk.Name, p.Index, indexes[p.Index])
	if err != nil {
		return Plan{}, err
	}
	p.Digest, err = planHash(p.Version, s, p.Shape)
	if err != nil {
		return Plan{}, err
	}
	return p, nil
}

// Plan verifies the selected scan and counts matches under a fixed high key and total timeout.
func (PrimaryEngine) Plan(ctx context.Context, conn *sql.Conn, spec Spec, count CountRequest) (Plan, error) {
	if ctx == nil || conn == nil || validateSpecFor(spec, MySQLPrimary) != nil || count.Cap < 1 || count.Cap > 1_000_000 || count.Timeout <= 0 {
		return Plan{}, ErrPlan
	}
	op, cancel := context.WithTimeout(ctx, count.Timeout)
	defer cancel()
	p, err := (PrimaryEngine{}).PlanForScan(op, conn, spec, count.Timeout)
	if err != nil {
		return Plan{}, err
	}
	p.Count, err = primaryCount(op, conn, p, count.Cap, PrimaryCursor{}, nil)
	if err != nil {
		p.Digest = ""
		return p, errors.Join(ErrCount, op.Err())
	}
	return p, nil
}

// PlanForScan verifies the same identity, shape and digest without reading any
// candidate ranges. A caller requiring the deletion breaker must still set
// EnforceTotalBudget. Unobserved counts must never be treated as exact zero.
func (PrimaryEngine) PlanForScan(ctx context.Context, conn *sql.Conn, spec Spec, timeout time.Duration) (Plan, error) {
	if ctx == nil || conn == nil || validateSpecFor(spec, MySQLPrimary) != nil || timeout <= 0 {
		return Plan{}, ErrPlan
	}
	op, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	session, err := inspectIdentity(op, conn, spec.Target)
	if err != nil {
		return Plan{}, err
	}
	spec.Target = session.Target
	p, err := primaryInspect(op, conn, spec)
	if err != nil {
		return Plan{}, err
	}
	p.Count = Count{State: "not_requested", At: time.Now().UTC()}
	return p, nil
}
