package periodic

import (
	"context"
	"math/rand/v2"
	"time"
)

// Created only after the driver's rollback has joined. Diagnostics or a
// callback returning a lookalike error cannot authorize another attempt.
type rolledBackGuardDeadline struct{ error }

func (e rolledBackGuardDeadline) Unwrap() error { return e.error }

// Check at the failed fence, before rollback can consume the remaining
// statement time. A wrapped cancellation, policy error or unrelated timer
// is not an expired local statement.
func localGuardDeadline(op context.Context, cause error) bool {
	if h, ok := cause.(hookFailure); ok {
		cause = h.cause
	}
	return cause == context.DeadlineExceeded && op.Err() == context.DeadlineExceeded
}

// Only TiDB's post-DELETE fence can produce this diagnostic, and only
// after an explicit ROLLBACK returned nil. Never call a terminal lock
// callback for it. The ordinary terminal path owns all other outcomes.
func (r *mysqlRun) canReleaseTiDBGuard(ctx, readCtx context.Context, b Batch, out Result, cause error) bool {
	if _, ok := cause.(rolledBackGuardDeadline); !ok || r.lockWait == nil || r.lockWait.releaseTiDBGuard == nil ||
		out.Phase != "guard" || out.Effect != RolledBack || out.Ack != NotDue ||
		out.Last == nil || out.LastReceipt != nil || out.CommittedRows != out.ConfirmedRows ||
		out.Diagnostic == nil || out.Diagnostic.Phase != "guard" || out.Diagnostic.Kind != "deadline" ||
		!out.Diagnostic.Registered || out.Diagnostic.ErrorNumber != 0 || r.lastDirectErr != 0 ||
		b.Number != r.nextBatchNumber(out) || b.CommittedRows != out.ConfirmedRows ||
		b.ControlledBatch != out.Last.ControlledBatch || b.Binding != r.req.Binding || b.Binding != out.Last.Binding ||
		b.CandidateDigest == "" || b.CandidateDigest != out.Last.CandidateDigest ||
		b.Writer.ConnectionID != r.req.Writer.ConnectionID || b.Writer.Target != r.req.Writer.Target || b.Writer.Worker != r.req.Writer.Worker ||
		!r.lockWait.canRetry() || readCtx.Err() != nil || r.checkTime(ctx) != nil {
		return false
	}
	// AfterFunc propagation of a cooperative stop can lag the signal.
	if source, ok := ctx.Value(writeParentKey{}).(interface{ ReadSelectContext() context.Context }); ok {
		if signal := source.ReadSelectContext(); signal != nil && signal.Err() != nil {
			return false
		}
	}
	// Reserve time for release, the largest possible backoff (including
	// jitter) and another ordinary statement. Do not extend any deadline.
	if end, ok := ctx.Deadline(); ok {
		left := time.Until(end) - r.req.Remaining.Receipt
		return left > r.req.Remaining.Statement+time.Second
	}
	return true
}

func tiDBGuardJitter() time.Duration {
	return time.Duration(1+rand.IntN(100)) * time.Millisecond
}
