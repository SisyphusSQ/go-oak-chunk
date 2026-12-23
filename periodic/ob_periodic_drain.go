package periodic

import (
	"context"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

// SetPartitionDrainDeadlineV1 stops admission ahead of the controller's
// absolute deadline. It never changes a statement, commit or window fence.
// Bind once before Run. Only a nil error and the explicit phase certify a
// joined drain. Callers must still verify Wait and their durable receipts.
func (r *obRun) SetPartitionDrainDeadlineV1(at time.Time) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if at.IsZero() || r.control.started.Load() || !r.drainAt.IsZero() || r.req.Plan.Spec.Strategy != OBPartition {
		return false
	}
	r.drainAt = at
	return true
}

func (r *obRun) drainDue() bool {
	return !r.drainAt.IsZero() && !r.currentTime().Before(r.drainAt)
}

// Rate waits alone may be interrupted. Keep borrowed connections live until
// all reads, transactions and callbacks have returned synchronously.
func (r *obRun) pacingContext(parent context.Context) (context.Context, context.CancelFunc) {
	if r.drainAt.IsZero() {
		return context.WithCancel(parent)
	}
	return context.WithDeadline(parent, r.drainAt)
}

func (r *obRun) finishDrain(ctx, read context.Context, out *OBResult) error {
	if err := r.control.checkTime(ctx); err != nil {
		return err
	}
	if err := read.Err(); err != nil {
		return err
	}
	if out.Frozen || out.Effect == Unknown || out.Ack == Unconfirmed || len(out.Pending) != 0 || len(out.Deferred) != 0 || len(out.Dispositions) != 0 || out.ConfirmedRows != out.CommittedRows {
		return ErrReceipt
	}
	out.Reason, out.Phase = oak.ControlledBudgetReached, "ob_time_budget"
	return nil
}
