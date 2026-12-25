package periodic

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// SetPartitionDeleteBudgetV1 requires the independent, ordered recovery
// protocol. Legacy callers keep their existing SQL and timeout semantics.
func (r *obRun) SetPartitionDeleteBudgetV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || r.deleteBudget || !r.req.IndependentPartitions || r.recovery == nil || !r.pressure {
		return false
	}
	r.deleteBudget = true
	return true
}

func obProofReserve(limit time.Duration) time.Duration {
	return min(500*time.Millisecond, limit/10)
}

// Keep the tightest verified ceiling across writers, including cache hits.
func (r *obRun) rememberQueryLimit(d time.Duration) {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	if r.queryLimit == 0 || d < r.queryLimit {
		r.queryLimit = d
	}
}

func (j *obJob) rejectDispatchBudget() error {
	j.budgetAt = time.Now()
	if j.gate == nil {
		j.trace.point, j.trace.reason = "before_delete", "budget"
		return ErrBeforeStatement
	}
	j.gate.aged = true
	j.phase = "guard"
	return errOBDispatchBudget
}

// Ask OB to stop first. Cancelling a driver call may destroy its connection,
// so a client deadline alone cannot authorize a retry. Proof and rollback
// retain the original context. Round the hint down to limit SQL variants.
func (r *obRun) boundedDelete(j *obJob, body string) (string, context.Context, context.CancelFunc) {
	r.metaMu.Lock()
	queryLimit := r.queryLimit
	r.metaMu.Unlock()
	limit := min(j.txLimit, r.transactionLimit())
	tail := obProofReserve(limit)
	end := j.trace.dispatched.Add(j.remaining)
	if txEnd := j.beginRequested.Add(limit); txEnd.Before(end) {
		end = txEnd
	}
	left := time.Until(end)
	capSQL := min(queryLimit, (left - tail).Truncate(50*time.Millisecond))
	const prefix = "DELETE /*+ PARALLEL(1) */ "
	if left <= j.reserve || capSQL < time.Microsecond || !strings.HasPrefix(body, prefix) {
		return "", nil, nil
	}
	sql := fmt.Sprintf("DELETE /*+ PARALLEL(1) QUERY_TIMEOUT(%d) */ ", capSQL.Microseconds()) + body[len(prefix):]
	ctx, cancel := context.WithDeadline(j.writeCtx, end.Add(-tail/2))
	return sql, ctx, cancel
}
