package periodic

import (
	"context"
	"time"
)

// The preview count only bounds the allowance, never the scan. A group
// can appear or disappear before execution. Re-read each strict successor.
type tidbSuccessorBudget struct {
	groups int
	extra  time.Duration
}

func (req *TiDBRequest) successorBudget(p TiDBPlan) tidbSuccessorBudget {
	stats := req.Plan.ScanStats
	if !req.UseSuccessorReadBudget || !req.UseContinuedGroupReadTimeout ||
		!p.continued || len(p.GroupColumns) != 2 || p.firstRead != 8*time.Second ||
		!req.allowContinuedRead(p) ||
		stats == nil || stats.Groups < 2 || stats.Groups > int64(p.Spec.TiDBScan.MaxGroups) {
		return tidbSuccessorBudget{}
	}
	return tidbSuccessorBudget{groups: int(stats.Groups), extra: p.firstRead - req.Remaining.Statement}
}

// Only consecutive, acknowledged group ends can use the shared allowance.
// A released batch, a row page or a positive receipt ends eligibility.
func (b *tidbSuccessorBudget) limit(ctx context.Context, after *Cursor, pos *tidbPosition) time.Duration {
	if b.extra < time.Second || after == nil || pos == nil || pos.id != nil ||
		!pos.fields[0].Valid || pos.ordinal < 1 || pos.ordinal >= b.groups ||
		after.Number != pos.ordinal || after.Confirmed != 0 {
		return 0
	}
	// Whole seconds keep the number of distinct SQL hints bounded.
	limit := 5*time.Second + b.extra.Truncate(time.Second)
	if end, ok := ctx.Deadline(); ok && time.Until(end) < limit {
		return 0
	}
	return limit
}

func (b *tidbSuccessorBudget) charge(elapsed time.Duration) {
	b.extra = max(0, b.extra-max(elapsed-5*time.Second, 0))
}

func (r *tidbRun) seekNextGroup(ctx context.Context, after *Cursor, pos *tidbPosition) (*tidbPosition, error) {
	if d := r.successors.limit(ctx, after, pos); d > 0 && r.released == 0 {
		prev := *pos
		prev.seekBudget = d
		// Include pacing and EXPLAIN when charging a slow lookup. The
		// original run deadline and limiter still fence every request.
		start := time.Now()
		next, err := r.plan.nextGroup(ctx, r.conn, r.limiter, &prev, nil, nil)
		r.successors.charge(time.Since(start))
		return next, err
	}
	return r.plan.nextGroup(ctx, r.conn, r.limiter, pos, nil, nil)
}
