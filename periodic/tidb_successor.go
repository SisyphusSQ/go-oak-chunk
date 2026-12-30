package periodic

import (
	"context"
	"database/sql"
	"time"
)

// Keep only the complete, ordered discovery from this in-memory preview.
// The first split may be absent. It is always scanned and acknowledged
// before any boundary below can be used.
func (p *TiDBPlan) rememberSuccessors(groups []tidbPosition) {
	if len(groups) < 2 || p.Spec.TiDBScan == nil || len(groups) > p.Spec.TiDBScan.MaxGroups || groups[0].fields[0] != p.firstGroup {
		return
	}
	bounds := make([]sql.NullString, len(groups))
	for i, group := range groups {
		v := p.simpleGroup(group.fields[0])
		if !v.Valid || group.ordinal != i+1 || i > 0 && p.groupOrder(v) <= p.groupOrder(bounds[i-1]) {
			return
		}
		bounds[i] = v
	}
	p.successorSplits = bounds
}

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
		if bounds := r.plan.successorSplits; pos.ordinal < len(bounds) && bounds[pos.ordinal-1] == pos.fields[0] {
			prev.seekSplit = bounds[pos.ordinal]
		}
		// Include pacing and EXPLAIN when charging a slow lookup. The
		// original run deadline and limiter still fence every request.
		start := time.Now()
		next, err := r.plan.nextGroup(ctx, r.conn, r.limiter, &prev, nil, nil)
		r.successors.charge(time.Since(start))
		// A newly arrived group wins the seek and invalidates the old
		// ordinals. Never carry this allowance into a retry or resume.
		if err != nil || next == nil || !prev.seekSplit.Valid || next.ordinal != pos.ordinal+1 ||
			next.fields[0] != prev.seekSplit || next.id != nil {
			r.plan.successorPage = 0
		} else if next.ordinal == r.plan.successorPage {
			r.plan.successorPage = 0
			next.pageBudget = r.successors.limit(ctx, after, pos)
		}
		return next, err
	}
	if pos != nil {
		r.plan.successorPage = 0
	}
	return r.plan.nextGroup(ctx, r.conn, r.limiter, pos, nil, nil)
}
