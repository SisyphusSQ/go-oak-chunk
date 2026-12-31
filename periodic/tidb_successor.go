package periodic

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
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

// rememberGroupBounds records freshly discovered non-NULL multi-group names
// in strict ascending order for in-memory descending open-gap seeks during
// execution. Never serialized or trusted as proof that earlier or intervening
// groups do not exist.
func (p *TiDBPlan) rememberGroupBounds(groups []tidbPosition) {
	if len(groups) < 2 || p.Spec.TiDBScan == nil || len(groups) > p.Spec.TiDBScan.MaxGroups || !p.datePrefix() || len(p.GroupColumns) != 2 {
		return
	}
	bounds := make([]sql.NullString, 0, len(groups))
	for _, group := range groups {
		if !group.fields[0].Valid {
			continue
		}
		v := p.simpleGroup(group.fields[0])
		if !v.Valid || len(bounds) > 0 && p.groupOrder(v) <= p.groupOrder(bounds[len(bounds)-1]) {
			return
		}
		bounds = append(bounds, v)
	}
	if len(bounds) < 2 {
		return
	}
	p.groupBounds = bounds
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
	if r.reverseGroupSeek && r.released == 0 && len(r.plan.groupBounds) >= 2 {
		next, handled, err := r.reverseGapSeek(ctx, pos)
		if handled || err != nil {
			return next, err
		}
	}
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

// reverseGapSeek finds the exact next group in ascending order by probing
// open intervals from their high end (DESC), avoiding deleted tombstone
// prefixes at the low end of each group. Every newly inserted earlier,
// intervening or trailing group is still discovered in ascending order.
func (r *tidbRun) reverseGapSeek(ctx context.Context, pos *tidbPosition) (*tidbPosition, bool, error) {
	p := r.plan
	l := r.limiter
	nextOrdinal := 1
	if pos != nil {
		nextOrdinal = pos.ordinal + 1
	}
	if nextOrdinal > l.config.MaxGroups {
		return nil, true, errTiDBGroups
	}
	seekLimit := l.statement
	if d := l.config.GroupReadTimeout; d > 0 {
		seekLimit = min(seekLimit, d)
	}
	if p.firstRead > seekLimit && p.firstRead <= 8*time.Second {
		seekLimit = p.firstRead
	}
	if end, bounded := ctx.Deadline(); bounded {
		rem := time.Until(end).Truncate(100 * time.Millisecond)
		if rem <= 0 {
			return nil, true, context.DeadlineExceeded
		}
		seekLimit = min(seekLimit, rem)
	}
	col := quoted(p.Prefix[0])
	hintTimeout := strconv.FormatInt(seekLimit.Milliseconds(), 10)
	orderIndexHint := " ORDER_INDEX(" + quoted(p.Spec.Target.Table) + "," + quoted(p.Index) + ")"
	useOrderIndex := true

	explainDesc := func(whereSQL string, args []any, lower string, readStarted bool) (tidbGroupQuery, bool, error) {
		for {
			optHint := ""
			if useOrderIndex {
				optHint = orderIndexHint
			}
			q := tidbGroupQuery{
				stmt:  "SELECT /*+ MAX_EXECUTION_TIME(" + hintTimeout + ")" + optHint + " */ " + col + " FROM " + p.groupSource() + " WHERE " + whereSQL + " ORDER BY " + col + " DESC LIMIT 1",
				args:  args,
				lower: lower,
			}
			err := q.explainScan(ctx, r.conn, l, p, true, tidbOrderReverse)
			if err == nil {
				return q, true, nil
			}
			if errors.Is(err, errTiDBIndexPlan) {
				if useOrderIndex {
					useOrderIndex = false
					continue
				}
				if !readStarted {
					return tidbGroupQuery{}, false, nil
				}
				return tidbGroupQuery{}, true, ErrCandidate
			}
			return tidbGroupQuery{}, true, err
		}
	}

	readStarted := false
	// Check SQL NULL group first when scanning from the beginning of a nullable column.
	if pos == nil && p.GroupColumns[0].Nullable {
		nullQuery := tidbGroupQuery{
			stmt:  "SELECT /*+ MAX_EXECUTION_TIME(" + hintTimeout + ") */ " + col + " FROM " + p.groupSource() + " WHERE " + col + " IS NULL ORDER BY " + col + " LIMIT 1",
			lower: "[NULL,NULL]",
		}
		if err := nullQuery.explainScan(ctx, r.conn, l, p, true, tidbOrderForward); err != nil {
			if errors.Is(err, errTiDBIndexPlan) {
				return nil, false, nil
			}
			return nil, true, err
		}
		readStarted = true
		var foundNull bool
		err := l.doWithin(ctx, false, seekLimit, func(op context.Context) (int, error) {
			var v sql.NullString
			err := r.conn.QueryRowContext(op, nullQuery.stmt).Scan(&v)
			if err == sql.ErrNoRows {
				return 0, nil
			}
			if err != nil || v.Valid {
				return 0, sessionError(op, ErrCandidate)
			}
			foundNull = true
			return 1, nil
		})
		if err != nil {
			return nil, true, err
		}
		if foundNull {
			l.stats.Groups++
			return &tidbPosition{ordinal: 1}, true, nil
		}
	}

	// Select the smallest remembered non-NULL bound strictly greater than pos.
	var upper sql.NullString
	hasPrev := pos != nil && pos.fields[0].Valid
	for _, b := range p.groupBounds {
		if !hasPrev || p.groupOrder(b) > p.groupOrder(pos.fields[0]) {
			upper = b
			break
		}
	}

	// Shrink the open upper bound descending until the interval below it is empty.
	for step := 0; step <= l.config.MaxGroups; step++ {
		var whereSQL, lowerRange string
		var args []any
		if hasPrev {
			whereSQL = col + " > ?"
			args = append(args, p.groupBound(pos.fields[0]).String)
			lowerRange = "(" + p.groupLiteral(pos.fields[0]) + ","
		} else {
			whereSQL = col + " >= ?"
			args = append(args, "")
			lowerRange = `["",`
		}
		if upper.Valid {
			whereSQL += " AND " + col + " < ?"
			args = append(args, p.groupBound(upper).String)
			lowerRange += p.groupLiteral(upper) + ")"
		} else {
			lowerRange += "+inf]"
		}
		q, ok, err := explainDesc(whereSQL, args, lowerRange, readStarted)
		if err != nil || !ok {
			return nil, ok, err
		}
		readStarted = true
		var found sql.NullString
		hasRow := false
		err = l.doWithin(ctx, false, seekLimit, func(op context.Context) (int, error) {
			var v sql.NullString
			err := r.conn.QueryRowContext(op, q.stmt, q.args...).Scan(&v)
			if err == sql.ErrNoRows {
				return 0, nil
			}
			if err != nil || !v.Valid || !validGroupValue(p.GroupColumns[0], v) {
				return 0, sessionError(op, ErrCandidate)
			}
			if hasPrev && p.groupOrder(v) <= p.groupOrder(pos.fields[0]) {
				return 1, ErrCandidate
			}
			if upper.Valid && p.groupOrder(v) >= p.groupOrder(upper) {
				return 1, ErrCandidate
			}
			found, hasRow = v, true
			return 1, nil
		})
		if err != nil {
			return nil, true, err
		}
		if !hasRow {
			if !upper.Valid {
				return nil, true, nil
			}
			l.stats.Groups++
			out := &tidbPosition{ordinal: nextOrdinal}
			out.fields[0] = upper
			return out, true, nil
		}
		if step == l.config.MaxGroups {
			return nil, true, errTiDBGroups
		}
		upper = found
	}
	return nil, true, errTiDBGroups
}
