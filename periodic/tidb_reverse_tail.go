package periodic

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"time"
)

// Start above the eligible group. Each ordered read removes exactly the
// largest remaining group from the open interval. Only an empty interval
// completes the proof. The results never enter the writer or a checkpoint.
func (p TiDBPlan) reverseProgressTail(ctx context.Context, q mysqlQuery, l *tidbLimiter, hit tidbPosition, limit time.Duration) (bool, error) {
	if hit.id == nil {
		return false, ErrCandidate
	}
	return p.reverseGroups(ctx, q, l, hit, limit, nil)
}

// visit receives only fresh, strictly decreasing group names. Callers
// must discard the entire result unless the final interval was empty.
func (p TiDBPlan) reverseGroups(ctx context.Context, q mysqlQuery, l *tidbLimiter, start tidbPosition, limit time.Duration, visit func(sql.NullString)) (bool, error) {
	low := start.fields[0]
	end, bounded := ctx.Deadline()
	if !bounded || !low.Valid || start.ordinal < 1 || limit <= 0 || !p.datePrefix() || len(p.GroupColumns) != 2 {
		return false, ErrCandidate
	}
	col := quoted(p.Prefix[0])
	var high sql.NullString
	for count := start.ordinal; ; count++ {
		budget := min(limit, time.Until(end).Truncate(100*time.Millisecond))
		if budget <= 0 {
			return false, context.DeadlineExceeded
		}
		hint := strconv.FormatInt(budget.Milliseconds(), 10)
		query := tidbGroupQuery{
			stmt:  "SELECT /*+ MAX_EXECUTION_TIME(" + hint + ") */ " + col + " FROM " + p.groupSource() + " WHERE " + col + " > ?",
			args:  []any{p.groupBound(low).String},
			lower: "(" + p.groupLiteral(low) + ",+inf]",
		}
		if high.Valid {
			query.stmt += " AND " + col + " < ?"
			query.args = append(query.args, p.groupBound(high).String)
			query.lower = "(" + p.groupLiteral(low) + "," + p.groupLiteral(high) + ")"
		}
		query.stmt += " ORDER BY " + col + " DESC LIMIT 1"
		if err := query.explainScan(ctx, q, l, p, true, tidbOrderReverse); err != nil {
			// An unsuitable initial plan permits normal ascending discovery.
			// Never restart after a reverse read, or on a database error.
			if errors.Is(err, errTiDBIndexPlan) {
				if !high.Valid {
					return false, nil
				}
				return false, ErrCandidate
			}
			return false, err
		}
		var next sql.NullString
		err := l.doWithin(ctx, false, budget, func(op context.Context) (int, error) {
			err := q.QueryRowContext(op, query.stmt, query.args...).Scan(&next)
			if err == sql.ErrNoRows {
				return 0, nil
			}
			if err != nil {
				return 0, sessionError(op, ErrCandidate)
			}
			if !next.Valid || !validGroupValue(p.GroupColumns[0], next) || p.groupOrder(next) <= p.groupOrder(low) ||
				high.Valid && p.groupOrder(next) >= p.groupOrder(high) {
				return 1, ErrCandidate
			}
			l.stats.Groups++
			return 1, nil
		})
		if err != nil {
			return false, err
		}
		if !next.Valid {
			return true, nil
		}
		if count >= l.config.MaxGroups {
			return false, errTiDBGroups
		}
		if visit != nil {
			visit(next)
		}
		high = next
	}
}

// A verified later group can be far beyond several expensive, depleted
// prefixes. Enumerate all groups before choosing the probe. The old name
// supplies neither a range bound nor an ordinal. A nil slice means the
// initial descending plan was unsuitable and no reverse read was made.
func (p TiDBPlan) discoverLaterGroup(ctx context.Context, q mysqlQuery, l *tidbLimiter, first tidbPosition, later sql.NullString, limit time.Duration) ([]tidbPosition, *tidbPosition, error) {
	groups := []tidbPosition{first}
	complete, err := p.reverseGroups(ctx, q, l, first, limit, func(group sql.NullString) {
		var pos tidbPosition
		pos.fields[0] = group
		groups = append(groups, pos)
	})
	if err != nil || !complete {
		return nil, nil, err
	}
	slices.Reverse(groups[1:])
	var match int
	for i := 1; i < len(groups); i++ {
		groups[i].ordinal = i + 1
		if groups[i].fields[0] == later {
			match = i
		}
	}
	if match == 0 {
		return groups, nil, nil
	}
	// A single eligible row is enough. Unlike an execution page this
	// query starts at the cutoff and never advances a checkpoint.
	pos := groups[match]
	high, err := tidbValues(p.Plan, p.HighKey)
	if err != nil {
		return nil, nil, err
	}
	// Apply the handle check outside the one-row range. Filtering it
	// inside can turn the ordered seek into a full TopN. A newer handle
	// is a miss and requires the full count, never an empty group.
	group, date, id := quoted(p.Prefix[0]), quoted(p.Prefix[1]), quoted(p.PK[0].Name)
	g, cutoff := p.groupLiteral(pos.fields[0]), tidbCutoff(p.Plan)
	query := tidbGroupQuery{
		stmt: p.datePageSelect(pos) + date + ", " + id + " FROM (SELECT " + date + ", " + id + " FROM " + p.groupSource() +
			" WHERE " + group + " = ? AND " + date + " < ? ORDER BY " + group + " DESC, " + date + " DESC LIMIT 1) AS recent WHERE " + id + " <= ?",
		args:  []any{p.groupBound(pos.fields[0]).String, cutoff, high[0]},
		lower: "[" + g + " -inf," + g + " " + strconv.Quote(cutoff) + ")",
	}
	if err = query.explainScan(ctx, q, l, p, true, tidbOrderReverse); errors.Is(err, errTiDBIndexPlan) {
		return groups, nil, nil
	} else if err != nil {
		return nil, nil, err
	}
	page, err := p.readGroupPage(ctx, q, l, pos, 1, true, query)
	if err != nil || len(page) == 0 {
		return groups, nil, err
	}
	hit, err := p.decodePosition(page[0])
	if err != nil {
		return nil, nil, err
	}
	return groups, &hit, nil
}
