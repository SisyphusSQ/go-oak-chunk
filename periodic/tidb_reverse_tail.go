package periodic

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"
)

// Start above the eligible group. Each ordered read removes exactly the
// largest remaining group from the open interval. Only an empty interval
// completes the proof. The results never enter the writer or a checkpoint.
func (p TiDBPlan) reverseProgressTail(ctx context.Context, q mysqlQuery, l *tidbLimiter, hit tidbPosition, limit time.Duration) (bool, error) {
	low := hit.fields[0]
	end, bounded := ctx.Deadline()
	if !bounded || !low.Valid || hit.id == nil || hit.ordinal < 1 || limit <= 0 || !p.datePrefix() || len(p.GroupColumns) != 2 {
		return false, ErrCandidate
	}
	col := quoted(p.Prefix[0])
	var high sql.NullString
	for count := hit.ordinal; ; count++ {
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
		if err := query.explainOrdered(ctx, q, l, p, true, true); err != nil {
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
		high = next
	}
}
