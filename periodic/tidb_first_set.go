package periodic

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
)

const tidbGroupSetLimit = 8

func tidbGroupSetRelease(version string) bool {
	_, release, ok := strings.Cut(version, "-TiDB-v")
	return ok && tidbRelease.MatchString(version) && (release == "7.1.5" || release == "8.5.2")
}

// A complete discovery is reusable for ordered counting even if the
// combined plan is unsuitable. A partial discovery is never reused.
func (p *TiDBPlan) previewGroupSet(ctx context.Context, q mysqlQuery, l *tidbLimiter, capRows int64, preview *TiDBPreview) ([]tidbPosition, bool, error) {
	if !preview.UnorderedGroupSetCount || !preview.UnorderedFirstRangeCount || capRows != 1 ||
		(preview.FirstGroup != nil && preview.FirstGroup.singleEnd) ||
		!preview.UseRemainingGroupBudget || !preview.ProbeFirstDate || !p.groupHint().Valid || !l.countScanReady() {
		return nil, false, nil
	}
	preview.UnorderedFirstRangeCount = false
	ok, err := l.checkScanConcurrency(ctx, q)
	if err != nil || !ok {
		return nil, false, err
	}
	groups, err := p.discoverGroupSet(ctx, q, l, preview.FirstGroupReadTimeout)
	if err != nil || len(groups) < 2 {
		preview.UnorderedFirstRangeCount = len(groups) == 1
		return groups, false, err
	}
	done, err := p.countGroupSet(ctx, q, l, groups)
	return groups, done, err
}

// Walk a shrinking upper interval. Only the final empty read proves
// completeness. A shape or pressure mismatch drops the entire optimization.
// No split or group list is saved for a later preview or for execution.
func (p TiDBPlan) discoverGroupSet(ctx context.Context, q mysqlQuery, l *tidbLimiter, limit time.Duration) ([]tidbPosition, error) {
	end, bounded := ctx.Deadline()
	if !bounded || limit <= 0 || !p.groupHint().Valid || !p.datePrefix() || len(p.GroupColumns) != 2 || p.GroupColumns[1].Column != p.Time ||
		!tidbISO(p.Plan) || len(p.Spec.Filters) != 0 || len(p.HighKey) != 1 || p.probeHit || p.Count.Rows != 0 {
		return nil, nil
	}
	col := quoted(p.Prefix[0])
	var upper sql.NullString
	var groups []tidbPosition
	seeded := false
	for null := p.GroupColumns[0].Nullable; ; null = false {
		if !l.countScanReady() {
			return nil, nil
		}
		budget := min(limit, time.Until(end).Truncate(time.Millisecond))
		if budget <= 0 {
			return nil, context.DeadlineExceeded
		}
		// The explicit order hint prevents a zero estimate from turning the
		// closing gap into a TopN. The actual plan must pass the exact check.
		hint := "SELECT /*+ MAX_EXECUTION_TIME(" + strconv.FormatInt(budget.Milliseconds(), 10) + ") ORDER_INDEX(" + quoted(p.Spec.Target.Table) + "," + quoted(p.Index) + ") */ "
		start := hint + col + " FROM " + p.groupSource() + " WHERE " + col
		order := tidbOrderReverse
		query := tidbGroupQuery{stmt: start + " >= ?", args: []any{""}, lower: `["",+inf]`}
		if null {
			query = tidbGroupQuery{stmt: start + " IS NULL ORDER BY " + col + " LIMIT 1", lower: "[NULL,NULL]"}
			order = tidbOrderForward
		} else {
			if upper.Valid {
				query.stmt += " AND " + col + " < ?"
				query.args = append(query.args, p.groupBound(upper).String)
				query.lower = `["",` + p.groupLiteral(upper) + ")"
			}
			query.stmt += " ORDER BY " + col + " DESC LIMIT 1"
		}
		if err := query.explainScan(ctx, q, l, p, true, order); err != nil {
			if errors.Is(err, errTiDBIndexPlan) {
				return nil, nil
			}
			return nil, err
		}
		if !l.countScanReady() {
			return nil, nil
		}
		var v sql.NullString
		found := false
		err := l.doWithin(ctx, false, budget, func(op context.Context) (int, error) {
			err := q.QueryRowContext(op, query.stmt, query.args...).Scan(&v)
			if err == sql.ErrNoRows {
				return 0, nil
			}
			if err != nil {
				return 0, sessionError(op, ErrCandidate)
			}
			if v.Valid == null || !validGroupValue(p.GroupColumns[0], v) || upper.Valid && p.groupOrder(v) >= p.groupOrder(upper) {
				return 1, ErrCandidate
			}
			found = true
			return 1, nil
		})
		if err != nil {
			return nil, err
		}
		if !l.countScanReady() {
			return nil, nil
		}
		if null {
			if found {
				return nil, nil
			}
			continue
		}
		if !found {
			break
		}
		if !p.simpleGroup(v).Valid || len(groups) >= min(l.config.MaxGroups, tidbGroupSetLimit) {
			return nil, nil
		}
		var pos tidbPosition
		pos.fields[0] = v
		groups = append(groups, pos)
		upper = v
		seeded = seeded || v == p.groupHint()
	}
	if !seeded {
		return nil, nil
	}
	slices.Reverse(groups)
	for i := range groups {
		groups[i].ordinal = i + 1
		groups[i].lastPreview = i == len(groups)-1
		groups[i].checkedConcurrency = true
	}
	l.stats.Groups += int64(len(groups))
	return groups, nil
}

// Check every original entry plan and the exact ordered list of disjoint
// ranges before issuing a single unordered read. A hit proves existence
// only. Even a hit in the last group cannot skip the earlier groups.
func (p *TiDBPlan) countGroupSet(ctx context.Context, q mysqlQuery, l *tidbLimiter, groups []tidbPosition) (bool, error) {
	end, ok := ctx.Deadline()
	if !ok || len(groups) < 2 || len(groups) > tidbGroupSetLimit || !l.countScanReady() {
		return false, nil
	}
	high, err := tidbValues(p.Plan, p.HighKey)
	if err != nil || len(high) != 1 {
		return false, ErrCandidate
	}
	l.noteCountProbe("plan")
	var ranges []string
	var args []any
	for i, pos := range groups {
		if pos.ordinal != i+1 || !pos.checkedConcurrency || pos.lastPreview != (i == len(groups)-1) || !p.simpleGroup(pos.fields[0]).Valid ||
			pos.fields[1].Valid || pos.id != nil || pos.probeDate.Valid || pos.emptyPreview || i > 0 && p.groupOrder(pos.fields[0]) <= p.groupOrder(groups[i-1].fields[0]) {
			return false, ErrCandidate
		}
		entry, err := p.groupQuery(pos, 1)
		if err != nil {
			return false, err
		}
		if err = entry.explainRange(ctx, q, l, *p, true); err != nil {
			if errors.Is(err, errTiDBIndexPlan) {
				return false, nil
			}
			return false, err
		}
		if !l.countScanReady() {
			return false, nil
		}
		ranges = append(ranges, entry.lower)
		args = append(args, p.groupBound(pos.fields[0]).String)
	}
	first := groups[0]
	first.fullPreview = min(10*time.Second, time.Until(end).Truncate(time.Millisecond))
	if first.fullPreview <= 0 {
		return false, context.DeadlineExceeded
	}
	g, dt, id := quoted(p.Prefix[0]), quoted(p.Prefix[1]), quoted(p.PK[0].Name)
	query := tidbGroupQuery{
		stmt:  p.datePageSelect(first) + g + ", " + dt + ", " + id + " FROM " + p.groupSource() + " WHERE " + g + " IN (" + strings.Repeat("?,", len(groups)-1) + "?) AND " + dt + " < ? AND " + id + " <= ? LIMIT ?",
		args:  append(args, tidbCutoff(p.Plan), high[0], int64(1)),
		lower: strings.Join(ranges, ", "),
	}
	if err = query.explainScan(ctx, q, l, *p, true, tidbOrderNone); err != nil {
		if errors.Is(err, errTiDBIndexPlan) {
			return false, nil
		}
		return false, err
	}
	if !l.countScanReady() {
		return false, nil
	}
	l.noteCountProbe("multi")
	hit, err := p.readGroupSet(ctx, q, l, query, groups, first.fullPreview)
	if err != nil {
		return false, err
	}
	if hit == nil {
		p.Count.State = "exact"
		return true, nil
	}
	next, err := p.groupQuery(*hit, l.config.PageRows)
	if err != nil {
		return false, err
	}
	if err = next.explain(ctx, q, l, *p); err != nil {
		return false, err
	}
	p.rememberGroupBounds(groups)
	p.Count.State, p.Count.Rows = "at_least", 1
	return true, nil
}

func (p TiDBPlan) readGroupSet(ctx context.Context, q mysqlQuery, l *tidbLimiter, query tidbGroupQuery, groups []tidbPosition, budget time.Duration) (*tidbPosition, error) {
	var hit *tidbPosition
	err := l.doWithin(ctx, false, budget, func(op context.Context) (int, error) {
		rows, err := q.QueryContext(op, query.stmt, query.args...)
		if err != nil {
			return 0, sessionError(op, ErrCandidate)
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			n++
			var row tidbPosition
			if n > 1 || rows.Scan(&row.fields[0], &row.fields[1], &row.id) != nil || row.id == nil {
				return n, ErrCandidate
			}
			for _, pos := range groups {
				if row.fields[0] == pos.fields[0] {
					row.ordinal = pos.ordinal
					break
				}
			}
			if ok, err := tidbEligibleDate(row.fields[1], p.Plan); err != nil {
				return n, err
			} else if !ok {
				return n, ErrCandidate
			}
			if _, err := p.decodePosition(row.cursor()); err != nil {
				return n, ErrCandidate
			}
			hit = &row
		}
		if rows.Err() != nil || rows.Close() != nil {
			return n, sessionError(op, ErrCandidate)
		}
		return n, nil
	})
	return hit, err
}
