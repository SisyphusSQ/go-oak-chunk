package periodic

import "context"

// A signed endpoint can select a query, never exclude a key. The
// complement seek must have ruled out all other groups this time.
func (h *TiDBFirstGroup) canCountUnordered(p TiDBPlan, pos tidbPosition) bool {
	return h != nil && h.singleEnd && h.dateOnly && !h.progress && !h.dateIndex && h.date.Valid &&
		pos.lastPreview && pos.ordinal == 1 && !pos.emptyPreview && !pos.probeDate.Valid && pos.id == nil && pos.fullPreview > 0 &&
		p.dateOnly && p.firstGroup.Valid && pos.fields[0] == p.firstGroup && p.firstGroup == h.split &&
		p.groupHint() == h.split && h.forPlan(p) == p.firstGroup && len(p.GroupColumns) == 2 &&
		p.datePrefix() && tidbISO(p.Plan) && p.GroupColumns[1].Column == p.Time && len(p.Spec.Filters) == 0 &&
		h.date.String == tidbCutoff(p.Plan)
}

// The ordered plan has already been checked. Keep it when parallelism
// is outside the approved range or the alternative plan is unsuitable.
// A failed read aborts preview. Never retry it as an ordered query.
func (p TiDBPlan) singleCountQuery(ctx context.Context, q mysqlQuery, l *tidbLimiter, pos tidbPosition, ordered tidbGroupQuery) (tidbGroupQuery, error) {
	var concurrency int64
	err := l.do(ctx, true, func(op context.Context) (int, error) {
		if err := q.QueryRowContext(op, "SELECT @@SESSION.tidb_distsql_scan_concurrency").Scan(&concurrency); err != nil {
			return 0, sessionError(op, ErrCandidate)
		}
		return 0, nil
	})
	if err != nil || concurrency < 1 || concurrency > 15 || !l.countScanReady() {
		return ordered, err
	}
	high, err := tidbValues(p.Plan, p.HighKey)
	if err != nil || len(high) != 1 {
		return tidbGroupQuery{}, ErrCandidate
	}
	check := p.datePageQuery(pos, 1, high[0], false)
	err = check.explainScan(ctx, q, l, p, true, tidbOrderNone)
	if err == errTiDBIndexPlan || err == nil && !l.countScanReady() {
		return ordered, nil
	}
	return check, err
}

// A slow discovery, settings read or plan check keeps the ordinary
// ordered query. The scan limiter continues to charge every request.
func (l *tidbLimiter) countScanReady() bool {
	return l != nil && l.penalty == 1 && l.stats.Timeouts == 0 && l.stats.MaxLatency < tidbSlowScan
}
