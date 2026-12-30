package periodic

import (
	"context"
	"time"
)

type tidbCountProbe struct {
	stage string
	peak  time.Duration
}

// CountProbe reports the last eligibility stage of an optional existence
// query and the peak client read latency at that decision. It excludes
// any subsequent full scan. An empty stage means no observation. This is
// diagnostic only, including on a failed preview, and never survives JSON.
func (p TiDBPlan) CountProbe() (stage string, peak time.Duration) {
	if p.countProbe == nil {
		return "", 0
	}
	return p.countProbe.stage, p.countProbe.peak
}

func (l *tidbLimiter) noteCountProbe(stage string) {
	if l != nil && l.countProbe != nil {
		l.countProbe.stage, l.countProbe.peak = stage, l.stats.MaxLatency
	}
}

// The count starts at the true beginning. A saved cursor, a partial
// group gap or an earlier subset probe cannot authorize this read.
func (p TiDBPlan) canCountFirstRange(pos tidbPosition, dateIndex bool) bool {
	if !p.datePrefix() || !tidbISO(p.Plan) || len(p.Spec.Filters) != 0 || len(p.HighKey) != 1 ||
		pos.ordinal != 1 || pos.emptyPreview || pos.probeDate.Valid || pos.id != nil || pos.fullPreview <= 0 ||
		pos.fields[1].Valid || p.Count.Rows != 0 || p.probeHit {
		return false
	}
	if p.UsesDateIndex() {
		return dateIndex && !pos.fields[0].Valid
	}
	return len(p.GroupColumns) == 2 && p.GroupColumns[1].Column == p.Time && pos.lastPreview &&
		pos.fields[0].Valid && p.groupHint() == pos.fields[0]
}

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

func (l *tidbLimiter) checkScanConcurrency(ctx context.Context, q mysqlQuery) (bool, error) {
	var concurrency int64
	err := l.do(ctx, true, func(op context.Context) (int, error) {
		if err := q.QueryRowContext(op, "SELECT @@SESSION.tidb_distsql_scan_concurrency").Scan(&concurrency); err != nil {
			return 0, sessionError(op, ErrCandidate)
		}
		return 0, nil
	})
	if err != nil || concurrency < 1 || concurrency > 15 {
		l.noteCountProbe("concurrency")
		return false, err
	}
	l.noteCountProbe("discovery")
	return l.countScanReady(), nil
}

// The ordered plan has already been checked. Keep it when parallelism
// is outside the approved range or the alternative plan is unsuitable.
// A failed read aborts preview. Never retry it as an ordered query.
func (p TiDBPlan) singleCountQuery(ctx context.Context, q mysqlQuery, l *tidbLimiter, pos tidbPosition, ordered tidbGroupQuery) (tidbGroupQuery, error) {
	if !pos.checkedConcurrency {
		if ok, err := l.checkScanConcurrency(ctx, q); !ok {
			return ordered, err
		}
	}
	high, err := tidbValues(p.Plan, p.HighKey)
	if err != nil || len(high) != 1 {
		return tidbGroupQuery{}, ErrCandidate
	}
	var check tidbGroupQuery
	if p.UsesDateIndex() {
		check = p.dateIndexPage(pos, 1, high[0], false)
	} else {
		check = p.datePageQuery(pos, 1, high[0], false)
	}
	err = check.explainScan(ctx, q, l, p, true, tidbOrderNone)
	l.noteCountProbe("plan")
	if err == errTiDBIndexPlan || err == nil && !l.countScanReady() {
		return ordered, nil
	}
	if err == nil {
		l.noteCountProbe("single")
	}
	return check, err
}

// A slow discovery, settings read or plan check keeps the ordinary
// ordered query. The scan limiter continues to charge every request.
func (l *tidbLimiter) countScanReady() bool {
	ready := l != nil && l.penalty == 1 && l.stats.Timeouts == 0 && l.stats.MaxLatency < tidbSlowScan
	if !ready {
		l.noteCountProbe("pressure")
	}
	return ready
}
