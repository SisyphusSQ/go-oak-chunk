package periodic

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"
)

const (
	tidbDefaultDateAheadTTL         = 2 * time.Second
	tidbExpandedDateAheadTTL        = 6 * time.Second
	tidbDefaultExplainReuseInterval = 10 * time.Second
)

// Only the serial run loop owns this state. It passes the last durable
// receipt into readGroup. A retry from the previous checkpoint must miss.
type tidbDateAhead struct {
	expected Cursor
	tail     []Cursor
	expires  time.Time
}

type tidbExplainKey struct {
	ordinal    int
	groupValid bool
	groupValue string
	hasCursor  bool
	stmt       string
	limit      int
	exact      bool
}

type tidbExplainCache struct {
	valid      bool
	key        tidbExplainKey
	uses       int
	released   int
	verifiedAt time.Time
}

func (a tidbDateAhead) hit(c *Cursor, now time.Time) bool {
	return c != nil && now.Before(a.expires) &&
		c.Number == a.expected.Number && c.Confirmed == a.expected.Confirmed &&
		c.Version == a.expected.Version && c.RunID == a.expected.RunID && c.Digest == a.expected.Digest &&
		c.Partition == "" && c.TimeUTC.IsZero() && c.TimeRule == "" && c.UnixTime == "" &&
		slices.EqualFunc(c.Key, a.expected.Key, bytes.Equal)
}

func (r *tidbRun) effectiveDateAheadTTL() time.Duration {
	if r.dateAheadTTL > 0 {
		return r.dateAheadTTL
	}
	return tidbDefaultDateAheadTTL
}

func (r *tidbRun) invalidateReadCaches() {
	if r.dateAhead != nil {
		*r.dateAhead = tidbDateAhead{}
	}
	r.explainCache = tidbExplainCache{}
}

// Keep the original scan quota, the read-ahead lifetime bound and
// the remaining run allowance, even though only one batch can be written.
func (r *tidbRun) dateReadSize(after *Cursor, limit int, now time.Time) (int, []Cursor) {
	prev := *r.dateAhead
	*r.dateAhead = tidbDateAhead{}
	if r.limiter.penalty != 1 || r.released != 0 || limit != r.req.Remaining.BatchSize || !prev.hit(after, now) {
		return limit, nil
	}
	remaining := r.req.Remaining
	if remaining.Rows == nil {
		return limit, nil
	}
	left := *remaining.Rows - (after.Confirmed - r.req.Confirmed)
	if len(prev.tail) >= limit && left >= int64(len(prev.tail)) {
		return limit, prev.tail
	}
	n := 2 * limit
	scan := r.limiter.config
	if r.plan.DateWindow != nil || r.dateAheadBatches > 0 {
		// Round down to complete write batches. Scan pacing is charged on
		// the actual read, not on later cache hits. Never extend the TTL.
		mult := 8
		if r.dateAheadBatches > 0 {
			mult = r.dateAheadBatches
		}
		capRows := min(int64(mult*limit), int64(scan.PageRows), int64(scan.RowsPerSec), 2*remaining.RowsPerSec, left, int64(5000))
		return max(limit, int(capRows)/limit*limit), nil
	}
	if n > scan.PageRows || n > scan.RowsPerSec || int64(n) > remaining.RowsPerSec || int64(n) > left {
		return limit, nil
	}
	return n, nil
}

// Only keep complete additional batches tied at the *current* lower bound.
// Reread that boundary inclusively after consuming it. The tail has no
// authority to advance the group, close a range or publish a checkpoint.
func (r *tidbRun) trackDatePage(after *Cursor, page []Cursor, limit int, now time.Time) {
	if r.limiter.penalty != 1 || r.released != 0 || limit != r.req.Remaining.BatchSize || len(page) < limit {
		return
	}
	first, err := r.plan.decodePosition(page[0])
	if err != nil || first.id == nil {
		return
	}
	last, err := r.plan.decodePosition(page[limit-1])
	if err != nil || first.fields != last.fields || first.ordinal != last.ordinal {
		return
	}
	n, confirmed := 1, int64(limit)
	if after != nil {
		n += after.Number
		confirmed += after.Confirmed
	}
	c := copyCursor(page[limit-1])
	c.Number, c.Confirmed = n, confirmed
	c.Version, c.Digest, c.RunID = r.plan.Version, r.plan.Digest, r.req.Binding.RunID
	a := r.dateAhead
	a.expected, a.expires = c, now.Add(r.effectiveDateAheadTTL())
	if after != nil && len(page) >= 2*limit {
		prev, e1 := r.plan.decodePosition(*after)
		if e1 == nil && prev.id != nil && prev.ordinal == first.ordinal && prev.fields == first.fields {
			full := len(page) / limit * limit
			usable := limit
			for endIdx := 2 * limit; endIdx <= full; endIdx += limit {
				end, e2 := r.plan.decodePosition(page[endIdx-1])
				if e2 != nil || end.ordinal != first.ordinal || end.fields != first.fields {
					break
				}
				same := true
				for i := endIdx - limit; i < endIdx; i++ {
					if len(page[i].Key) != 6 ||
						!bytes.Equal(page[i].Key[0], page[0].Key[0]) ||
						!bytes.Equal(page[i].Key[1], page[0].Key[1]) ||
						!bytes.Equal(page[i].Key[2], page[0].Key[2]) {
						same = false
						break
					}
				}
				if !same {
					break
				}
				usable = endIdx
			}
			if usable > limit {
				a.tail = page[limit:usable]
			}
		}
	}
}

func (r *tidbRun) maybeRecheckOnReadSchemaError(ctx context.Context, err error) error {
	if err == nil || r.planRecheckInterval <= 0 || r.limiter == nil || !isTiDBSchemaError(r.limiter.lastServerErr) || ctx.Err() != nil {
		return err
	}
	r.forcePlanRecheck = true
	r.invalidateReadCaches()
	if recheckErr := r.forcedPlanRecheck(ctx); recheckErr != nil {
		return errors.Join(err, recheckErr)
	}
	return err
}

func (r *tidbRun) readOrderedGroupPage(ctx context.Context, p TiDBPlan, pos tidbPosition, limit int) ([]Cursor, error) {
	if r.explainReusePages < 2 && r.planRecheckInterval <= 0 {
		return p.groupPage(ctx, r.conn, r.limiter, pos, limit, false)
	}
	if p.firstRead > tidbProbedGroupReadLimit {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, p.previewDeadline.Add(tidbProbedGroupReadLimit))
		defer cancel()
	}
	pos.probeDate = sql.NullString{}
	query, err := p.groupQuery(pos, limit)
	if err != nil {
		return nil, err
	}
	now := r.now()
	exact := p.UsesDateIndex() || p.DateWindow != nil
	key := tidbExplainKey{
		ordinal:    pos.ordinal,
		groupValid: pos.fields[0].Valid,
		groupValue: pos.fields[0].String,
		hasCursor:  pos.id != nil,
		stmt:       query.stmt,
		limit:      limit,
		exact:      exact,
	}
	eligible := r.explainReusePages >= 2 &&
		r.limiter != nil && r.limiter.penalty == 1 &&
		pos.id != nil && !pos.unorderedCount && pos.pageBudget == 0
	skipExplain := eligible && r.explainCache.valid &&
		r.explainCache.key == key &&
		r.explainCache.released == r.released &&
		r.explainCache.uses < r.explainReusePages &&
		now.Sub(r.explainCache.verifiedAt) < tidbDefaultExplainReuseInterval
	if skipExplain {
		r.explainCache.uses++
	} else {
		r.explainCache = tidbExplainCache{}
		if err = query.explain(ctx, r.conn, r.limiter, p); err != nil {
			return nil, r.maybeRecheckOnReadSchemaError(ctx, err)
		}
	}
	page, err := p.readGroupPage(ctx, r.conn, r.limiter, pos, limit, false, query)
	if err != nil {
		r.invalidateReadCaches()
		return nil, r.maybeRecheckOnReadSchemaError(ctx, err)
	}
	if !skipExplain && eligible && r.limiter.penalty == 1 {
		r.explainCache = tidbExplainCache{
			valid:      true,
			key:        key,
			uses:       1,
			released:   r.released,
			verifiedAt: now,
		}
	}
	return page, nil
}

func (r *tidbRun) orderedGroupPage(ctx context.Context, p TiDBPlan, pos tidbPosition, after *Cursor, limit int) ([]Cursor, error) {
	if r.dateAhead == nil {
		return r.readOrderedGroupPage(ctx, p, pos, limit)
	}
	if err := ctx.Err(); err != nil {
		*r.dateAhead = tidbDateAhead{}
		return nil, err
	}
	now := r.now()
	expires := r.dateAhead.expires
	n, page := r.dateReadSize(after, limit, now)
	if page == nil {
		expires = now.Add(r.effectiveDateAheadTTL())
		var err error
		page, err = r.readOrderedGroupPage(ctx, p, pos, n)
		if err != nil {
			return nil, err
		}
	}
	r.trackDatePage(after, page, limit, now)
	if len(r.dateAhead.tail) > 0 {
		r.dateAhead.expires = expires
	}
	n = min(limit, len(page))
	return page[:n:n], nil
}
