package periodic

import (
	"bytes"
	"context"
	"slices"
	"time"
)

// Only the serial run loop owns this state. It passes the last durable
// receipt into readGroup. A retry from the previous checkpoint must miss.
type tidbDateAhead struct {
	expected Cursor
	tail     []Cursor
	expires  time.Time
}

func (a tidbDateAhead) hit(c *Cursor, now time.Time) bool {
	return c != nil && now.Before(a.expires) &&
		c.Number == a.expected.Number && c.Confirmed == a.expected.Confirmed &&
		c.Version == a.expected.Version && c.RunID == a.expected.RunID && c.Digest == a.expected.Digest &&
		c.Partition == "" && c.TimeUTC.IsZero() && c.TimeRule == "" && c.UnixTime == "" &&
		slices.EqualFunc(c.Key, a.expected.Key, bytes.Equal)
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
	if r.plan.DateWindow != nil {
		// Round down to complete write batches. Scan pacing is charged on
		// the actual read, not on later cache hits. Never extend the TTL.
		capRows := min(int64(8*limit), int64(scan.PageRows), int64(scan.RowsPerSec), 2*remaining.RowsPerSec, left, int64(5000))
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
	a.expected, a.expires = c, now.Add(2*time.Second)
	if after != nil && len(page) >= 2*limit {
		page = page[:len(page)/limit*limit]
		prev, e1 := r.plan.decodePosition(*after)
		end, e2 := r.plan.decodePosition(page[len(page)-1])
		if e1 == nil && e2 == nil && prev.id != nil && prev.ordinal == first.ordinal && end.ordinal == first.ordinal && prev.fields == first.fields && end.fields == first.fields {
			a.tail = page[limit:]
		}
	}
}

func (r *tidbRun) orderedGroupPage(ctx context.Context, p TiDBPlan, pos tidbPosition, after *Cursor, limit int) ([]Cursor, error) {
	if r.dateAhead == nil {
		return p.groupPage(ctx, r.conn, r.limiter, pos, limit, false)
	}
	if err := ctx.Err(); err != nil {
		*r.dateAhead = tidbDateAhead{}
		return nil, err
	}
	now := time.Now()
	expires := r.dateAhead.expires
	n, page := r.dateReadSize(after, limit, now)
	if page == nil {
		expires = now.Add(2 * time.Second)
		var err error
		page, err = p.groupPage(ctx, r.conn, r.limiter, pos, n, false)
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
