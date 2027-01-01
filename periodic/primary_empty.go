package periodic

import (
	"context"
	"database/sql"
)

// After an empty page, prove an entire bounded interval empty in one read.
// The same transaction already pinned the table and checked the plan. The
// aggregate never supplies write candidates. If anything matches, use the
// usual bounded page and debit BOTH reads, leaving the suffix unconsumed.
func (r *primaryRun) readIntegerSegment(ctx context.Context, tx *sql.Tx, p Plan, c PrimaryCursor, limit int64) (PrimaryEvent, []Cursor, error) {
	left := r.scan.Rows - c.Scanned
	width := r.scan.Span
	probe := r.lastEmpty && r.pace != nil && !r.pace.whole &&
		(r.mixedThrough == "" || c.After != "" && primaryCompare(c.After, r.mixedThrough) >= 0)
	if probe {
		// Keep even a mixed probe + page within the remaining budget and
		// the one-second burst. At the budget edge use an ordinary short page.
		if n := min(width, left-limit, r.pace.rate-limit); n > limit {
			width = n
		} else {
			probe = false
		}
	}
	e, err := primaryRange(ctx, tx, p, c, width)
	if err != nil || e.Lower == "" {
		return e, nil, err
	}
	readFrom := e.Lower
	if probe && e.SpanRows > limit {
		seen, first, err := primaryEmptyRange(ctx, tx, p, e)
		if err != nil {
			return e, nil, err
		}
		if first == "" {
			e.VisibleRows = seen
			return e, nil, nil
		}
		// Avoid probing the same mixed interval once per page. This hint
		// affects read cost only and is intentionally absent from the cursor.
		readFrom = first
		r.mixedThrough = e.Upper
		e.Cursor.Scanned += seen
		left -= seen
	}
	page, err := primaryReadPage(ctx, tx, p, &e, readFrom, int(min(limit, left, e.SpanRows)))
	return e, page, err
}

func primaryEmptyRange(ctx context.Context, tx *sql.Tx, p Plan, e PrimaryEvent) (int64, string, error) {
	predicate, args, err := primaryPredicate(p)
	if err != nil {
		return 0, "", err
	}
	bounds, err := primaryBounds(p, e)
	if err != nil {
		return 0, "", err
	}
	// PRIMARY is a single integer key. The inclusive width caps the aggregate
	// without trusting optimizer estimates, id density, or clock ordering.
	q := "SELECT COUNT(*), MIN(CASE WHEN " + predicate + " THEN `id` END) FROM " + primaryTable(p) + primaryBetween
	var n int64
	var first sql.NullString
	if err := tx.QueryRowContext(ctx, q, append(args, bounds...)...).Scan(&n, &first); err != nil {
		return 0, "", primaryCandidateError(ctx, err)
	}
	if n <= 0 || n > e.SpanRows {
		return 0, "", ErrCandidate
	}
	if first.Valid {
		if _, err := primaryKey(p, first.String); err != nil || primaryCompare(first.String, e.Lower) < 0 || primaryCompare(first.String, e.Upper) > 0 {
			return 0, "", ErrCandidate
		}
	}
	return n, first.String, nil
}
