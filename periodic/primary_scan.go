package periodic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"net"
	"time"
)

// Convert at the boundary. Negative signed keys and unsigned keys above
// MaxInt64 must survive both SQL parameter binding and checkpoint replay.
func primaryKey(p Plan, key string) (any, error) {
	return pageKey(p.PK[0], []byte(key))
}

// These operands were canonicalized and range-checked by primaryKey.
func primaryCompare(a, b string) int {
	x, _ := new(big.Int).SetString(a, 10)
	y, _ := new(big.Int).SetString(b, 10)
	return x.Cmp(y)
}

func primaryTable(p Plan) string { return pageTable(p) + " FORCE INDEX (`PRIMARY`)" }

// A socket deadline may precede cancellation of the enclosing context.
// Preserve only the timeout category, never driver text or query values.
func primaryCandidateError(ctx context.Context, cause error) error {
	var network net.Error
	if ctx.Err() == nil && (errors.Is(cause, context.DeadlineExceeded) || errors.As(cause, &network) && network.Timeout()) {
		return errors.Join(ErrCandidate, context.DeadlineExceeded)
	}
	return sessionError(ctx, ErrCandidate)
}

func primaryOne(ctx context.Context, q mysqlQuery, p Plan, tail string, args ...any) (string, error) {
	var id string
	err := q.QueryRowContext(ctx, "SELECT `id` FROM "+primaryTable(p)+tail, args...).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", primaryCandidateError(ctx, err)
	}
	if _, err := primaryKey(p, id); err != nil {
		return "", ErrCandidate
	}
	return id, nil
}

// Range endpoints are inclusive. Seek to the next visible id rather than
// walking the width of a sparse key space. A gap past High ends this pass.
func primaryRange(ctx context.Context, q mysqlQuery, p Plan, c PrimaryCursor, span int64) (PrimaryEvent, error) {
	e := PrimaryEvent{Cursor: c}
	if c.High == "" {
		high, err := primaryOne(ctx, q, p, " ORDER BY `id` DESC LIMIT 1")
		if err != nil || high == "" {
			return e, err
		}
		e.Cursor.High = high
	} else if c.High == c.After {
		return e, nil
	}
	high, err := primaryKey(p, e.Cursor.High)
	if err != nil {
		return e, err
	}
	tail := " WHERE `id` <= ?"
	args := []any{high}
	if c.After != "" {
		after, err := primaryKey(p, c.After)
		if err != nil {
			return e, err
		}
		tail += " AND `id` > ?"
		args = append(args, after)
	}
	low, err := primaryOne(ctx, q, p, tail+" ORDER BY `id` LIMIT 1", args...)
	if err != nil || low == "" {
		return e, err
	}
	if primaryCompare(low, e.Cursor.High) > 0 || c.After != "" && primaryCompare(low, c.After) <= 0 {
		return e, ErrCandidate
	}
	l, _ := new(big.Int).SetString(low, 10)
	h, _ := new(big.Int).SetString(e.Cursor.High, 10)
	upper := new(big.Int).Add(l, big.NewInt(span-1))
	if upper.Cmp(h) > 0 {
		upper = h
	}
	e.Lower, e.Upper = low, upper.String()
	e.SpanRows = new(big.Int).Sub(upper, l).Int64() + 1
	return e, nil
}

func primaryBounds(p Plan, e PrimaryEvent) ([]any, error) {
	lo, err := primaryKey(p, e.Lower)
	if err != nil {
		return nil, err
	}
	hi, err := primaryKey(p, e.Upper)
	if err != nil {
		return nil, err
	}
	return []any{lo, hi}, nil
}

func primaryPredicate(p Plan) (string, []any, error) {
	return p.mysqlPredicate()
}

const primaryBetween = " WHERE `id` >= ? AND `id` <= ?"

// A separate admission read, not a DELETE allowance. Never COUNT the entire
// table in one statement. Cap+1 and the common deadline limit the observation.
func primaryCount(ctx context.Context, q mysqlQuery, p Plan, cap int64, c PrimaryCursor, pace *primaryReadPacer) (Count, error) {
	if p.Spec.BoundedScan {
		return boundedScanCount(ctx, q, p, cap, c, pace)
	}
	result := Count{At: time.Now().UTC(), State: "unavailable"}
	predicate, filters, err := primaryPredicate(p)
	if err != nil {
		return result, err
	}
	var total int64
	for {
		width := PrimaryMaxSpan
		if pace != nil {
			if pace.checked >= pace.checkLimit {
				return result, ErrBudget
			}
			if err := pace.wait(ctx); err != nil {
				return result, err
			}
			width = min(pace.span, pace.checkLimit-pace.checked)
		}
		started := time.Now()
		e, err := primaryRange(ctx, q, p, c, width)
		if err != nil {
			return result, err
		}
		if e.Lower == "" {
			break
		}
		bounds, err := primaryBounds(p, e)
		if err != nil {
			return result, err
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) < time.Millisecond {
			return result, ErrCount
		}
		ms := max(1, min(time.Until(deadline).Milliseconds(), int64(4294967295)))
		inner := "SELECT 1 FROM " + primaryTable(p) + primaryBetween + " AND " + predicate + " LIMIT ?"
		query := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ COUNT(*) FROM (%s) AS eligible", ms, inner)
		limit := cap - total + 1
		args := append(append(bounds, filters...), limit)
		var n int64
		if err := q.QueryRowContext(ctx, query, args...).Scan(&n); err != nil || ctx.Err() != nil || n < 0 || n > min(e.SpanRows, limit) {
			return result, sessionError(ctx, ErrCount)
		}
		if pace != nil {
			pace.checked += e.SpanRows
			pace.charge(started, e.SpanRows)
		}
		total += n
		if total > cap || e.Upper == e.Cursor.High {
			break
		}
		c = e.Cursor
		c.After = e.Upper
	}
	result.State, result.Rows = "exact", total
	if total > cap {
		result.State = "at_least"
	}
	return result, nil
}

// Let MySQL evaluate the full predicate including column collations. Return
// one row for every inspected key, including misses, so a scan budget cannot
// turn into a bound on affected rows. Do not prefetch the next write batch.
func primaryReadPage(ctx context.Context, tx *sql.Tx, p Plan, e *PrimaryEvent, readFrom string, limit int) ([]Cursor, error) {
	predicate, args, err := primaryPredicate(p)
	if err != nil {
		return nil, err
	}
	pageBounds := *e
	pageBounds.Lower = readFrom
	bounds, err := primaryBounds(p, pageBounds)
	if err != nil {
		return nil, err
	}
	query := "SELECT `id`, CASE WHEN " + predicate + " THEN " + quoted(p.Time.Name) + " END FROM " + primaryTable(p) + primaryBetween + " ORDER BY `id` LIMIT ?"
	rows, err := tx.QueryContext(ctx, query, append(append(args, bounds...), limit)...)
	if err != nil {
		return nil, primaryCandidateError(ctx, err)
	}
	defer rows.Close()
	var page []Cursor
	var prev string
	for rows.Next() {
		var key string
		var ts any
		if rows.Scan(&key, &ts) != nil || e.VisibleRows >= int64(limit) {
			return nil, ErrCandidate
		}
		if _, err := primaryKey(p, key); err != nil || primaryCompare(key, readFrom) < 0 || primaryCompare(key, e.Upper) > 0 || prev != "" && primaryCompare(key, prev) <= 0 {
			return nil, ErrCandidate
		}
		prev = key
		e.VisibleRows++
		if ts == nil {
			continue
		}
		cur, err := p.mysqlCandidate([]byte(key), ts)
		if err != nil {
			return nil, err
		}
		page = append(page, cur)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, primaryCandidateError(ctx, err)
	}
	// If LIMIT cut a segment short, never skip the unobserved suffix.
	if e.VisibleRows == int64(limit) {
		e.Upper = prev
		low, _ := new(big.Int).SetString(e.Lower, 10)
		last, _ := new(big.Int).SetString(prev, 10)
		e.SpanRows = last.Sub(last, low).Int64() + 1
	}
	return page, nil
}

func (r *primaryRun) readSegment(ctx context.Context, c PrimaryCursor, limit int) (_ PrimaryEvent, _ []Cursor, failure error) {
	started := time.Now()
	op, cancel := r.readContext(ctx, c.Elapsed)
	defer cancel()
	if err := op.Err(); err != nil {
		return PrimaryEvent{}, nil, err
	}
	txCtx, txCancel := transactionContext(op, min(time.Minute, r.scan.Duration-c.Elapsed))
	defer txCancel()
	tx, err := r.conn.BeginTx(txCtx, nil)
	if err != nil {
		return PrimaryEvent{}, nil, sessionError(op, ErrCandidate)
	}
	committing := false
	defer func() {
		if !committing && tx.Rollback() != nil {
			if failure == nil {
				failure = ErrRollback
			} else {
				failure = primaryReadRollback{cause: failure}
			}
		}
	}()
	p := r.req.Plan
	// Hold target metadata across revalidation, sparse seek and segment read.
	rows, err := tx.QueryContext(op, "SELECT "+p.keyList()+" FROM "+pageTable(p)+" LIMIT 0")
	if err != nil || rows.Close() != nil {
		return PrimaryEvent{}, nil, sessionError(op, ErrStructure)
	}
	if err = checkWriter(op, tx, r.req.Writer); err != nil {
		return PrimaryEvent{}, nil, err
	}
	actual, err := primaryInspect(op, tx, p.Spec)
	if err != nil {
		return PrimaryEvent{}, nil, err
	}
	if !matchesPlan(actual, p) {
		return PrimaryEvent{}, nil, ErrStructure
	}
	var e PrimaryEvent
	var page []Cursor
	if p.Spec.BoundedScan {
		size := min(r.scan.Span, r.scan.Rows-c.Scanned, int64(limit))
		e, page, err = boundedScanPage(op, tx, p, c, size)
	} else {
		e, page, err = r.readIntegerSegment(op, tx, p, c, int64(limit))
	}
	if err != nil {
		return PrimaryEvent{}, nil, err
	}
	if err = r.checkTime(op); err != nil {
		return PrimaryEvent{}, nil, err
	}
	committing = true
	if err = tx.Commit(); err != nil {
		return PrimaryEvent{}, nil, sessionError(op, ErrCandidate)
	}
	e.Duration = time.Since(started)
	if e.Duration > r.scan.Duration-c.Elapsed {
		return PrimaryEvent{}, nil, ErrBudget
	}
	e.Cursor.Elapsed += e.Duration
	e.Cursor.Scanned += e.VisibleRows
	return e, page, r.checkTime(op)
}
