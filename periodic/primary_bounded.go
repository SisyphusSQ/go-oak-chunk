package periodic

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
)

// Use canonical JSON of byte slices (base64), including an explicit value
// for an empty key. The checksum catches corruption and cross-plan reuse.
// As for numeric checkpoints the storage and run binding must be trusted.
func scanToken(digest string, parts [][]byte) string {
	data, _ := json.Marshal(parts)
	sum, _ := planHash(MySQLBoundedVersion, digest, parts)
	return sum + string(data)
}

func scanParts(digest, token string) ([][]byte, error) {
	var parts [][]byte
	if len(token) <= 64 || len(token) > 4096 || json.Unmarshal([]byte(token[64:]), &parts) != nil || len(parts) < 1 || len(parts) > 5 {
		return nil, ErrCursor
	}
	for _, part := range parts {
		if part == nil || len(part) > 512 {
			return nil, ErrCursor
		}
	}
	if scanToken(digest, parts) != token {
		return nil, ErrCursor
	}
	return parts, nil
}

// ValidBoundedPosition checks the storage envelope without a live connection.
// On resume the planner also checks types, clock precision and arity.
func ValidBoundedPosition(digest, high, after string) bool {
	if high == "" {
		return after == ""
	}
	hi, err := scanParts(digest, high)
	if err != nil {
		return false
	}
	if after == "" || after == high {
		return true
	}
	last, err := scanParts(digest+":"+high, after)
	return err == nil && len(last) == len(hi)
}

// Bind intermediate positions to this pass's high key. A swapped pair
// must fail even when both keys are individually well formed.
func (p Plan) scanPosition(high string, parts [][]byte) string {
	if scanToken(p.Digest, parts) == high {
		return high
	}
	return scanToken(p.Digest+":"+high, parts)
}

func (p Plan) scanArgs(high, token string) ([]any, error) {
	digest := p.Digest
	if token != high {
		digest += ":" + high
	}
	parts, err := scanParts(digest, token)
	if err != nil || len(parts) != len(p.ScanOrder) {
		return nil, ErrCursor
	}
	args := make([]any, len(parts))
	for i, col := range p.ScanOrder {
		if col.Name == p.Time.Name {
			t, e := p.readClock(parts[i])
			if e != nil || !validBound(t) || col.Precision < 0 || col.Precision > 6 || p.clockLiteral(t) != string(parts[i]) || t.Nanosecond()%[...]int{1e9, 1e8, 1e7, 1e6, 1e5, 1e4, 1e3}[col.Precision] != 0 {
				return nil, ErrCursor
			}
			args[i] = string(parts[i])
		} else {
			args[i], err = mysqlPageKey(col, parts[i])
			if err != nil {
				return nil, ErrCursor
			}
		}
	}
	return args, nil
}

type scanRow interface{ Scan(...any) error }

func (p Plan) readScanKey(row scanRow, tail ...any) ([][]byte, error) {
	parts := make([][]byte, len(p.ScanOrder))
	dest := make([]any, len(parts))
	var clock any
	for i, col := range p.ScanOrder {
		dest[i] = &parts[i]
		if col.Name == p.Time.Name {
			dest[i] = &clock
		}
	}
	if err := row.Scan(append(dest, tail...)...); err != nil {
		return nil, err
	}
	for i, col := range p.ScanOrder {
		if col.Name == p.Time.Name {
			t, err := p.readClock(clock)
			if err != nil || !validBound(t) {
				return nil, ErrCandidate
			}
			parts[i] = []byte(p.clockLiteral(t))
		} else if _, err := mysqlPageKey(col, parts[i]); err != nil {
			return nil, ErrCandidate
		}
	}
	return parts, nil
}

func (p Plan) scanNames() []string {
	names := make([]string, len(p.ScanOrder))
	for i, col := range p.ScanOrder {
		names[i] = quoted(col.Name)
	}
	return names
}

func (p Plan) scanTable() string { return pageTable(p) + " FORCE INDEX (" + quoted(p.Index) + ")" }

func primaryHigh(ctx context.Context, q mysqlQuery, p Plan) (string, error) {
	if !p.Spec.BoundedScan {
		return primaryOne(ctx, q, p, " ORDER BY `id` DESC LIMIT 1")
	}
	names := p.scanNames()
	query := "SELECT " + strings.Join(names, ",") + " FROM " + p.scanTable() + " ORDER BY " + strings.Join(names, " DESC,") + " DESC LIMIT 1"
	if err := p.checkScanAccess(ctx, q, query, nil, false); err != nil {
		return "", err
	}
	parts, err := p.readScanKey(q.QueryRowContext(ctx, query))
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", sessionError(ctx, ErrCandidate)
	}
	return scanToken(p.Digest, parts), nil
}

// Expand tuple inequalities so MySQL can seek on each leading key part.
// Delegate collation and time comparisons to the original indexed columns.
func scanBound(names []string, values []any, upper bool) (string, []any) {
	var terms []string
	var args []any
	var prefix string
	for i, col := range names {
		op := " > "
		if upper {
			op = " < "
			if i == len(names)-1 {
				op = " <= "
			}
		}
		terms = append(terms, "("+prefix+col+op+"?)")
		args = append(args, values[:i+1]...)
		prefix += col + " = ? AND "
	}
	return "(" + strings.Join(terms, " OR ") + ")", args
}

// LIMIT applies to all returned keys before eligibility filtering. Predicate
// misses are returned with NULL and advance the durable scan position.
func boundedScanPage(ctx context.Context, q mysqlQuery, p Plan, c PrimaryCursor, limit int64) (PrimaryEvent, []Cursor, error) {
	e := PrimaryEvent{Cursor: c}
	if limit < 1 || limit > PrimaryMaxSpan {
		return e, nil, ErrBudget
	}
	if c.High == "" {
		high, err := primaryHigh(ctx, q, p)
		if err != nil || high == "" {
			return e, nil, err
		}
		e.Cursor.High = high
	}
	predicate, args, err := p.mysqlPredicate()
	if err != nil {
		return e, nil, err
	}
	names := p.scanNames()
	high, err := p.scanArgs(e.Cursor.High, e.Cursor.High)
	if err != nil {
		return e, nil, err
	}
	columns := strings.Join(names, ",")
	query := "SELECT " + columns + ", CASE WHEN " + predicate + " THEN " + quoted(p.Time.Name) + " END"
	// Combining two expanded ranges can cause MySQL 8 to restart from
	// the index head after a delete. On resume use just the lower seek.
	// Project the upper comparison so even if the high row disappeared,
	// LIMIT still caps reads of a concurrently appended suffix.
	projectHigh := len(names) > 1 && c.After != ""
	var conditions []string
	var after []any
	headArgs := 0
	if projectHigh {
		query += ", (" + columns + ") <= " + mysqlTuple(len(names))
		args = append(args, high...)
	} else {
		where, bounds := scanBound(names, high, true)
		conditions = append(conditions, where)
		args = append(args, bounds...)
	}
	if c.After != "" {
		headArgs = len(args)
		after, err = p.scanArgs(e.Cursor.High, c.After)
		if err != nil {
			return e, nil, err
		}
		lower, vals := scanBound(names, after, false)
		conditions = append(conditions, lower)
		args = append(args, vals...)
	}
	projection := query
	head := query + " FROM " + p.scanTable() + " WHERE "
	tail := " ORDER BY " + columns + " LIMIT ?"
	query = head + strings.Join(conditions, " AND ") + tail
	args = append(args, limit)
	err = p.checkScanAccess(ctx, q, query, args, c.After != "")
	if projectHigh && errors.Is(err, errScanRestart) {
		// MySQL 5.7 sometimes scans the entire covering index for an OR
		// across the implicit PK. Seek the disjoint ranges in ascending
		// order instead, stopping at the first nonempty page.
		for i := len(names) - 1; i >= 0; i-- {
			lower := ""
			for _, name := range names[:i] {
				lower += name + " = ? AND "
			}
			query = head + lower + names[i] + " > ?" + tail
			args = append(append(args[:headArgs], after[:i+1]...), limit)
			if err = p.checkScanAccess(ctx, q, query, args, true); errors.Is(err, errScanRestart) {
				// With only a tail left after DELETE, MySQL 8 can reject
				// even a single range. Read at most one unfiltered page,
				// accepting it only if its first key is already past After.
				// A retained prefix must never trigger repeated head scans.
				query = projection + ", (" + columns + ") > " + mysqlTuple(len(names)) + " FROM " + p.scanTable() + tail
				args = append(append(args[:headArgs], after...), limit)
				if err = p.checkScanAccess(ctx, q, query, args, false); err != nil {
					return e, nil, err
				}
				return p.scanRows(ctx, q, query, args, e, limit, true, true)
			} else if err != nil {
				return e, nil, err
			}
			part, page, readErr := p.scanRows(ctx, q, query, args, e, limit, true, false)
			if readErr != nil || part.VisibleRows > 0 {
				return part, page, readErr
			}
		}
		return e, nil, nil
	}
	if err != nil {
		return e, nil, err
	}
	return p.scanRows(ctx, q, query, args, e, limit, projectHigh, false)
}

func (p Plan) scanRows(ctx context.Context, q mysqlQuery, query string, args []any, e PrimaryEvent, limit int64, projectHigh, projectLower bool) (PrimaryEvent, []Cursor, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return e, nil, sessionError(ctx, ErrCandidate)
	}
	defer rows.Close()
	var page []Cursor
	var last [][]byte
	crossed := false
	for rows.Next() {
		var stamp any
		inRange := true
		dest := []any{&stamp}
		if projectHigh {
			dest = append(dest, &inRange)
		}
		pastAfter := true
		if projectLower {
			dest = append(dest, &pastAfter)
		}
		parts, err := p.readScanKey(rows, dest...)
		if !pastAfter {
			return e, nil, errScanRestart
		}
		if err != nil || e.VisibleRows >= limit {
			return e, nil, ErrCandidate
		}
		if last == nil {
			e.Lower = p.scanPosition(e.Cursor.High, parts)
			if e.Lower == e.Cursor.After {
				return e, nil, ErrCandidate
			}
		}
		last = parts
		e.VisibleRows++
		if !inRange {
			crossed = true
			continue
		}
		if crossed {
			return e, nil, ErrCandidate
		}
		if stamp != nil {
			cur, err := p.mysqlCandidate(parts[len(parts)-1], stamp)
			if err != nil {
				return e, nil, err
			}
			page = append(page, cur)
		}
	}
	if rows.Err() != nil || rows.Close() != nil {
		return e, nil, sessionError(ctx, ErrCandidate)
	}
	if crossed {
		e.Upper = e.Cursor.High
	} else if last != nil {
		e.Upper = p.scanPosition(e.Cursor.High, last)
	}
	e.SpanRows = e.VisibleRows
	return e, page, nil
}

func boundedScanCount(ctx context.Context, q mysqlQuery, p Plan, cap int64, c PrimaryCursor, pace *primaryReadPacer) (Count, error) {
	result := Count{At: time.Now().UTC(), State: "unavailable"}
	for {
		width := int64(5000)
		if pace != nil {
			if pace.checked >= pace.checkLimit {
				return result, ErrBudget
			}
			if err := pace.wait(ctx); err != nil {
				return result, err
			}
			width = min(width, pace.span, pace.checkLimit-pace.checked)
		}
		started := time.Now()
		e, page, err := boundedScanPage(ctx, q, p, c, width)
		if err != nil {
			return result, err
		}
		if pace != nil {
			pace.checked += e.VisibleRows
			pace.charge(started, e.VisibleRows)
		}
		result.Rows = min(cap+1, result.Rows+int64(len(page)))
		if result.Rows > cap {
			result.State = "at_least"
			return result, nil
		}
		if e.VisibleRows == 0 || e.Upper == e.Cursor.High {
			result.State = "exact"
			return result, nil
		}
		c = e.Cursor
		c.After = e.Upper
	}
}

var errScanRestart = errors.Join(ErrStructure, errors.New("periodic: scan cannot seek"))

func (p Plan) checkScanAccess(ctx context.Context, q mysqlQuery, query string, args []any, resume bool) error {
	// Reject a filesort, loss of covering access or a scan from the start
	// once there is a lower bound. Never silently change index mid-pass.
	fields, err := runExplainRow(ctx, q, query, args)
	if err != nil {
		return sessionError(ctx, err)
	}
	access, key, extra := fields["type"], fields["key"], fields["extra"]
	if resume && key == p.Index && access == "index" && !hasExplainSortOrTemp(extra) {
		return errScanRestart
	}
	if !isEmptyExplain(access, key, extra) && (key != p.Index || hasExplainSortOrTemp(extra) ||
		access != "range" && access != "ref" && access != "const" && !(access == "index" && !resume) ||
		p.Index != "PRIMARY" && !slices.Contains(strings.Split(strings.ToLower(extra), "; "), "using index") && access != "const") {
		return ErrStructure
	}
	return nil
}
