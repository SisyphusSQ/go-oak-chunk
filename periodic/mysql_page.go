package periodic

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

func pageTable(p Plan) string {
	return quoted(p.Spec.Target.Schema) + "." + quoted(p.Spec.Target.Table)
}

// Bind UTC wall time, not time.Time: the MySQL driver's loc option may
// otherwise shift the bound relative to the verified UTC session.
func pageTime(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05.999999") }

func pageTimestamp(value any) (time.Time, error) {
	switch v := value.(type) {
	case time.Time:
		_, offset := v.Zone()
		if offset == 0 {
			return v.UTC(), nil
		}
	case []byte:
		return pageTimestamp(string(v))
	case string:
		if len(v) == 19 || (len(v) >= 21 && len(v) <= 26 && v[19] == '.') {
			if t, err := time.Parse("2006-01-02 15:04:05.999999", v); err == nil {
				return t, nil
			}
		}
	}
	return time.Time{}, ErrCandidate
}

// The same native type is used for keyset continuation, row locks and DELETE.
// A decimal key must be canonical; never compare via floating point.
func pageKey(pk Column, key []byte) (any, error) {
	// Other dialects retain the non-empty key contract.
	if len(key) == 0 {
		return nil, ErrCursor
	}
	return mysqlPageKey(pk, key)
}

// Scan represents SQL NULL as nil. Empty CHAR, VARCHAR and VARBINARY
// values are legitimate keys and must remain non-nil through binding.
func mysqlPageKey(pk Column, key []byte) (any, error) {
	if key == nil {
		return nil, ErrCursor
	}
	typ := strings.ToLower(pk.SQLType)
	if bits := mysqlIntegerBits(typ); bits != 0 {
		if len(key) > 20 {
			return nil, ErrCursor
		}
		s := string(key)
		if strings.Contains(typ, "unsigned") {
			if n, err := strconv.ParseUint(s, 10, bits); err == nil && strconv.FormatUint(n, 10) == s {
				return n, nil
			}
		} else if n, err := strconv.ParseInt(s, 10, bits); err == nil && strconv.FormatInt(n, 10) == s {
			return n, nil
		}
		return nil, ErrCursor
	}
	if pk.MaxBytes < 1 || len(key) > pk.MaxBytes {
		return nil, ErrCursor
	}
	kind, size, _ := strings.Cut(typ, "(")
	switch kind {
	case "binary":
		if len(key) != pk.MaxBytes {
			return nil, ErrCursor
		}
		return key, nil
	case "varbinary":
		return key, nil
	case "char", "varchar":
		// An ASCII cursor can fit the octet limit while exceeding the
		// character limit of a multibyte column.
		width, err := strconv.Atoi(strings.TrimSuffix(size, ")"))
		if err != nil || !utf8.Valid(key) || utf8.RuneCount(key) > width {
			return nil, ErrCursor
		}
		// A cursor may also come from a previous worker's checkpoint.
		cs, _, _ := strings.Cut(strings.ToLower(pk.Collation), "_")
		for _, r := range string(key) {
			if cs == "ascii" && r > 127 || (cs == "utf8" || cs == "utf8mb3") && r > 0xffff {
				return nil, ErrCursor
			}
		}
		return string(key), nil
	}
	return nil, ErrCursor
}

func validateCursor(p Plan, c Cursor) error {
	if len(p.PK) < 1 || len(p.PK) > 8 || len(c.Key) != len(p.PK) || p.Time.Precision < 0 || p.Time.Precision > 6 {
		return ErrCursor
	}
	if p.Spec.Target.unixClock() {
		if _, err := p.unixCursor(c); err != nil {
			return err
		}
	} else if p.dateClock() {
		if c.TimeRule != "" || c.UnixTime != "" || !validBound(c.TimeUTC) ||
			c.TimeUTC.Hour() != 0 || c.TimeUTC.Minute() != 0 || c.TimeUTC.Second() != 0 || c.TimeUTC.Nanosecond() != 0 ||
			!c.TimeUTC.Before(p.dateBoundary()) {
			return ErrCursor
		}
	} else {
		unit := [...]int{1e9, 1e8, 1e7, 1e6, 1e5, 1e4, 1e3}
		if c.TimeRule != "" || c.UnixTime != "" || !validBound(c.TimeUTC) || c.TimeUTC.Nanosecond()%unit[p.Time.Precision] != 0 || !c.TimeUTC.Before(p.Spec.CutoffUTC) {
			return ErrCursor
		}
	}
	for i, col := range p.PK {
		if col.Name == p.Time.Name {
			if len(p.PK) == 1 || p.Spec.Target.unixClock() || string(c.Key[i]) != p.clockLiteral(c.TimeUTC) {
				return ErrCursor
			}
		} else if _, err := mysqlPageKey(col, c.Key[i]); err != nil {
			return err
		}
	}
	return nil
}

func (p Plan) pageAdvances(prev, next Cursor) bool {
	if prev.UnixTime != next.UnixTime || !prev.TimeUTC.Equal(next.TimeUTC) {
		return pageAdvances(p.PK[0], prev, next)
	}
	for i, col := range p.PK {
		if mysqlOrderPart(col.Name, p.Time.Name, p.Prefix) && !bytes.Equal(prev.Key[i], next.Key[i]) {
			return pageAdvances(col, Cursor{Key: prev.Key[i:]}, Cursor{Key: next.Key[i:]})
		}
	}
	return false
}

// Text comparisons belong to MySQL: byte order is not the column collation.
// The strict SQL predicate and ORDER BY use the same PK column unmodified.
func pageAdvances(pk Column, prev, next Cursor) bool {
	if next.UnixTime != prev.UnixTime {
		// Both values are validated canonical decimals.
		if len(next.UnixTime) != len(prev.UnixTime) {
			return len(next.UnixTime) > len(prev.UnixTime)
		}
		return next.UnixTime > prev.UnixTime
	}
	if !next.TimeUTC.Equal(prev.TimeUTC) {
		return next.TimeUTC.After(prev.TimeUTC)
	}
	a, err := mysqlPageKey(pk, prev.Key[0])
	b, nextErr := mysqlPageKey(pk, next.Key[0])
	if err != nil || nextErr != nil {
		return false
	}
	switch v := a.(type) {
	case int64:
		return b.(int64) > v
	case uint64:
		return b.(uint64) > v
	case []byte:
		return bytes.Compare(b.([]byte), v) > 0
	case string:
		return b.(string) != v
	}
	return false
}

func isEmptyExplain(access, key, extra string) bool {
	if access != "" || key != "" {
		return false
	}
	switch strings.ToLower(extra) {
	case "impossible where", "impossible where noticed after reading const tables", "no matching row in const table", "no matching rows after partition pruning":
		return true
	}
	return false
}

func hasPossibleIndex(possible, index string) bool {
	for _, pk := range strings.Split(possible, ",") {
		if strings.TrimSpace(pk) == index {
			return true
		}
	}
	return false
}

func hasExplainSortOrTemp(extra string) bool {
	lower := strings.ToLower(extra)
	return strings.Contains(lower, "filesort") || strings.Contains(lower, "temporary")
}

// stripForceIndex removes the table-level FORCE INDEX (...) hint immediately
// before WHERE while respecting backtick-quoted identifiers.
func stripForceIndex(query string) (unforced, tableRef string, ok bool) {
	if !strings.HasPrefix(query, "SELECT ") {
		return "", "", false
	}
	const fromMark = " FROM "
	const forceMark = " FORCE INDEX ("
	const whereMark = " WHERE "
	inTick := false
	fromEnd := -1
	for i := 0; i < len(query); i++ {
		if query[i] == '`' {
			if inTick && i+1 < len(query) && query[i+1] == '`' {
				i++
				continue
			}
			inTick = !inTick
			continue
		}
		if inTick {
			continue
		}
		if fromEnd < 0 && strings.HasPrefix(query[i:], fromMark) {
			fromEnd = i + len(fromMark)
			i = fromEnd - 1
			continue
		}
		if fromEnd >= 0 && strings.HasPrefix(query[i:], forceMark) {
			tableRef = query[fromEnd:i]
			if tableRef == "" {
				return "", "", false
			}
			j := i + len(forceMark)
			hintTick := false
			for ; j < len(query); j++ {
				if query[j] == '`' {
					if hintTick && j+1 < len(query) && query[j+1] == '`' {
						j++
						continue
					}
					hintTick = !hintTick
					continue
				}
				if !hintTick && query[j] == ')' {
					if !strings.HasPrefix(query[j+1:], whereMark) {
						return "", "", false
					}
					return query[:i] + query[j+1:], tableRef, true
				}
			}
			return "", "", false
		}
	}
	return "", "", false
}

func runExplainRow(ctx context.Context, q mysqlQuery, query string, args []any) (map[string]string, error) {
	rows, err := q.QueryContext(ctx, "EXPLAIN "+query, args...)
	if err != nil {
		return nil, ErrStructure
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil || !rows.Next() {
		return nil, ErrStructure
	}
	values := make([]sql.NullString, len(names))
	dest := make([]any, len(names))
	for i := range dest {
		dest[i] = &values[i]
	}
	if rows.Scan(dest...) != nil || rows.Next() || rows.Err() != nil || rows.Close() != nil {
		return nil, ErrStructure
	}
	fields := make(map[string]string, len(names))
	for i, name := range names {
		fields[strings.ToLower(name)] = values[i].String
	}
	if _, hasType := fields["type"]; !hasType {
		return nil, ErrStructure
	}
	if _, hasKey := fields["key"]; !hasKey {
		return nil, ErrStructure
	}
	if _, hasExtra := fields["extra"]; !hasExtra {
		return nil, ErrStructure
	}
	return fields, nil
}

// Verify the actual candidate SQL including any resume predicate. A valid
// catalog index alone cannot rule out optimizer filesort or an index scan.
func explainPage(ctx context.Context, q mysqlQuery, index, query string, args []any) (bool, error) {
	fields, err := runExplainRow(ctx, q, query, args)
	if err != nil {
		return false, err
	}
	access, key, extra := fields["type"], fields["key"], fields["extra"]
	if isEmptyExplain(access, key, extra) {
		return true, nil
	}
	if key == index && (access == "range" || access == "ref" || access == "const") && !hasExplainSortOrTemp(extra) {
		return false, nil
	}
	// On an empty (0-row) non-partitioned InnoDB table, MySQL 5.7 and 8.0 both
	// report type=index, rows=1 for the indexed scan even without FORCE INDEX.
	// Confirm emptiness directly before accepting; never admit type=index on a
	// non-empty table.
	if key == index && access == "index" && hasPossibleIndex(fields["possible_keys"], index) && !hasExplainSortOrTemp(extra) {
		unforced, tableRef, ok := stripForceIndex(query)
		if !ok {
			return false, ErrStructure
		}
		confirm, err := runExplainRow(ctx, q, unforced, args)
		if err != nil {
			return false, err
		}
		cAccess, cKey, cExtra := confirm["type"], confirm["key"], confirm["extra"]
		if isEmptyExplain(cAccess, cKey, cExtra) {
			return true, nil
		}
		cRows := strings.TrimSpace(confirm["rows"])
		if cKey == index && cAccess == "index" && hasPossibleIndex(confirm["possible_keys"], index) &&
			!hasExplainSortOrTemp(cExtra) && (cRows == "0" || cRows == "1") {
			probe := "SELECT 1 FROM " + tableRef + " LIMIT 1"
			if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
				if time.Until(deadline) < time.Millisecond {
					return false, ErrStructure
				}
				ms := max(int64(1), min(time.Until(deadline).Milliseconds(), int64(4294967295)))
				probe = fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ 1 FROM %s LIMIT 1", ms, tableRef)
			}
			var one int
			err = q.QueryRowContext(ctx, probe).Scan(&one)
			if errors.Is(err, sql.ErrNoRows) && ctx.Err() == nil {
				return true, nil
			}
		}
	}
	return false, ErrStructure
}

func mysqlTuple(n int) string { return "(?" + strings.Repeat(",?", n-1) + ")" }

func (p Plan) pageSelect(after *Cursor, limit int) (string, []any, error) {
	if limit < 1 || len(p.PK) < 1 || len(p.PK) > 8 || len(p.PK) == 1 && strings.EqualFold(p.PK[0].Name, p.Time.Name) {
		return "", nil, ErrCandidate
	}
	clause, args, err := p.mysqlPredicate()
	if err != nil {
		return "", nil, err
	}
	if after != nil {
		if err := validateCursor(p, *after); err != nil {
			return "", nil, err
		}
	}
	ts := quoted(p.Spec.TimeColumn)
	pk := quoted(p.PK[0].Name)
	indexHint := quoted(p.Index)
	projection, order := pk+", "+ts, ts+", "+pk
	if len(p.PK) == 1 {
		if after != nil {
			key, _ := mysqlPageKey(p.PK[0], after.Key[0])
			t := p.mysqlAfter(*after)
			clause += " AND (" + ts + " > ? OR (" + ts + " = ? AND " + pk + " > ?))"
			args = append(args, t, t, key)
		}
	} else {
		projection, order = ts, ts
		names := make([]string, len(p.PK))
		for i, col := range p.PK {
			names[i] = col.Name
			if col.Name != p.Time.Name {
				projection += ", " + quoted(col.Name)
			}
		}
		suffix := mysqlOrderSuffix(names, p.Time.Name, p.Prefix)
		// With a key equality prefix, MySQL 5.7 needs the key index visible to
		// recognize its constant key parts and avoid a filesort. EXPLAIN
		// must still prove that the selected time index is actually used.
		keyIdx := p.Spec.keyIndex()
		if p.Index != keyIdx && slices.ContainsFunc(p.Prefix, func(v string) bool {
			return slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, v) })
		}) {
			indexHint += ", " + quoted(keyIdx)
		}
		if after != nil {
			// MySQL 5.7 may scan the entire index for a row comparison
			// alone. Expose the implied inclusive range to the optimizer.
			clause += " AND " + ts + " >= ?"
			args = append(args, p.mysqlAfter(*after), p.mysqlAfter(*after))
		}
		for _, name := range suffix {
			order += ", " + quoted(name)
			if after != nil {
				i := slices.Index(names, name)
				key, _ := mysqlPageKey(p.PK[i], after.Key[i])
				args = append(args, key)
			}
		}
		if after != nil {
			clause += " AND (" + order + ") > " + mysqlTuple(1+len(suffix))
		}
	}
	query := "SELECT " + projection + " FROM " + pageTable(p) + " FORCE INDEX (" + indexHint + ") WHERE " + clause + " ORDER BY " + order + " LIMIT ?"
	return query, append(args, limit), nil
}

func readPage(ctx context.Context, q mysqlQuery, p Plan, after *Cursor, limit int) ([]Cursor, error) {
	query, args, err := p.pageSelect(after, limit)
	if err != nil {
		return nil, err
	}
	empty, err := explainPage(ctx, q, p.Index, query, args)
	if err != nil || empty {
		return nil, err
	}
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, ErrCandidate
	}
	defer rows.Close()
	page := make([]Cursor, 0, limit)
	seen := make(map[string]bool, limit)
	prev := after
	for rows.Next() {
		keys := make([][]byte, len(p.PK))
		var stamp any
		dest := []any{&stamp}
		if len(p.PK) == 1 {
			dest = []any{&keys[0], &stamp}
		} else {
			for i, col := range p.PK {
				if col.Name != p.Time.Name {
					dest = append(dest, &keys[i])
				}
			}
		}
		if len(page) == limit || rows.Scan(dest...) != nil {
			return nil, ErrCandidate
		}
		c, err := p.mysqlCandidate(keys, stamp)
		if err != nil {
			return nil, err
		}
		hash, err := planHash(c.Key)
		if err != nil || seen[hash] || prev != nil && !p.pageAdvances(*prev, c) {
			return nil, ErrCandidate
		}
		seen[hash] = true
		page = append(page, c)
		prev = &page[len(page)-1]
	}
	if rows.Err() != nil || rows.Close() != nil {
		return nil, ErrCandidate
	}
	return page, nil
}

// Acquire metadata lock before revalidating the key definition. A dropped
// unique key must never turn the subsequent point lookup into a broad lock.
func pinPage(ctx context.Context, tx *sql.Tx, p Plan) error {
	rows, err := tx.QueryContext(ctx, "SELECT "+quoted(p.PK[0].Name)+" FROM "+pageTable(p)+" LIMIT 0 FOR UPDATE")
	if err != nil || rows.Close() != nil {
		return ErrStructure
	}
	return nil
}

func (p Plan) keyList() string {
	cols := make([]string, len(p.PK))
	for i, col := range p.PK {
		cols[i] = quoted(col.Name)
	}
	return strings.Join(cols, ",")
}

func pageKeys(p Plan, page []Cursor) (string, []any, error) {
	n := len(p.PK)
	if n < 1 || n > 8 || len(page) == 0 || len(page) > 40000/n {
		return "", nil, ErrCandidate
	}
	args := make([]any, 0, len(page)*n+1)
	for _, c := range page {
		if err := validateCursor(p, c); err != nil {
			return "", nil, err
		}
		for i, col := range p.PK {
			if col.Name == p.Time.Name {
				args = append(args, string(c.Key[i]))
				continue
			}
			k, _ := mysqlPageKey(col, c.Key[i])
			args = append(args, k)
		}
	}
	if n == 1 {
		return p.keyList() + " IN " + mysqlTuple(len(page)), args, nil
	}
	tuple := mysqlTuple(n)
	return "(" + p.keyList() + ") IN (" + tuple + strings.Repeat(","+tuple, len(page)-1) + ")", args, nil
}

func lockPage(ctx context.Context, tx *sql.Tx, p Plan, page []Cursor) error {
	_, _, err := lockPageWithDiag(ctx, tx, p, page, time.Now())
	return err
}

func lockPageWithDiag(ctx context.Context, tx *sql.Tx, p Plan, page []Cursor, txStart time.Time) (BatchDiagnostic, uint16, error) {
	clause, keys, err := pageKeys(p, page)
	if err != nil {
		return BatchDiagnostic{}, 0, err
	}
	expected := make(map[string]bool, len(page))
	for _, c := range page {
		hash, err := planHash(c.Key)
		if err != nil {
			return BatchDiagnostic{}, 0, ErrCandidate
		}
		expected[hash] = true
	}
	if len(expected) != len(page) {
		return BatchDiagnostic{}, 0, ErrCandidate
	}
	started := time.Now()
	before := started.Sub(txStart)
	query := "SELECT " + p.keyList() + " FROM " + pageTable(p) + " FORCE INDEX (" + quoted(p.Spec.keyIndex()) + ") WHERE " + clause + " LIMIT ? FOR UPDATE"
	rows, err := tx.QueryContext(ctx, query, append(keys, len(page)+1)...)
	if err != nil {
		return classifyBatchDiagnostic("lock", err, ctx, false, before, time.Since(started)), directServerErrorNumber(err), ErrStructure
	}
	defer rows.Close()
	for rows.Next() {
		rowKey := make([][]byte, len(p.PK))
		dest := make([]any, len(p.PK))
		var stamp any
		clock := -1
		for i, col := range p.PK {
			dest[i] = &rowKey[i]
			if col.Name == p.Time.Name {
				clock = i
				dest[i] = &stamp
			}
		}
		if rows.Scan(dest...) != nil {
			return BatchDiagnostic{Phase: "lock", Kind: "structure", Before: before, Elapsed: time.Since(started)}, 0, ErrStructure
		}
		if clock >= 0 {
			t, err := p.readClock(stamp)
			if err != nil {
				return BatchDiagnostic{Phase: "lock", Kind: "structure", Before: before, Elapsed: time.Since(started)}, 0, ErrStructure
			}
			rowKey[clock] = []byte(p.clockLiteral(t))
		}
		hash, err := planHash(rowKey)
		if err != nil || !expected[hash] {
			return BatchDiagnostic{Phase: "lock", Kind: "structure", Before: before, Elapsed: time.Since(started)}, 0, ErrStructure
		}
		delete(expected, hash)
	}
	// Concurrent removals are allowed. The caller accounts for actual effects.
	if err := rows.Err(); err != nil {
		return classifyBatchDiagnostic("lock", err, ctx, false, before, time.Since(started)), directServerErrorNumber(err), ErrStructure
	}
	if err := rows.Close(); err != nil {
		return classifyBatchDiagnostic("lock", err, ctx, false, before, time.Since(started)), directServerErrorNumber(err), ErrStructure
	}
	return BatchDiagnostic{Phase: "lock", Before: before, Elapsed: time.Since(started)}, 0, nil
}

// Server-side start check covers requests delayed in transport. Round both
// bounds up to the first representable microsecond for the half-open window.
func pageWindowBound(t time.Time) string {
	return pageTime(t.Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond))
}

func deletePage(ctx context.Context, tx *sql.Tx, p Plan, page []Cursor, w Window) (int64, error) {
	n, _, _, err := deletePageWithDiag(ctx, tx, p, page, w, time.Now())
	return n, err
}

func deletePageWithDiag(ctx context.Context, tx *sql.Tx, p Plan, page []Cursor, w Window, txStart time.Time) (int64, BatchDiagnostic, uint16, error) {
	clause, args, err := p.mysqlPredicate()
	if err != nil {
		return 0, BatchDiagnostic{}, 0, err
	}
	in, keys, err := pageKeys(p, page)
	if err != nil {
		return 0, BatchDiagnostic{}, 0, err
	}
	query := "DELETE FROM " + pageTable(p) + " WHERE " + clause + " AND " + in

	args = append(args, keys...)
	if !w.Unlimited {
		if w.Start.IsZero() || !w.Start.Before(w.End) {
			return 0, BatchDiagnostic{}, 0, ErrWindow
		}
		query += " AND UTC_TIMESTAMP(6) >= ? AND UTC_TIMESTAMP(6) < ?"
		args = append(args, pageWindowBound(w.Start), pageWindowBound(w.End))
	}
	started := time.Now()
	before := started.Sub(txStart)
	result, err := tx.ExecContext(ctx, query+" LIMIT ?", append(args, len(page))...)
	elapsed := time.Since(started)
	if err != nil {
		return 0, classifyBatchDiagnostic("execute", err, ctx, true, before, elapsed), directServerErrorNumber(err), ErrWrite
	}
	n, err := result.RowsAffected()
	if err != nil || n < 0 || n > int64(len(page)) {
		return 0, BatchDiagnostic{Phase: "execute", Kind: "rows_affected", Registered: true, Before: before, Elapsed: elapsed}, 0, ErrWrite
	}
	return n, BatchDiagnostic{Phase: "execute", Registered: true, Before: before, Elapsed: elapsed}, 0, nil
}
