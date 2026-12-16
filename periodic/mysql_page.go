package periodic

import (
	"bytes"
	"context"
	"database/sql"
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
	if len(key) == 0 {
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
	if len(key) > pk.MaxBytes {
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
	if len(p.PK) != 1 || len(c.Key) != 1 || p.Time.Precision < 0 || p.Time.Precision > 6 {
		return ErrCursor
	}
	if p.Spec.Target.unixClock() {
		if _, err := p.unixCursor(c); err != nil {
			return err
		}
		_, err := pageKey(p.PK[0], c.Key[0])
		return err
	}
	if c.TimeRule != "" || c.UnixTime != "" {
		return ErrCursor
	}
	_, offset := c.TimeUTC.Zone()
	unit := [...]int{1e9, 1e8, 1e7, 1e6, 1e5, 1e4, 1e3}
	if offset != 0 || c.TimeUTC.Year() < 1000 || c.TimeUTC.Year() > 9999 || c.TimeUTC.Nanosecond()%unit[p.Time.Precision] != 0 || !c.TimeUTC.Before(p.Spec.CutoffUTC) {
		return ErrCursor
	}
	_, err := pageKey(p.PK[0], c.Key[0])
	return err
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
	a, _ := pageKey(pk, prev.Key[0])
	b, _ := pageKey(pk, next.Key[0])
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

// Verify the actual candidate SQL including any resume predicate. A valid
// catalog index alone cannot rule out optimizer filesort or an index scan.
func explainPage(ctx context.Context, q mysqlQuery, index, query string, args []any) (bool, error) {
	rows, err := q.QueryContext(ctx, "EXPLAIN "+query, args...)
	if err != nil {
		return false, ErrStructure
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil || !rows.Next() {
		return false, ErrStructure
	}
	values := make([]sql.NullString, len(names))
	dest := make([]any, len(names))
	for i := range dest {
		dest[i] = &values[i]
	}
	if rows.Scan(dest...) != nil || rows.Next() || rows.Err() != nil || rows.Close() != nil {
		return false, ErrStructure
	}
	fields := map[string]string{}
	for i, name := range names {
		fields[strings.ToLower(name)] = values[i].String
	}
	access, hasType := fields["type"]
	key, hasKey := fields["key"]
	extra, hasExtra := fields["extra"]
	if !hasType || !hasKey || !hasExtra {
		return false, ErrStructure
	}
	if access == "" && key == "" {
		switch strings.ToLower(extra) {
		case "impossible where", "impossible where noticed after reading const tables", "no matching row in const table", "no matching rows after partition pruning":
			return true, nil
		}
	}
	if key != index || (access != "range" && access != "ref" && access != "const") || strings.Contains(strings.ToLower(extra), "filesort") || strings.Contains(strings.ToLower(extra), "temporary") {
		return false, ErrStructure
	}
	return false, nil
}

func readPage(ctx context.Context, q mysqlQuery, p Plan, after *Cursor, limit int) ([]Cursor, error) {
	if limit < 1 || len(p.PK) != 1 {
		return nil, ErrCandidate
	}
	pk, ts := quoted(p.PK[0].Name), quoted(p.Spec.TimeColumn)
	clause, args, err := p.mysqlPredicate()
	if err != nil {
		return nil, err
	}
	query := "SELECT " + pk + ", " + ts + " FROM " + pageTable(p) + " FORCE INDEX (" + quoted(p.Index) + ") WHERE " + clause

	if after != nil {
		if err := validateCursor(p, *after); err != nil {
			return nil, err
		}
		key, _ := pageKey(p.PK[0], after.Key[0])
		t := p.mysqlAfter(*after)
		query += " AND (" + ts + " > ? OR (" + ts + " = ? AND " + pk + " > ?))"
		args = append(args, t, t, key)
	}
	query += " ORDER BY " + ts + ", " + pk + " LIMIT ?"
	args = append(args, limit)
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
		var key []byte
		var stamp any
		if len(page) == limit || rows.Scan(&key, &stamp) != nil || seen[string(key)] {
			return nil, ErrCandidate
		}
		c, err := p.mysqlCandidate(key, stamp)
		if err != nil {
			return nil, err
		}
		if prev != nil && !pageAdvances(p.PK[0], *prev, c) {
			return nil, ErrCandidate
		}
		seen[string(key)] = true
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

func pageKeys(p Plan, page []Cursor) (string, []any, error) {
	if len(page) == 0 {
		return "", nil, ErrCandidate
	}
	args := make([]any, 0, len(page)+1)
	for _, c := range page {
		if err := validateCursor(p, c); err != nil {
			return "", nil, err
		}
		k, _ := pageKey(p.PK[0], c.Key[0])
		args = append(args, k)
	}
	return quoted(p.PK[0].Name) + " IN (?" + strings.Repeat(",?", len(page)-1) + ")", args, nil
}

func lockPage(ctx context.Context, tx *sql.Tx, p Plan, page []Cursor) error {
	clause, keys, err := pageKeys(p, page)
	if err != nil {
		return err
	}
	expected := make(map[string]bool, len(page))
	for _, c := range page {
		expected[string(c.Key[0])] = true
	}
	if len(expected) != len(page) {
		return ErrCandidate
	}
	query := "SELECT " + quoted(p.PK[0].Name) + " FROM " + pageTable(p) + " FORCE INDEX (`PRIMARY`) WHERE " + clause + " LIMIT ? FOR UPDATE"
	rows, err := tx.QueryContext(ctx, query, append(keys, len(page)+1)...)
	if err != nil {
		return ErrStructure
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if rows.Scan(&key) != nil || !expected[key] {
			return ErrStructure
		}
		delete(expected, key)
	}
	// Concurrent removals are allowed. The caller accounts for actual effects.
	if rows.Err() != nil || rows.Close() != nil {
		return ErrStructure
	}
	return nil
}

// Server-side start check covers requests delayed in transport. Round both
// bounds up to the first representable microsecond for the half-open window.
func pageWindowBound(t time.Time) string {
	return pageTime(t.Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond))
}

func deletePage(ctx context.Context, tx *sql.Tx, p Plan, page []Cursor, w Window) (int64, error) {
	clause, args, err := p.mysqlPredicate()
	if err != nil {
		return 0, err
	}
	in, keys, err := pageKeys(p, page)
	if err != nil {
		return 0, err
	}
	query := "DELETE FROM " + pageTable(p) + " WHERE " + clause + " AND " + in

	args = append(args, keys...)
	if !w.Unlimited {
		if w.Start.IsZero() || !w.Start.Before(w.End) {
			return 0, ErrWindow
		}
		query += " AND UTC_TIMESTAMP(6) >= ? AND UTC_TIMESTAMP(6) < ?"
		args = append(args, pageWindowBound(w.Start), pageWindowBound(w.End))
	}
	result, err := tx.ExecContext(ctx, query+" LIMIT ?", append(args, len(page))...)
	if err != nil {
		return 0, ErrWrite
	}
	n, err := result.RowsAffected()
	if err != nil || n < 0 || n > int64(len(page)) {
		return 0, ErrWrite
	}
	return n, nil
}
