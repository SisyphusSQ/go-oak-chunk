package periodic

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"time"
)

func partitionPageTable(p Plan, part string) string {
	return pageTable(p) + " PARTITION (" + quoted(part) + ")"
}

func validatePartitionCursor(p MySQLPartitionPlan, c Cursor) error {
	if c.Partition == "" || p.TableIDs[c.Partition] <= 0 {
		return ErrCursor
	}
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
			if len(p.PK) == 1 {
				return ErrCursor
			}
			if p.Spec.Target.unixClock() {
				if string(c.Key[i]) != c.UnixTime {
					return ErrCursor
				}
				if _, err := mysqlPageKey(col, c.Key[i]); err != nil {
					return err
				}
			} else if string(c.Key[i]) != p.clockLiteral(c.TimeUTC) {
				return ErrCursor
			}
		} else if _, err := mysqlPageKey(col, c.Key[i]); err != nil {
			return err
		}
	}
	return nil
}

func explainPartitionPage(ctx context.Context, q mysqlQuery, index, part, query string, args []any) (bool, error) {
	fields, err := runExplainRow(ctx, q, query, args)
	if err != nil {
		return false, err
	}
	parts, hasParts := fields["partitions"]
	if !hasParts {
		return false, ErrStructure
	}
	access, key, extra := fields["type"], fields["key"], fields["extra"]
	if isEmptyExplain(access, key, extra) {
		return true, nil
	}
	validAccess := access == "range" || access == "ref" || access == "const"
	if !validAccess && access == "index" {
		// On a RANGE/LIST partition where 100% of rows match the cutoff predicate,
		// MySQL downgrades an ordered LIMIT-bounded range scan to type=index while
		// still listing the proven time index in possible_keys.
		validAccess = hasPossibleIndex(fields["possible_keys"], index)
	}
	if key != index || !validAccess || hasExplainSortOrTemp(extra) {
		return false, ErrStructure
	}
	if parts == "" {
		// On MySQL 8.0, FORCE INDEX prevents the optimizer from reporting a
		// pruned RANGE partition as "no matching row in const table"; instead
		// it emits partitions=NULL with type=index and key=index. Re-run
		// EXPLAIN without FORCE INDEX and accept only a proven empty plan.
		unforced, _, ok := stripForceIndex(query)
		if !ok {
			return false, ErrStructure
		}
		confirm, err := runExplainRow(ctx, q, unforced, args)
		if err != nil {
			return false, err
		}
		if _, ok := confirm["partitions"]; !ok {
			return false, ErrStructure
		}
		if isEmptyExplain(confirm["type"], confirm["key"], confirm["extra"]) {
			return true, nil
		}
		return false, ErrStructure
	}
	if !strings.EqualFold(parts, part) {
		return false, ErrStructure
	}
	return false, nil
}

func (p MySQLPartitionPlan) partitionPageSelect(part string, after *Cursor, limit int) (string, []any, error) {
	if limit < 1 || part == "" || p.TableIDs[part] <= 0 || len(p.PK) < 1 || len(p.PK) > 8 ||
		len(p.PK) == 1 && strings.EqualFold(p.PK[0].Name, p.Time.Name) {
		return "", nil, ErrCandidate
	}
	clause, args, err := p.mysqlPredicate()
	if err != nil {
		return "", nil, err
	}
	if after != nil {
		if after.Partition != part {
			return "", nil, ErrCursor
		}
		if err := validatePartitionCursor(p, *after); err != nil {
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
		if p.Index != "PRIMARY" && slices.ContainsFunc(p.Prefix, func(v string) bool {
			return slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, v) })
		}) {
			indexHint += ", `PRIMARY`"
		}
		if after != nil {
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
	query := "SELECT " + projection + " FROM " + partitionPageTable(p.Plan, part) + " FORCE INDEX (" + indexHint + ") WHERE " + clause + " ORDER BY " + order + " LIMIT ?"
	return query, append(args, limit), nil
}

func (p MySQLPartitionPlan) partitionCandidate(part string, keys [][]byte, value any) (Cursor, error) {
	if len(keys) != len(p.PK) {
		return Cursor{}, ErrCandidate
	}
	c := Cursor{Partition: part, Key: keys}
	if p.Spec.Target.unixClock() {
		c.TimeRule = p.Spec.Target.TimeRule
		switch v := value.(type) {
		case []byte:
			c.UnixTime = string(v)
		case string:
			c.UnixTime = v
		case int64:
			c.UnixTime = strconv.FormatInt(v, 10)
		case uint64:
			c.UnixTime = strconv.FormatUint(v, 10)
		default:
			return Cursor{}, ErrCandidate
		}
		for i, col := range p.PK {
			if col.Name == p.Time.Name {
				c.Key[i] = []byte(c.UnixTime)
			}
		}
	} else {
		stamp, err := p.readClock(value)
		if err != nil {
			return Cursor{}, err
		}
		c.TimeUTC = stamp
		for i, col := range p.PK {
			if col.Name == p.Time.Name {
				c.Key[i] = []byte(p.clockLiteral(stamp))
			}
		}
	}
	if validatePartitionCursor(p, c) != nil {
		return Cursor{}, ErrCandidate
	}
	return c, nil
}

func readPartitionPage(ctx context.Context, q mysqlQuery, p MySQLPartitionPlan, part string, after *Cursor, limit int) ([]Cursor, error) {
	query, args, err := p.partitionPageSelect(part, after, limit)
	if err != nil {
		return nil, err
	}
	empty, err := explainPartitionPage(ctx, q, p.Index, part, query, args)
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
		c, err := p.partitionCandidate(part, keys, stamp)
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

func pinPartitionPage(ctx context.Context, tx *sql.Tx, p MySQLPartitionPlan, part string) error {
	rows, err := tx.QueryContext(ctx, "SELECT "+quoted(p.PK[0].Name)+" FROM "+partitionPageTable(p.Plan, part)+" LIMIT 0 FOR UPDATE")
	if err != nil || rows.Close() != nil {
		return ErrStructure
	}
	return nil
}

func partitionPageKeys(p MySQLPartitionPlan, part string, page []Cursor) (string, []any, error) {
	n := len(p.PK)
	if n < 1 || n > 8 || len(page) == 0 || len(page) > 40000/n {
		return "", nil, ErrCandidate
	}
	args := make([]any, 0, len(page)*n+1)
	for _, c := range page {
		if c.Partition != part || validatePartitionCursor(p, c) != nil {
			return "", nil, ErrCursor
		}
		for i, col := range p.PK {
			if col.Name == p.Time.Name && !p.Spec.Target.unixClock() {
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
	// On MySQL 8.0, prepared statements with a composite row-value IN
	// containing a DATETIME partition key silently return 0 rows on SELECT
	// FOR UPDATE and fail DELETE with ERROR 1292 (uninitialized memory).
	// Explicit OR conjunctions keep the same PRIMARY range plan safely.
	cols := make([]string, n)
	for i, col := range p.PK {
		cols[i] = quoted(col.Name) + "=?"
	}
	term := "(" + strings.Join(cols, " AND ") + ")"
	if len(page) == 1 {
		return term, args, nil
	}
	return "(" + term + strings.Repeat(" OR "+term, len(page)-1) + ")", args, nil
}

func lockPartitionPage(ctx context.Context, tx *sql.Tx, p MySQLPartitionPlan, part string, page []Cursor) error {
	_, _, err := lockPartitionPageWithDiag(ctx, tx, p, part, page, time.Now())
	return err
}

func lockPartitionPageWithDiag(ctx context.Context, tx *sql.Tx, p MySQLPartitionPlan, part string, page []Cursor, txStart time.Time) (BatchDiagnostic, uint16, error) {
	clause, keys, err := partitionPageKeys(p, part, page)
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
	query := "SELECT " + p.keyList() + " FROM " + partitionPageTable(p.Plan, part) + " FORCE INDEX (`PRIMARY`) WHERE " + clause + " LIMIT ? FOR UPDATE"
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
			if p.Spec.Target.unixClock() {
				switch v := stamp.(type) {
				case []byte:
					rowKey[clock] = v
				case string:
					rowKey[clock] = []byte(v)
				case int64:
					rowKey[clock] = []byte(strconv.FormatInt(v, 10))
				case uint64:
					rowKey[clock] = []byte(strconv.FormatUint(v, 10))
				default:
					return BatchDiagnostic{Phase: "lock", Kind: "structure", Before: before, Elapsed: time.Since(started)}, 0, ErrStructure
				}
			} else {
				t, err := p.readClock(stamp)
				if err != nil {
					return BatchDiagnostic{Phase: "lock", Kind: "structure", Before: before, Elapsed: time.Since(started)}, 0, ErrStructure
				}
				rowKey[clock] = []byte(p.clockLiteral(t))
			}
		}
		hash, err := planHash(rowKey)
		if err != nil || !expected[hash] {
			return BatchDiagnostic{Phase: "lock", Kind: "structure", Before: before, Elapsed: time.Since(started)}, 0, ErrStructure
		}
		delete(expected, hash)
	}
	if err := rows.Err(); err != nil {
		return classifyBatchDiagnostic("lock", err, ctx, false, before, time.Since(started)), directServerErrorNumber(err), ErrStructure
	}
	if err := rows.Close(); err != nil {
		return classifyBatchDiagnostic("lock", err, ctx, false, before, time.Since(started)), directServerErrorNumber(err), ErrStructure
	}
	return BatchDiagnostic{Phase: "lock", Before: before, Elapsed: time.Since(started)}, 0, nil
}

func deletePartitionPage(ctx context.Context, tx *sql.Tx, p MySQLPartitionPlan, part string, page []Cursor, w Window) (int64, error) {
	n, _, _, err := deletePartitionPageWithDiag(ctx, tx, p, part, page, w, time.Now())
	return n, err
}

func deletePartitionPageWithDiag(ctx context.Context, tx *sql.Tx, p MySQLPartitionPlan, part string, page []Cursor, w Window, txStart time.Time) (int64, BatchDiagnostic, uint16, error) {
	clause, args, err := p.mysqlPredicate()
	if err != nil {
		return 0, BatchDiagnostic{}, 0, err
	}
	in, keys, err := partitionPageKeys(p, part, page)
	if err != nil {
		return 0, BatchDiagnostic{}, 0, err
	}
	query := "DELETE FROM " + partitionPageTable(p.Plan, part) + " WHERE " + clause + " AND " + in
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
