package periodic

import (
	"bytes"
	"context"
	"database/sql"
	"slices"
	"strings"
	"time"
)

func tidbColumns(p Plan, suffix string) string {
	names := make([]string, len(p.PK))
	for i, c := range p.PK {
		names[i] = quoted(c.Name) + suffix
	}
	return strings.Join(names, ", ")
}
func tidbSource(p Plan) string {
	if p.Index == "PRIMARY" {
		return pageTable(p) + " FORCE INDEX (`PRIMARY`)"
	}
	return pageTable(p) + " USE INDEX ()"
}
func tidbTuple(p Plan, parts string) string {
	if len(p.PK) == 1 {
		return parts
	}
	return "(" + parts + ")"
}
func tidbBinds(p Plan) string { return tidbTuple(p, "?"+strings.Repeat(", ?", len(p.PK)-1)) }
func tidbValues(p Plan, key [][]byte) ([]any, error) {
	if len(key) != len(p.PK) || len(key) == 0 {
		return nil, ErrCursor
	}
	args := make([]any, len(key))
	for i, k := range key {
		if k == nil {
			return nil, ErrCursor
		}
		// Empty strings are legal components of clustered TiDB keys.
		if len(k) == 0 && mysqlIntegerBits(p.PK[i].SQLType) == 0 {
			args[i] = ""
			continue
		}
		v, err := pageKey(p.PK[i], k)
		if err != nil {
			return nil, err
		}
		args[i] = v
	}
	return args, nil
}
func tidbScan(row interface{ Scan(...any) error }, p Plan, extra ...any) (Cursor, error) {
	key := make([][]byte, len(p.PK))
	args := make([]any, len(key))
	for i := range key {
		args[i] = &key[i]
	}
	if err := row.Scan(append(args, extra...)...); err != nil {
		return Cursor{}, err
	}
	if _, err := tidbValues(p, key); err != nil {
		return Cursor{}, err
	}
	return Cursor{Key: key}, nil
}

// TiDB orders text keys by column collation. Only compare locally when the
// first differing field is a numeric component; tuple bounds remain in SQL.
func tidbCompare(p Plan, a, b [][]byte) (int, bool) {
	for i, col := range p.PK {
		if bytes.Equal(a[i], b[i]) {
			continue
		}
		if mysqlIntegerBits(col.SQLType) == 0 {
			return 0, false
		}
		x, _ := pageKey(col, a[i])
		y, _ := pageKey(col, b[i])
		switch v := x.(type) {
		case int64:
			if v < y.(int64) {
				return -1, true
			}
		case uint64:
			if v < y.(uint64) {
				return -1, true
			}
		}
		return 1, true
	}
	return 0, true
}

func tidbTimePredicate(p Plan) (string, any) {
	col := quoted(p.Time.Name)
	if p.Spec.Target.unixClock() {
		return col + " > 0 AND " + col + " < ?", p.Spec.unixCutoff()
	}
	return col + " < ?", tidbCutoff(p)
}

// For ISO dates walk physical handles, even when none of the scanned rows
// qualify. Validate dates again under lock before admitting any DELETE.
func tidbSelect(p TiDBPlan, after *Cursor, limit int64, count, withDate bool) (string, []any, error) {
	base := p.Plan
	high, err := tidbValues(base, p.HighKey)
	if err != nil {
		return "", nil, err
	}
	cols := tidbColumns(base, "")
	key, marks := tidbTuple(base, cols), tidbBinds(base)
	selectCols := base.Spec.TiDBScan.primaryReadHint() + cols
	if withDate {
		selectCols += ", " + quoted(base.Time.Name)
	}
	if count {
		selectCols = "1"
	}
	query := "SELECT " + selectCols + " FROM " + tidbSource(base) + " WHERE " + key + " <= " + marks
	args := high
	if after != nil {
		k, err := tidbValues(base, after.Key)
		if err != nil {
			return "", nil, err
		}
		query += " AND " + key + " > " + marks
		args = append(args, k...)
	}
	if count || !tidbISO(base) {
		where, filters, err := p.boundFilters()
		if err != nil {
			return "", nil, err
		}
		pred, bound := tidbTimePredicate(base)
		query += " AND " + pred + where
		args = append(args, bound)
		args = append(args, filters...)
	}
	return query + " ORDER BY " + cols + " LIMIT ?", append(args, limit), nil
}

// A pushed-down scan must preserve handle order. Refuse top-N, sort,
// fanout, unrelated scans and plans lacking a limit.
func tidbExplain(ctx context.Context, q mysqlQuery, stmt string, args []any) bool {
	rows, err := q.QueryContext(ctx, "EXPLAIN "+stmt, args...)
	if err != nil {
		return false
	}
	defer rows.Close()
	cols, err := rows.Columns()
	id, info := slices.Index(cols, "id"), slices.Index(cols, "operator info")
	if err != nil || id < 0 || info < 0 {
		return false
	}
	dest := make([]any, len(cols))
	v := make([]sql.NullString, len(cols))
	for i := range v {
		dest[i] = &v[i]
	}
	limits, scans := 0, 0
	for n := 0; rows.Next(); n++ {
		if n >= 32 || rows.Scan(dest...) != nil {
			return false
		}
		name := strings.TrimLeft(v[id].String, " ┌├└─│")
		op, _, _ := strings.Cut(name, "_")
		switch op {
		case "Limit":
			limits++
		case "TableRangeScan", "TableFullScan":
			if !strings.Contains(v[info].String, "keep order:true") {
				return false
			}
			scans++
		case "TableReader", "Selection", "Projection":
		default:
			return false
		}
	}
	return rows.Err() == nil && rows.Close() == nil && limits > 0 && scans == 1
}

func (r *tidbRun) read(ctx context.Context, after *Cursor, limit int) (page []Cursor, err error) {
	defer func() {
		if err != nil {
			r.invalidateRuntimeCaches()
		}
	}()
	p := r.plan
	if r.limiter != nil && after == nil && (p.HighKey == nil || len(p.GroupColumns) > 0 && p.Count.State == "exact" && p.Count.Rows == 0) {
		// A controller can hold a prepared runner before calling Run.
		// Revalidate identity and shape before relying on a preview alone.
		op, cancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
		defer cancel()
		_, err = r.engine.recheck(op, r.conn, r.req.Writer, p)
		return nil, err
	}
	if p.HighKey == nil || after != nil && slices.EqualFunc(after.Key, p.HighKey, bytes.Equal) {
		return nil, nil
	}
	r.scanOnly = false
	if len(p.GroupColumns) > 0 {
		return r.readGroup(ctx, after, limit)
	}
	if r.limiter == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.req.Remaining.Statement)
		defer cancel()
	}
	readLimit := limit
	if r.scanRows > 0 {
		readLimit = r.scanRows
		if r.dense {
			readLimit = min(limit, readLimit)
		}
	}
	stmt, args, err := tidbSelect(p, after, int64(readLimit), false, r.scanRows > 0)
	if err != nil {
		return nil, err
	}
	explainKey := tidbExplainKey{
		stmt:   stmt,
		limit:  readLimit,
		shape:  p.Shape,
		index:  p.Index,
		digest: p.Digest,
		mode:   tidbOrderForward,
	}
	if !r.explainCache.matches(explainKey) {
		if err = r.limiter.do(ctx, true, func(op context.Context) (int, error) {
			if !tidbExplain(op, r.conn, stmt, args) {
				return 0, sessionError(op, ErrCandidate)
			}
			return 0, nil
		}); err != nil {
			return nil, err
		}
		r.explainCache.store(explainKey)
	}
	err = r.limiter.do(ctx, false, func(op context.Context) (int, error) {
		n := 0
		var readErr error
		page, readErr = r.readHandles(op, stmt, args, after, readLimit, limit, &n)
		return n, readErr
	})
	return page, err
}

func (r *tidbRun) readHandles(op context.Context, stmt string, args []any, after *Cursor, readLimit, limit int, n *int) ([]Cursor, error) {
	p := r.plan
	rows, err := r.conn.QueryContext(op, stmt, args...)
	if err != nil {
		return nil, sessionError(op, ErrCandidate)
	}
	defer rows.Close()
	var page []Cursor
	seen := map[string]bool{}
	prev := after
	for rows.Next() {
		var date sql.NullString
		var extra []any
		if r.scanRows > 0 {
			extra = []any{&date}
		}
		cur, err := tidbScan(rows, p.Plan, extra...)
		if err != nil || len(seen) >= readLimit {
			return nil, ErrCandidate
		}
		token, err := planHash(cur.Key)
		if err != nil || seen[token] {
			return nil, ErrCandidate
		}
		seen[token] = true
		*n = len(seen)
		if prev != nil {
			if cmp, ok := tidbCompare(p.Plan, prev.Key, cur.Key); ok && cmp >= 0 {
				return nil, ErrCandidate
			}
		}
		if cmp, ok := tidbCompare(p.Plan, cur.Key, p.HighKey); ok && cmp > 0 {
			return nil, ErrCandidate
		}
		prev = &cur
		if r.scanRows > 0 {
			ok, err := tidbEligibleDate(date, p.Plan)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			// Advance only through the last admitted candidate. Any tail
			// belongs to the next read, even when the row budget expires.
			if len(page) == limit {
				continue
			}
		}
		page = append(page, cur)
	}
	if rows.Err() != nil || rows.Close() != nil || op.Err() != nil {
		return nil, sessionError(op, ErrCandidate)
	}
	// Avoid repeatedly fetching a large overlapping tail on dense ranges.
	r.dense = len(page) == limit
	if r.scanRows > 0 && len(page) == 0 && len(seen) > 0 {
		r.scanOnly = true
		return []Cursor{*prev}, nil
	}
	return page, nil
}

func tidbIn(p Plan, page []Cursor) (string, []any, error) {
	if len(page) == 0 {
		return "", nil, ErrCandidate
	}
	binds := tidbBinds(p)
	var args []any
	for _, c := range page {
		key, err := tidbValues(p, c.Key)
		if err != nil {
			return "", nil, err
		}
		args = append(args, key...)
	}
	return tidbTuple(p, tidbColumns(p, "")) + " IN (" + binds + strings.Repeat(", "+binds, len(page)-1) + ")", args, nil
}

type tidbScope struct {
	clause string
	args   []any
}

func (p TiDBPlan) lockScope(page []Cursor) ([]Cursor, tidbScope, error) {
	if len(p.GroupColumns) == 0 {
		return page, tidbScope{}, nil
	}
	keys := make([]Cursor, len(page))
	var group sql.NullString
	for i, c := range page {
		pos, err := p.decodePosition(c)
		if err != nil || pos.id == nil || i > 0 && pos.fields[0] != group {
			return nil, tidbScope{}, ErrCandidate
		}
		group = pos.fields[0]
		keys[i].Key = [][]byte{pos.id}
	}
	if p.UsesDateIndex() {
		// The date is re-evaluated on the locked PRIMARY row. There is
		// no independently mutable grouping column in this plan.
		return keys, tidbScope{}, nil
	}
	pred, args := groupComparison(p.Prefix[0], group, false)
	return keys, tidbScope{" AND " + pred, args}, nil
}

// TiDB can reuse the preceding hidden handle for a single-key read
// or delete. Decide independently for each statement: after a locked
// date check a multi-key page can have only one eligible handle.
func tidbHandleHint(p Plan, n int) string {
	if p.Index == "_tidb_rowid" && n == 1 {
		return "/*+ IGNORE_PLAN_CACHE() */ "
	}
	return ""
}

func tidbLock(ctx context.Context, tx *sql.Tx, p Plan, page []Cursor, scope tidbScope) ([]Cursor, error) {
	eligible, _, _, err := tidbLockWithDiag(ctx, tx, p, page, scope, time.Now())
	return eligible, err
}

func tidbLockWithDiag(ctx context.Context, tx *sql.Tx, p Plan, page []Cursor, scope tidbScope, txStart time.Time) ([]Cursor, BatchDiagnostic, uint16, error) {
	in, args, err := tidbIn(p, page)
	if err != nil {
		return nil, BatchDiagnostic{}, 0, err
	}
	cols := tidbHandleHint(p, len(page)) + tidbColumns(p, "")
	iso := tidbISO(p)
	if iso {
		cols += ", " + quoted(p.Time.Name)
	}
	table := pageTable(p)
	if p.Spec.TiDBScan != nil {
		table += " FORCE INDEX (`PRIMARY`)"
		clause, filters, err := p.boundFilters()
		if err != nil {
			return nil, BatchDiagnostic{}, 0, err
		}
		in += clause + scope.clause
		args = append(args, filters...)
		args = append(args, scope.args...)
	}
	started := time.Now()
	before := started.Sub(txStart)
	rows, err := tx.QueryContext(ctx, "SELECT "+cols+" FROM "+table+" WHERE "+in+" LIMIT ? FOR UPDATE", append(args, len(page)+1)...)
	if err != nil {
		return nil, classifyBatchDiagnostic("lock", err, ctx, false, before, time.Since(started)), directServerErrorNumber(err), sessionError(ctx, ErrCandidate)
	}
	defer rows.Close()
	expected := map[string]bool{}
	for _, c := range page {
		k, _ := planHash(c.Key)
		expected[k] = true
	}
	var eligible []Cursor
	for rows.Next() {
		var extra []any
		var date sql.NullString
		if iso {
			extra = []any{&date}
		}
		cur, err := tidbScan(rows, p, extra...)
		if err != nil {
			return nil, BatchDiagnostic{Phase: "lock", Kind: "candidate", Before: before, Elapsed: time.Since(started)}, 0, ErrCandidate
		}
		token, _ := planHash(cur.Key)
		if !expected[token] {
			return nil, BatchDiagnostic{Phase: "lock", Kind: "candidate", Before: before, Elapsed: time.Since(started)}, 0, ErrCandidate
		}
		delete(expected, token)
		if iso {
			ok, err := tidbEligibleDate(date, p)
			if err != nil {
				return nil, BatchDiagnostic{Phase: "lock", Kind: "candidate", Before: before, Elapsed: time.Since(started)}, 0, err
			}
			if !ok {
				continue
			}
		}
		eligible = append(eligible, cur)
	}
	if err := rows.Err(); err != nil {
		return nil, classifyBatchDiagnostic("lock", err, ctx, false, before, time.Since(started)), directServerErrorNumber(err), sessionError(ctx, ErrCandidate)
	}
	if err := rows.Close(); err != nil {
		return nil, classifyBatchDiagnostic("lock", err, ctx, false, before, time.Since(started)), directServerErrorNumber(err), sessionError(ctx, ErrCandidate)
	}
	return eligible, BatchDiagnostic{Phase: "lock", Before: before, Elapsed: time.Since(started)}, 0, nil
}

func tidbDelete(ctx context.Context, tx *sql.Tx, p Plan, eligible []Cursor, w Window, scope tidbScope) (int64, error) {
	n, _, _, err := tidbDeleteWithDiag(ctx, tx, p, eligible, w, scope, time.Now())
	return n, err
}

func tidbDeleteWithDiag(ctx context.Context, tx *sql.Tx, p Plan, eligible []Cursor, w Window, scope tidbScope, txStart time.Time) (int64, BatchDiagnostic, uint16, error) {
	in, keys, err := tidbIn(p, eligible)
	if err != nil {
		return 0, BatchDiagnostic{}, 0, err
	}
	clause, filter, err := p.boundFilters()
	if err != nil {
		return 0, BatchDiagnostic{}, 0, err
	}
	pred, bound := tidbTimePredicate(p)
	stmt := "DELETE " + tidbHandleHint(p, len(eligible)) + "FROM " + pageTable(p) + " WHERE " + pred + clause + scope.clause + " AND " + in
	args := append([]any{bound}, filter...)
	args = append(args, scope.args...)
	args = append(args, keys...)
	if !w.Unlimited {
		stmt += " AND UTC_TIMESTAMP(6) >= ? AND UTC_TIMESTAMP(6) < ?"
		args = append(args, pageWindowBound(w.Start), pageWindowBound(w.End))
	}
	started := time.Now()
	before := started.Sub(txStart)
	res, err := tx.ExecContext(ctx, stmt+" LIMIT ?", append(args, len(eligible))...)
	elapsed := time.Since(started)
	if err != nil {
		return 0, classifyBatchDiagnostic("execute", err, ctx, true, before, elapsed), directServerErrorNumber(err), sessionError(ctx, ErrTiDBWrite)
	}
	affected, err := res.RowsAffected()
	if err != nil || affected < 0 || affected > int64(len(eligible)) {
		return 0, BatchDiagnostic{Phase: "execute", Kind: "rows_affected", Registered: true, Before: before, Elapsed: elapsed}, 0, ErrTiDBWrite
	}
	return affected, BatchDiagnostic{Phase: "execute", Registered: true, Before: before, Elapsed: elapsed}, 0, nil
}

func tidbEligibleDate(date sql.NullString, p Plan) (bool, error) {
	if !date.Valid {
		return false, nil
	}
	t, err := tidbParseISO(date.String)
	if err != nil {
		return false, err
	}
	return t.Before(p.dateBoundary()), nil
}
