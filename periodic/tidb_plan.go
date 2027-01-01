package periodic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

const tidbSafetySQL = "SELECT " + tidbSafetyExpressions
const tidbSafetyExpressions = `EXISTS(SELECT 1 FROM information_schema.USER_PRIVILEGES WHERE BINARY GRANTEE=BINARY ? AND PRIVILEGE_TYPE='SELECT'),
EXISTS(SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE REFERENCED_TABLE_NAME=?
 AND (UNIQUE_CONSTRAINT_SCHEMA=? OR UNIQUE_CONSTRAINT_SCHEMA IS NULL OR UNIQUE_CONSTRAINT_SCHEMA='')
 AND (DELETE_RULE IS NULL OR DELETE_RULE NOT IN ('RESTRICT','NO ACTION'))),
EXISTS(SELECT 1 FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=? AND EVENT_MANIPULATION='DELETE')`
const tidbColumnsSQL = `SELECT c.COLUMN_NAME,c.COLUMN_TYPE,COALESCE(c.COLLATION_NAME,''),COALESCE(c.CHARACTER_OCTET_LENGTH,0),COALESCE(c.DATETIME_PRECISION,0),c.EXTRA,c.IS_NULLABLE,s.SEQ_IN_INDEX,s.SUB_PART
 FROM information_schema.COLUMNS c LEFT JOIN information_schema.STATISTICS s
 ON c.TABLE_SCHEMA=s.TABLE_SCHEMA AND c.TABLE_NAME=s.TABLE_NAME AND c.COLUMN_NAME=s.COLUMN_NAME
 AND s.INDEX_NAME='PRIMARY' AND s.TABLE_SCHEMA=? AND s.TABLE_NAME=? AND ?=1
 WHERE c.TABLE_SCHEMA=? AND c.TABLE_NAME=? AND (s.SEQ_IN_INDEX IS NOT NULL OR c.COLUMN_NAME IN ('_tidb_rowid',?`

func tidbValidSpec(s Spec) bool {
	if s.Strategy != TiDBTuple || s.KeyIndex != "" || s.ForceIndex != "" || !sessionIdentifier.MatchString(s.TimeColumn) || !validBound(s.CutoffUTC) {
		return false
	}
	if s.Target.unixClock() {
		if s.TiDBScan != nil || !s.validFraction() || s.unixCutoff() <= 0 {
			return false
		}
		for _, f := range s.Filters {
			if strings.EqualFold(f.Field, s.TimeColumn) {
				return false
			}
		}
	} else if s.Target.temporalZone() == "" || !s.TiDBScan.valid() || s.CutoffUTC.Nanosecond() != 0 {
		return false
	}
	_, _, err := filterSQL(s.Filters, s.TimeColumn)
	return err == nil
}

func tidbISO(p Plan) bool {
	base := planBaseType(p.Time.SQLType)
	return base == "varchar" || base == "char"
}

func tidbCutoff(p Plan) string {
	if tidbISO(p) || planBaseType(p.Time.SQLType) == "date" {
		return p.dateBoundary().Format(time.DateOnly)
	}
	return p.wall(p.Spec.CutoffUTC)
}

func tidbValidTime(c Column, unix bool) bool {
	base := planBaseType(c.SQLType)
	if unix {
		return base == "bigint"
	}
	switch base {
	case "date":
		return c.Precision == 0
	case "datetime", "timestamp":
		return c.Precision >= 0 && c.Precision <= 6
	case "char", "varchar":
		_, size, _ := strings.Cut(c.SQLType, "(")
		n, err := strconv.Atoi(strings.TrimSuffix(size, ")"))
		return err == nil && n >= 10 && n <= 64 && (c.Collation == "binary" || strings.HasSuffix(c.Collation, "_bin"))
	}
	return false
}

func tidbParseISO(v string) (time.Time, error) {
	layout := time.DateOnly
	if len(v) > 10 {
		if v[10] != ' ' && v[10] != 'T' {
			return time.Time{}, ErrTiDBISODate
		}
		layout += v[10:11] + "15:04"
		switch {
		case len(v) == 16:
		case len(v) == 19:
			layout += ":05"
		case len(v) >= 21 && len(v) <= 26 && v[19] == '.':
			layout += ":05." + strings.Repeat("0", len(v)-20)
		default:
			return time.Time{}, ErrTiDBISODate
		}
	}
	t, err := time.Parse(layout, v)
	if err != nil || t.Year() < 1 || t.Format(layout) != v {
		return time.Time{}, ErrTiDBISODate
	}
	return t, nil
}

type tidbColumnRow struct {
	c      planColumn
	seq    sql.NullInt64
	prefix sql.NullInt64
}

func tidbBuildPlanShape(s Spec, t Target, kind string, colRows []tidbColumnRow) (Plan, error) {
	clustered := kind == "CLUSTERED"
	p := Plan{Spec: s, Index: "PRIMARY", Version: string(TiDBTuple)}
	cols := map[string]planColumn{}
	for _, r := range colRows {
		c := r.c
		if !sessionIdentifier.MatchString(c.Name) || c.SQLType == "" || slices.Contains(strings.Fields(strings.ToUpper(c.Extra)), "GENERATED") {
			return Plan{}, ErrStructure
		}
		name := strings.ToLower(c.Name)
		if _, duplicate := cols[name]; duplicate || name == "_tidb_rowid" {
			return Plan{}, ErrStructure
		}
		cols[name] = c
		if r.seq.Valid {
			if !clustered || r.prefix.Valid || r.seq.Int64 != int64(len(p.PK)+1) || c.Nullable != "NO" {
				return Plan{}, ErrStructure
			}
			if mysqlIntegerBits(c.SQLType) == 0 {
				base := planBaseType(c.SQLType)
				if (base != "varchar" && base != "char") || c.MaxBytes < 1 || c.MaxBytes > 3072 || c.Collation == "" {
					return Plan{}, ErrStructure
				}
			}
			p.PK = append(p.PK, c.Column)
		}
	}
	if !clustered {
		p.Index = "_tidb_rowid"
		p.PK = []Column{{Name: p.Index, SQLType: "bigint"}}
	}
	p.Time = cols[strings.ToLower(s.TimeColumn)].Column
	if p.Spec.Target.TimeRule == BeijingCalendar && planBaseType(p.Time.SQLType) == "datetime" {
		return Plan{}, ErrStructure
	}
	if len(p.PK) == 0 || len(p.PK) > 16 || !tidbValidTime(p.Time, p.Spec.Target.unixClock()) {
		return Plan{}, ErrStructure
	}
	for _, f := range s.Filters {
		c, ok := cols[strings.ToLower(f.Field)]
		if !ok || !validFilterColumn(f, c.Column, s.TimeColumn) || tidbISO(p) && strings.EqualFold(f.Field, s.TimeColumn) {
			return Plan{}, ErrStructure
		}
	}
	var err error
	p.Shape, err = planHash(p.Version, t.TableID, kind, cols, p.PK)
	return p, err
}

func (e TiDBEngine) shape(ctx context.Context, q mysqlQuery, s Spec, check tidbTableCheck) (Plan, error) {
	t := s.Target
	if t != check.target || t.TableID == "" || check.grantee == "" || (check.kind != "CLUSTERED" && check.kind != "NONCLUSTERED") {
		return Plan{}, ErrIdentity
	}
	kind := check.kind
	if !e.CompactChecks {
		id, pk, err := tidbPhysical(ctx, q, t, nil)
		if err != nil || id != t.TableID || pk != kind {
			return Plan{}, sessionError(ctx, ErrIdentity)
		}
	}
	var visible, fk, trigger int
	if check.date == nil && (q.QueryRowContext(ctx, tidbSafetySQL, check.grantee, t.Table, t.Schema, t.Schema, t.Table).Scan(&visible, &fk, &trigger) != nil || visible != 1 || fk != 0 || trigger != 0) {
		return Plan{}, sessionError(ctx, ErrStructure)
	}
	clustered := kind == "CLUSTERED"
	args := []any{t.Schema, t.Table, clustered, t.Schema, t.Table, s.TimeColumn}
	if s.TiDBScan != nil {
		cfg := *s.TiDBScan
		s.TiDBScan = &cfg
	}
	s.CutoffUTC = s.CutoffUTC.UTC()
	s.Filters = slices.Clone(s.Filters)
	for i, f := range s.Filters {
		args = append(args, f.Field)
		s.Filters[i].Values = slices.Clone(f.Values)
	}
	rows, err := q.QueryContext(ctx, tidbColumnsSQL+strings.Repeat(",?", len(s.Filters))+")) ORDER BY s.SEQ_IN_INDEX", args...)
	if err != nil {
		return Plan{}, sessionError(ctx, ErrStructure)
	}
	defer rows.Close()
	var colRows []tidbColumnRow
	for rows.Next() {
		var r tidbColumnRow
		if rows.Scan(&r.c.Name, &r.c.SQLType, &r.c.Collation, &r.c.MaxBytes, &r.c.Precision, &r.c.Extra, &r.c.Nullable, &r.seq, &r.prefix) != nil {
			return Plan{}, ErrStructure
		}
		colRows = append(colRows, r)
	}
	if rows.Err() != nil || rows.Close() != nil {
		return Plan{}, sessionError(ctx, ErrStructure)
	}
	return tidbBuildPlanShape(s, t, kind, colRows)
}

func (s *TiDBScan) primaryReadHint() string {
	return "/*+ MAX_EXECUTION_TIME(" + strconv.FormatInt(s.primaryReadBudget().Milliseconds(), 10) + ") */ "
}

func tidbSampleISO(ctx context.Context, q mysqlQuery, p Plan) (int, error) {
	n := 0
	col := quoted(p.Time.Name)
	order := ""
	if scan := p.Spec.TiDBScan; scan != nil && scan.SampleFromHigh {
		order = " DESC"
	}
	query := "SELECT " + p.Spec.TiDBScan.primaryReadHint() + col + " FROM (SELECT " + col + " FROM " + tidbSource(p) + " ORDER BY " + tidbColumns(p, order) + " LIMIT 8) AS sample WHERE " + col + " IS NOT NULL"
	rows, err := q.QueryContext(ctx, query)
	if err != nil {
		return n, sessionError(ctx, ErrStructure)
	}
	defer rows.Close()
	for ; rows.Next(); n++ {
		var value string
		if rows.Scan(&value) != nil || n >= 8 {
			return n, ErrStructure
		}
		if _, err := tidbParseISO(value); err != nil {
			return n, err
		}
	}
	if rows.Err() != nil || rows.Close() != nil {
		return n, sessionError(ctx, ErrStructure)
	}
	return n, nil
}

func tidbHigh(ctx context.Context, q mysqlQuery, base Plan, budget time.Duration) ([][]byte, error) {
	if budget == 0 {
		budget = 3 * time.Second
	}
	highSQL := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ ", budget.Milliseconds()) + tidbColumns(base, "") + " FROM " + tidbSource(base) + " ORDER BY " + tidbColumns(base, " DESC") + " LIMIT 1"
	high, err := tidbScan(q.QueryRowContext(ctx, highSQL), base)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, sessionError(ctx, ErrCandidate)
	}
	return high.Key, nil
}

// Plan samples ISO columns, freezes the upper handle and runs a bounded
// count. Never recalculate the upper handle when resuming an existing run.
func (e TiDBEngine) Plan(ctx context.Context, c *sql.Conn, s Spec, count CountRequest) (TiDBPlan, error) {
	return e.plan(ctx, c, s, count, TiDBPreview{})
}

// PlanWithISOPrefix limits ISO inspection by physical rows, never matches.
// An incomplete prefix is only a lower bound, including when it yields zero.
// The execution cursor always starts before the prefix.
func (e TiDBEngine) PlanWithISOPrefix(ctx context.Context, c *sql.Conn, s Spec, count CountRequest, rows int) (TiDBPlan, error) {
	if rows < 1 || rows > 5000 {
		return TiDBPlan{}, ErrBudget
	}
	return e.plan(ctx, c, s, count, TiDBPreview{PrefixRows: rows})
}

func singleISOHandle(p Plan) bool {
	return tidbISO(p) && p.Index == "PRIMARY" && len(p.PK) == 1 && mysqlIntegerBits(p.PK[0].SQLType) > 0 && !p.Spec.RequireFullBatch
}

func (e TiDBEngine) plan(ctx context.Context, c *sql.Conn, s Spec, count CountRequest, preview TiDBPreview) (TiDBPlan, error) {
	prefix := preview.PrefixRows
	if ctx == nil || c == nil || !tidbValidSpec(s) || count.Cap < 1 || count.Cap > 1_000_000_000 || count.Timeout <= 0 {
		return TiDBPlan{}, ErrPlan
	}
	op, cancel := context.WithTimeout(ctx, count.Timeout)
	defer cancel()
	session, check, err := e.identity(op, c, s.Target)
	if err != nil {
		return TiDBPlan{}, err
	}
	s.Target = session.Target
	base, err := e.shape(op, c, s, check)
	if err != nil {
		return TiDBPlan{}, err
	}
	verified, err := preview.verified(op, session.ConnectionID, base)
	if err != nil {
		return TiDBPlan{}, err
	}
	if base.Spec.TiDBScan != nil {
		preview.UnorderedGroupSetCount = preview.UnorderedGroupSetCount && check.groupSet
		return planTiDBScan(op, c, base, count, preview, verified)
	}
	p := TiDBPlan{Plan: base}
	p.Count = Count{At: time.Now().UTC(), State: "unavailable"}
	if err := preview.bounds(op, c, &p, nil, verified, ""); err != nil {
		return p, err
	}
	if p.HighKey != nil {
		if prefix > 0 && singleISOHandle(base) && len(s.Filters) == 0 {
			if err := countISOPrefix(op, c, &p, prefix, count.Cap, nil); err != nil {
				return p, err
			}
			p.Digest, err = planHash(p.Version, p.Spec, p.Shape, p.HighKey)
			return p, err
		}
		query, args, err := tidbSelect(p, nil, count.Cap+1, true, false)
		if err != nil || !tidbExplain(op, c, query, args) {
			return p, sessionError(op, ErrCount)
		}
		ms := max(int64(1), min(count.Timeout.Milliseconds(), int64(3000)))
		var n int64
		sqlCount := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ COUNT(*) FROM (%s) AS eligible", ms, query)
		if c.QueryRowContext(op, sqlCount, args...).Scan(&n) != nil || n < 0 || n > count.Cap+1 {
			return p, sessionError(op, ErrCount)
		}
		p.Count.Rows = n
	}
	if op.Err() != nil {
		return p, sessionError(op, ErrCount)
	}
	p.Count.State = "exact"
	if p.Count.Rows > count.Cap {
		p.Count.State = "at_least"
	}
	p.Digest, err = planHash(p.Version, p.Spec, p.Shape, p.HighKey)
	return p, err
}

// Query in handle order with no date predicate. LIMIT bounds returned rows
// even when every date is new. Keep the original plan deadline and EXPLAIN.
func countISOPrefix(ctx context.Context, c *sql.Conn, p *TiDBPlan, limit int, capRows int64, l *tidbLimiter) error {
	stmt, args, err := tidbSelect(*p, nil, int64(limit), false, true)
	if err != nil {
		return ErrCount
	}
	if len(p.Spec.Filters) > 0 {
		clause, filter, err := p.boundFilters()
		if err != nil {
			return err
		}
		// Evaluate filters as a projected flag to bound physical rows even
		// for sparse predicates. Preserve SQL collation and NULL semantics.
		stmt = strings.Replace(stmt, " FROM ", ", (TRUE"+clause+") FROM ", 1)
		args = append(filter, args...)
	}
	if err = l.do(ctx, true, func(op context.Context) (int, error) {
		if !tidbExplain(op, c, stmt, args) {
			return 0, sessionError(op, ErrCount)
		}
		return 0, nil
	}); err != nil {
		return err
	}
	return l.previewPrimary(ctx, func(op context.Context) (int, error) {
		return scanISOPrefix(op, c, p, limit, capRows, stmt, args)
	})
}

func scanISOPrefix(ctx context.Context, c *sql.Conn, p *TiDBPlan, limit int, capRows int64, stmt string, args []any) (int, error) {
	n := 0
	rows, err := c.QueryContext(ctx, stmt, args...)
	if err != nil {
		return n, sessionError(ctx, ErrCount)
	}
	defer rows.Close()
	var last [][]byte
	var matches int64
	for ; rows.Next(); n++ {
		var date sql.NullString
		matchesFilter := sql.NullBool{Valid: true, Bool: true}
		extra := []any{&date}
		if len(p.Spec.Filters) > 0 {
			extra = append(extra, &matchesFilter)
		}
		cur, err := tidbScan(rows, p.Plan, extra...)
		if err != nil || n >= limit {
			return n, ErrCount
		}
		if last != nil {
			if cmp, ok := tidbCompare(p.Plan, last, cur.Key); !ok || cmp >= 0 {
				return n, ErrCount
			}
		}
		if cmp, ok := tidbCompare(p.Plan, cur.Key, p.HighKey); !ok || cmp > 0 {
			return n, ErrCount
		}
		last = cur.Key
		eligible, err := tidbEligibleDate(date, p.Plan)
		if err != nil {
			return n, err
		}
		if eligible && matchesFilter.Valid && matchesFilter.Bool {
			matches++
		}
	}
	if rows.Err() != nil || rows.Close() != nil || ctx.Err() != nil {
		return n, sessionError(ctx, ErrCount)
	}
	p.Count.Rows = min(matches, capRows+1)
	p.Count.State = "at_least"
	if p.Spec.TiDBScan != nil && matches >= capRows {
		p.Count.Rows = capRows
		return n, nil
	}
	if last != nil && matches <= capRows {
		if cmp, ok := tidbCompare(p.Plan, last, p.HighKey); ok && cmp == 0 {
			p.Count.State = "exact"
		}
	}
	return n, nil
}
