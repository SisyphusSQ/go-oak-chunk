package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	planRelease = regexp.MustCompile(`^(5\.[67]|8\.0)\.([0-9]{1,3})(-[A-Za-z0-9][A-Za-z0-9._+~-]*)?$`)
	planInteger = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)
)

func quoted(name string) string { return "`" + strings.ReplaceAll(name, "`", "``") + "`" }

func planBaseType(sqlType string) string {
	t, _, _ := strings.Cut(strings.ToLower(sqlType), "(")
	t, _, _ = strings.Cut(t, " ")
	return t
}

func mysqlIntegerBits(sqlType string) int {
	switch planBaseType(sqlType) {
	case "tinyint":
		return 8
	case "smallint":
		return 16
	case "mediumint":
		return 24
	case "int":
		return 32
	case "bigint":
		return 64
	}
	return 0
}

// Only operators below are SQL tokens. Values, including the fixed UTC
// upper bound, always travel as parameters. Avoid the driver's local time zone.
func filterSQL(filters []Filter, timeColumn string) (string, []any, error) {
	return buildFilterSQL(filters, timeColumn, time.UTC)
}
func buildFilterSQL(filters []Filter, timeColumn string, zone *time.Location) (string, []any, error) {
	if len(filters) > 10 {
		return "", nil, ErrPlan
	}
	var out strings.Builder
	var args []any
	for _, f := range filters {
		if !sessionIdentifier.MatchString(f.Field) {
			return "", nil, ErrPlan
		}
		isTime := strings.EqualFold(f.Field, timeColumn)
		out.WriteString(" AND " + quoted(f.Field) + " " + f.Op)
		switch f.Op {
		case "IS NULL", "IS NOT NULL":
			if len(f.Values) != 0 || f.ValueType != "" {
				return "", nil, ErrPlan
			}
			continue
		case "IN":
			if len(f.Values) < 1 || len(f.Values) > 100 || isTime {
				return "", nil, ErrPlan
			}
			out.WriteString(" (?" + strings.Repeat(",?", len(f.Values)-1) + ")")
		case "=", "!=", "<", "<=", ">", ">=":
			if len(f.Values) != 1 {
				return "", nil, ErrPlan
			}
			out.WriteString(" ?")
		default:
			return "", nil, ErrPlan
		}
		for _, v := range f.Values {
			if len(v) > 256 || !utf8.ValidString(v) {
				return "", nil, ErrPlan
			}
			switch {
			case isTime:
				ts, err := time.Parse(time.RFC3339, v)
				if f.ValueType != "string" || f.Op != "<" || err != nil || ts.Year() < 1000 || ts.Format("2006-01-02T15:04:05Z") != v {
					return "", nil, ErrPlan
				}
				args = append(args, ts.In(zone).Format(time.DateTime))
			case f.ValueType == "string":
				args = append(args, v)
			case f.ValueType == "integer" && planInteger.MatchString(v):
				if n, err := strconv.ParseInt(v, 10, 64); err == nil {
					args = append(args, n)
				} else if u, err := strconv.ParseUint(v, 10, 64); err == nil {
					args = append(args, u)
				} else {
					return "", nil, ErrPlan
				}
			default:
				return "", nil, ErrPlan
			}
		}
	}
	return out.String(), args, nil
}

func validFilterColumn(f Filter, c Column, timeCol string) bool {
	if f.Op == "IS NULL" || f.Op == "IS NOT NULL" || strings.EqualFold(c.Name, timeCol) {
		return true
	}
	if f.ValueType == "integer" {
		bits := mysqlIntegerBits(c.SQLType)
		if bits == 0 {
			return false
		}
		unsigned := strings.Contains(strings.ToLower(c.SQLType), " unsigned")
		for _, v := range f.Values {
			var err error
			if unsigned {
				_, err = strconv.ParseUint(v, 10, bits)
			} else {
				_, err = strconv.ParseInt(v, 10, bits)
			}
			if err != nil {
				return false
			}
		}
		return true
	}
	switch planBaseType(c.SQLType) {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set":
		return true
	}
	return false
}

func (s Spec) keyIndex() string {
	if s.KeyIndex == "" || strings.EqualFold(s.KeyIndex, "PRIMARY") {
		return "PRIMARY"
	}
	return s.KeyIndex
}

func (s Spec) usesUniqueKey() bool {
	return s.keyIndex() != "PRIMARY"
}

func validateSpec(spec Spec) error { return validateSpecFor(spec, MySQLTime) }
func validateSpecFor(spec Spec, strategy Strategy) error {
	_, off := spec.CutoffUTC.Zone()
	if spec.Strategy != strategy || !sessionIdentifier.MatchString(spec.TimeColumn) ||
		!sessionIdentifier.MatchString(spec.Target.Schema) || !sessionIdentifier.MatchString(spec.Target.Table) ||
		!utf8.ValidString(spec.Target.Resource) || !utf8.ValidString(spec.Target.ServerUUID) ||
		off != 0 || !spec.validFraction() || spec.CutoffUTC.Year() < 1000 || spec.CutoffUTC.Year() > 9999 {
		return ErrPlan
	}
	if spec.BoundedScan && (strategy != MySQLPrimary || spec.TiDBScan != nil) {
		return ErrPlan
	}
	if spec.KeyIndex != "" && !sessionIdentifier.MatchString(spec.KeyIndex) {
		return ErrPlan
	}
	if spec.usesUniqueKey() && strategy != MySQLTime && strategy != OBPartition {
		return ErrPlan
	}
	if spec.ForceIndex != "" && (!sessionIdentifier.MatchString(spec.ForceIndex) || strings.EqualFold(spec.ForceIndex, "PRIMARY") ||
		strategy != MySQLTime && strategy != MySQLPartition && strategy != OBTime && strategy != OBPartition) {
		return ErrPlan
	}
	if spec.Target.unixClock() {
		if strategy != MySQLTime && strategy != MySQLPrimary && strategy != MySQLPartition && strategy != OBPrimary && strategy != OBTime && strategy != OBPartition || spec.TiDBScan != nil || spec.unixCutoff() <= 0 {
			return ErrPlan
		}
		for _, f := range spec.Filters {
			if strings.EqualFold(f.Field, spec.TimeColumn) {
				return ErrPlan
			}
		}
	} else if spec.Target.temporalZone() == "" {
		return ErrPlan
	}
	_, _, err := filterSQL(spec.Filters, spec.TimeColumn)
	return err
}

// Plan borrows the caller's session and bounds both catalog inspection and
// sampling. An unavailable count is never permission to start a run.
func (MySQLEngine) Plan(ctx context.Context, conn *sql.Conn, spec Spec, count CountRequest) (Plan, error) {
	if ctx == nil || conn == nil || validateSpec(spec) != nil || count.Cap < 1 || count.Cap > 1000000 || count.Timeout <= 0 {
		return Plan{}, ErrPlan
	}
	op, cancel := context.WithTimeout(ctx, count.Timeout)
	defer cancel()
	session, err := inspectIdentity(op, conn, spec.Target)
	if err != nil {
		return Plan{}, err
	}
	spec.Target = session.Target
	p, err := inspectPlan(op, conn, spec)
	if err != nil {
		return Plan{}, err
	}
	if p.Spec.usesUniqueKey() || p.Spec.ForceIndex != "" {
		query, args, err := p.pageSelect(nil, 1)
		if err != nil {
			return Plan{}, err
		}
		if _, err := explainPage(op, conn, p.Index, query, args); err != nil {
			return Plan{}, sessionError(op, err)
		}
	}
	p.Count, err = boundedCount(op, conn, p, count.Cap)
	if err != nil {
		// Keep unavailable visible, but do not return an approvable digest.
		p.Digest = ""
		return p, errors.Join(ErrCount, op.Err())
	}
	return p, nil
}

func boundedCount(ctx context.Context, q mysqlQuery, p Plan, cap int64) (Count, error) {
	c := Count{State: "unavailable", At: time.Now().UTC()}
	where, args, err := p.mysqlPredicate()
	if err != nil {
		return c, ErrCount
	}
	inner := "SELECT 1 FROM " + pageTable(p) + " FORCE INDEX (" + quoted(p.Index) + ") WHERE " + where + " LIMIT ?"
	args = append(args, cap+1)
	empty, err := explainPage(ctx, q, p.Index, inner, args)
	if err != nil {
		return c, ErrCount
	}
	if empty {
		c.Rows = 0
		c.State = "exact"
		return c, nil
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) < time.Millisecond {
		return c, ErrCount
	}
	ms := max(int64(1), min(time.Until(deadline).Milliseconds(), int64(4294967295)))
	query := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ COUNT(*) FROM (%s) AS eligible", ms, inner)
	var n int64
	if err = q.QueryRowContext(ctx, query, args...).Scan(&n); err != nil || ctx.Err() != nil || n < 0 || n > cap+1 {
		return c, ErrCount
	}
	c.Rows = n
	c.State = "exact"
	if n > cap {
		c.State = "at_least"
	}
	return c, nil
}

// A partial catalog can hide child schemas and DELETE triggers. Table-local
// SELECT cannot establish global visibility of inbound references.
const planSafetyQuery = "SELECT " + planSafetyChecks

const planSafetyChecks = `EXISTS(SELECT 1 FROM information_schema.USER_PRIVILEGES
 WHERE BINARY GRANTEE=BINARY ? AND PRIVILEGE_TYPE='SELECT'),
 (EXISTS(SELECT 1 FROM information_schema.USER_PRIVILEGES
 WHERE BINARY GRANTEE=BINARY ? AND PRIVILEGE_TYPE='TRIGGER') OR
 EXISTS(SELECT 1 FROM information_schema.TABLE_PRIVILEGES WHERE BINARY GRANTEE=BINARY ?
 AND BINARY TABLE_SCHEMA=BINARY ? AND BINARY TABLE_NAME=BINARY ? AND PRIVILEGE_TYPE='TRIGGER')),
 EXISTS(SELECT 1 FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=?
 AND EVENT_OBJECT_TABLE=? AND EVENT_MANIPULATION='DELETE'),
 EXISTS(SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE REFERENCED_TABLE_NAME=?
 AND (UNIQUE_CONSTRAINT_SCHEMA=? OR UNIQUE_CONSTRAINT_SCHEMA IS NULL OR UNIQUE_CONSTRAINT_SCHEMA='')
 AND (DELETE_RULE IS NULL OR DELETE_RULE NOT IN ('RESTRICT','NO ACTION')))`

// Use the same product and release checks for physical identity and the
// catalog query. A MySQL protocol prefix alone cannot identify the server.
func mysqlRelease(version string) []string {
	product := strings.ToLower(version)
	if strings.Contains(product, "tidb") || strings.Contains(product, "oceanbase") || strings.Contains(product, "mariadb") {
		return nil
	}
	return planRelease.FindStringSubmatch(version)
}

// planSafety returns the expected number of index metadata fields. MySQL 8
// must supply IS_VISIBLE even if a proxy strips a versioned SQL comment.
func planSafety(ctx context.Context, q mysqlQuery, t Target) (int, error) {
	var version, account string
	var fk int
	if q.QueryRowContext(ctx, "SELECT VERSION(),CURRENT_USER(),@@session.foreign_key_checks").Scan(&version, &account, &fk) != nil || fk != 1 {
		return 0, ErrStructure
	}
	user, host, ok := strings.Cut(account, "@")
	if !ok || user == "" || host == "" || strings.ContainsAny(user+host, "'\x60\\\x00\r\n@") {
		return 0, ErrStructure
	}
	if fmt.Sprintf("%x", sha256.Sum256([]byte(account))) != t.AccountDigest {
		return 0, ErrIdentity
	}
	grantee := "'" + user + "'@'" + host + "'"
	release := mysqlRelease(version)
	if release == nil {
		return 0, ErrStructure
	}
	legacy := release[1] != "8.0"
	patch, _ := strconv.Atoi(release[2])
	if !legacy && patch >= 16 {
		var partial int
		if q.QueryRowContext(ctx, "SELECT @@global.partial_revokes").Scan(&partial) != nil || partial != 0 {
			return 0, ErrStructure
		}
	}
	var global, access, trigger, unsafe int
	if q.QueryRowContext(ctx, planSafetyQuery, grantee, grantee, grantee, t.Schema, t.Table, t.Schema, t.Table, t.Table, t.Schema).Scan(&global, &access, &trigger, &unsafe) != nil || global != 1 || access != 1 || trigger != 0 || unsafe != 0 {
		return 0, ErrStructure
	}
	if legacy {
		var warnings int
		if q.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&warnings) != nil || warnings != 0 {
			return 0, ErrStructure
		}
		return 6, nil
	}
	return 7, nil
}

// Bind both catalog lookups directly. On MySQL 5.7, merging this join can
// force a broad COLUMNS scan even with both predicates present. The maximum
// LIMIT keeps the derived table separate without hiding ambiguous matches.
const planColumnsQuery = `SELECT t.TABLE_TYPE,t.ENGINE,c.COLUMN_NAME,c.COLUMN_TYPE,
 COALESCE(c.COLLATION_NAME,''),COALESCE(c.CHARACTER_OCTET_LENGTH,0),
 c.DATETIME_PRECISION,c.IS_NULLABLE,c.EXTRA /*!50706 ,CAST(c.GENERATION_EXPRESSION AS BINARY) */
 FROM (SELECT TABLE_SCHEMA,TABLE_NAME,TABLE_TYPE,ENGINE FROM information_schema.TABLES
 WHERE TABLE_SCHEMA=? AND TABLE_NAME=? LIMIT 18446744073709551615) t
 JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME
 WHERE c.TABLE_SCHEMA=? AND c.TABLE_NAME=? AND (c.COLUMN_KEY='PRI' OR c.COLUMN_NAME IN (?`

type planColumn struct {
	Column
	Nullable, Extra string
	// Omission preserves the digest of every previously admissible plan.
	GenerationHash string `json:",omitempty"`
}

// Stored values are read only through a bound predicate. Never interpolate the
// expression into SQL. Rechecking the plan under the table pin also checks its
// expression, even if the name and type of the column did not change.
func (c *planColumn) bindGeneration(s Spec, expression []byte) bool {
	extra := strings.ToUpper(strings.Join(strings.Fields(c.Extra), " "))
	if !slices.Contains(strings.Fields(extra), "GENERATED") {
		return len(expression) == 0
	}
	if extra != "STORED GENERATED" || s.Strategy != MySQLTime || s.usesUniqueKey() ||
		strings.EqualFold(c.Name, s.TimeColumn) || mysqlIntegerBits(c.SQLType) == 0 ||
		len(expression) == 0 || !utf8.Valid(expression) || strings.TrimSpace(string(expression)) == "" {
		return false
	}
	for _, f := range s.Filters {
		if strings.EqualFold(c.Name, f.Field) {
			c.GenerationHash = fmt.Sprintf("%x", sha256.Sum256(expression))
			return true
		}
	}
	return false
}

func planColumns(ctx context.Context, q mysqlQuery, s Spec) (map[string]planColumn, error) {
	return planColumnsFor(ctx, q, s, nil)
}

func planColumnsFor(ctx context.Context, q mysqlQuery, s Spec, extraCols []string) (map[string]planColumn, error) {
	args := []any{s.Target.Schema, s.Target.Table, s.Target.Schema, s.Target.Table, s.TimeColumn}
	for _, f := range s.Filters {
		args = append(args, f.Field)
	}
	for _, col := range extraCols {
		args = append(args, col)
	}
	rows, err := q.QueryContext(ctx, planColumnsQuery+strings.Repeat(",?", len(s.Filters)+len(extraCols))+"))", args...)
	if err != nil {
		return nil, ErrStructure
	}
	defer rows.Close()
	// MySQL 5.6 omits the versioned projection entirely.
	fields, err := rows.Columns()
	if err != nil || (len(fields) != 9 && len(fields) != 10) {
		return nil, ErrStructure
	}
	cols := make(map[string]planColumn)
	for rows.Next() {
		var kind, eng string
		var c planColumn
		var precision sql.NullInt64
		var expression []byte
		dest := []any{&kind, &eng, &c.Name, &c.SQLType, &c.Collation, &c.MaxBytes, &precision, &c.Nullable, &c.Extra}
		if len(fields) == 10 {
			dest = append(dest, &expression)
		}
		if rows.Scan(dest...) != nil ||
			kind != "BASE TABLE" || eng != "InnoDB" || !sessionIdentifier.MatchString(c.Name) ||
			c.SQLType == "" || !utf8.ValidString(c.SQLType) {
			return nil, ErrStructure
		}
		if !c.bindGeneration(s, expression) {
			// Optional covering prefixes may be generated. Exclude the
			// index. Mandatory filter columns are still checked below.
			if s.BoundedScan && slices.Contains(extraCols, c.Name) {
				continue
			}
			return nil, ErrStructure
		}
		name := strings.ToLower(c.Name)
		if _, seen := cols[name]; seen {
			return nil, ErrStructure
		}
		if strings.EqualFold(name, s.TimeColumn) {
			base := planBaseType(c.SQLType)
			if s.Target.unixClock() {
				if base != "bigint" {
					return nil, ErrStructure
				}
			} else if base == "date" {
				if precision.Valid && precision.Int64 != 0 {
					return nil, ErrStructure
				}
				c.Precision = 0
			} else if (base != "datetime" && base != "timestamp") || !precision.Valid || precision.Int64 < 0 || precision.Int64 > 6 {
				return nil, ErrStructure
			} else {
				c.Precision = int(precision.Int64)
			}
		}
		cols[name] = c
	}
	if rows.Err() != nil || cols[strings.ToLower(s.TimeColumn)].Name == "" {
		return nil, ErrStructure
	}
	for _, f := range s.Filters {
		c, found := cols[strings.ToLower(f.Field)]
		if !found || !validFilterColumn(f, c.Column, s.TimeColumn) {
			return nil, ErrStructure
		}
	}
	return cols, nil
}

const planIndexesQuery = `SELECT INDEX_NAME,SEQ_IN_INDEX,COLUMN_NAME,INDEX_TYPE,SUB_PART,COLLATION /*!80000 ,IS_VISIBLE */
 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY INDEX_NAME,SEQ_IN_INDEX`

const planUniqueIndexesQuery = `SELECT INDEX_NAME,SEQ_IN_INDEX,COLUMN_NAME,INDEX_TYPE,SUB_PART,COLLATION,NON_UNIQUE /*!80000 ,IS_VISIBLE */
 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY INDEX_NAME,SEQ_IN_INDEX`

func planIndexes(ctx context.Context, q mysqlQuery, t Target, fields int) (map[string][]string, error) {
	rows, err := q.QueryContext(ctx, planIndexesQuery, t.Schema, t.Table)
	if err != nil {
		return nil, ErrStructure
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil || len(names) != fields {
		return nil, ErrStructure
	}
	indexes := map[string][]string{}
	for rows.Next() {
		var name, kind string
		var seq int
		var col, dir sql.NullString
		var sub sql.NullInt64
		visible := "YES"
		dest := []any{&name, &seq, &col, &kind, &sub, &dir}
		if len(names) == 7 {
			dest = append(dest, &visible)
		}
		if rows.Scan(dest...) != nil {
			return nil, ErrStructure
		}
		prior, exists := indexes[name]
		if (exists && prior == nil) || seq != len(prior)+1 || !sessionIdentifier.MatchString(name) || kind != "BTREE" || visible != "YES" || sub.Valid || dir.String != "A" || !sessionIdentifier.MatchString(col.String) {
			indexes[name] = nil
			continue
		}
		indexes[name] = append(prior, col.String)
	}
	if rows.Err() != nil || len(indexes["PRIMARY"]) < 1 || len(indexes["PRIMARY"]) > 8 {
		return nil, ErrStructure
	}
	return indexes, nil
}

func planUniqueIndexes(ctx context.Context, q mysqlQuery, t Target, keyIndex string, fields int) (map[string][]string, error) {
	rows, err := q.QueryContext(ctx, planUniqueIndexesQuery, t.Schema, t.Table)
	if err != nil {
		return nil, ErrStructure
	}
	defer rows.Close()
	names, err := rows.Columns()
	if err != nil || len(names) != fields+1 {
		return nil, ErrStructure
	}
	indexes := map[string][]string{}
	notUnique := map[string]bool{}
	for rows.Next() {
		var name, kind string
		var seq, nonUnique int
		var col, dir sql.NullString
		var sub sql.NullInt64
		visible := "YES"
		dest := []any{&name, &seq, &col, &kind, &sub, &dir, &nonUnique}
		if len(names) == 8 {
			dest = append(dest, &visible)
		}
		if rows.Scan(dest...) != nil {
			return nil, ErrStructure
		}
		if nonUnique != 0 {
			notUnique[name] = true
		}
		prior, exists := indexes[name]
		if (exists && prior == nil) || seq != len(prior)+1 || !sessionIdentifier.MatchString(name) || kind != "BTREE" || visible != "YES" || sub.Valid || dir.String != "A" || !sessionIdentifier.MatchString(col.String) {
			indexes[name] = nil
			continue
		}
		indexes[name] = append(prior, col.String)
	}
	if rows.Err() != nil || notUnique[keyIndex] || len(indexes[keyIndex]) < 1 || len(indexes[keyIndex]) > 8 {
		return nil, ErrStructure
	}
	return indexes, nil
}

func planPK(c planColumn) bool {
	return planPKWithin(c, 512)
}

func planPKWithin(c planColumn, textLimit int) bool {
	if c.Nullable != "NO" {
		return false
	}
	if mysqlIntegerBits(c.SQLType) != 0 {
		return true
	}
	if c.MaxBytes < 1 {
		return false
	}
	switch planBaseType(c.SQLType) {
	case "binary", "varbinary":
		return c.MaxBytes <= 512
	case "varchar", "char":
		if c.MaxBytes > textLimit {
			return false
		}
		charset, _, ok := strings.Cut(c.Collation, "_")
		return ok && (charset == "utf8mb4" || charset == "utf8" || charset == "utf8mb3" || charset == "ascii")
	}
	return false
}

// A collation may make distinct byte strings equal in an index prefix.
// Only the columns used in the SQL continuation can break a time tie.
func mysqlOrderPart(name, clock string, prefix []string) bool {
	return !strings.EqualFold(name, clock) && !slices.ContainsFunc(prefix, func(v string) bool { return strings.EqualFold(v, name) })
}

func mysqlOrderSuffix(pk []string, clock string, prefix []string) []string {
	var suffix []string
	for _, name := range pk {
		if mysqlOrderPart(name, clock, prefix) {
			suffix = append(suffix, name)
		}
	}
	return suffix
}

func mysqlPlanKeys(s Spec, names []string, cols map[string]planColumn) ([]Column, error) {
	var keys []Column
	var size int
	seen := make(map[string]bool)
	for _, name := range names {
		lower := strings.ToLower(name)
		c, ok := cols[lower]
		if !ok || seen[lower] || c.Nullable != "NO" || c.GenerationHash != "" {
			return nil, ErrStructure
		}
		seen[lower] = true
		if strings.EqualFold(name, s.TimeColumn) {
			// planColumns already checked the temporal type and precision.
			if len(names) == 1 || s.Target.unixClock() {
				return nil, ErrStructure
			}
		} else if !planPK(c) {
			return nil, ErrStructure
		} else if mysqlIntegerBits(c.SQLType) == 0 {
			size += c.MaxBytes
			if size > 2048 {
				return nil, ErrStructure
			}
		}
		keys = append(keys, c.Column)
	}
	return keys, nil
}

// forcedIndexes narrows the candidates to the exact index named by
// Spec.ForceIndex. A missing name or an entry the catalog scan invalidated
// (invisible, non-BTREE, prefix or descending part) leaves no candidate.
func forcedIndexes(s Spec, indexes map[string][]string) map[string][]string {
	if s.ForceIndex == "" {
		return indexes
	}
	cols := indexes[s.ForceIndex]
	if len(cols) == 0 {
		return nil
	}
	return map[string][]string{s.ForceIndex: cols}
}

// forcedShape appends the explicit index binding only when requested, so an
// empty ForceIndex keeps every previous Shape byte-identical.
func forcedShape(s Spec, parts ...any) []any {
	if s.ForceIndex == "" {
		return parts
	}
	return append(parts, "force-index", s.ForceIndex)
}

// InnoDB appends the PK to a secondary index. A different intervening
// suffix destroys (time, PK) order and cannot use this keyset path.
func choosePlanIndex(s Spec, indexes map[string][]string, pk []string) (string, []string) {
	eq := map[string]bool{}
	for _, f := range s.Filters {
		if f.Op == "=" && len(f.Values) == 1 && f.Values[0] != "" {
			eq[strings.ToLower(f.Field)] = true
		}
	}
	var best string
	var prefix []string
	for name, cols := range indexes {
		for i, col := range cols {
			if strings.EqualFold(col, s.TimeColumn) {
				suffix := mysqlOrderSuffix(pk, col, cols[:i])
				explicit := cols[i+1:]
				if len(explicit) > len(suffix) || !slices.EqualFunc(explicit, suffix[:len(explicit)], strings.EqualFold) {
					break
				}
				if best == "" || i > len(prefix) || i == len(prefix) && name < best {
					best = name
					prefix = slices.Clone(cols[:i])
				}
				break
			}
			if !eq[strings.ToLower(col)] || len(pk) == 1 && strings.EqualFold(col, pk[0]) {
				break
			}
		}
	}
	return best, prefix
}

// encoding/json supplies deterministic escaping and key order for the
// restricted, validated fields here. Frame each component independently.
func planHash(parts ...any) (string, error) {
	h := sha256.New()
	for _, part := range parts {
		data, err := json.Marshal(part)
		if err != nil {
			return "", ErrPlan
		}
		fmt.Fprintf(h, "%d:", len(data))
		h.Write(data)
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func (p Plan) validMySQLClockRule() bool {
	if p.Spec.Target.TimeRule == BeijingCalendar && planBaseType(p.Time.SQLType) == "datetime" {
		return false
	}
	if p.dateClock() {
		if p.Spec.Target.TimeRule != "" && p.Spec.Target.TimeRule != BeijingCalendar {
			return false
		}
		for _, f := range p.Spec.Filters {
			if strings.EqualFold(f.Field, p.Spec.TimeColumn) {
				return false
			}
		}
	}
	return true
}

// inspectPlan runs against the same borrowed connection or locked transaction
// as the caller. Never trust caller-supplied index or column metadata.
func inspectPlan(ctx context.Context, q mysqlQuery, s Spec) (Plan, error) {
	if ctx == nil || q == nil || validateSpec(s) != nil {
		return Plan{}, ErrPlan
	}
	if strings.EqualFold(s.KeyIndex, "PRIMARY") {
		s.KeyIndex = ""
	}
	fields, err := planSafety(ctx, q, s.Target)
	if err != nil {
		return Plan{}, sessionError(ctx, err)
	}
	var cols map[string]planColumn
	var indexes map[string][]string
	keyIdx := s.keyIndex()
	if s.usesUniqueKey() {
		indexes, err = planUniqueIndexes(ctx, q, s.Target, keyIdx, fields)
		if err != nil {
			return Plan{}, sessionError(ctx, err)
		}
		cols, err = planColumnsFor(ctx, q, s, indexes[keyIdx])
		if err != nil {
			return Plan{}, sessionError(ctx, err)
		}
	} else {
		cols, err = planColumns(ctx, q, s)
		if err != nil {
			return Plan{}, sessionError(ctx, err)
		}
		indexes, err = planIndexes(ctx, q, s.Target, fields)
		if err != nil {
			return Plan{}, sessionError(ctx, err)
		}
	}
	pk, err := mysqlPlanKeys(s, indexes[keyIdx], cols)
	if err != nil {
		return Plan{}, err
	}
	index, prefix := choosePlanIndex(s, forcedIndexes(s, indexes), indexes[keyIdx])
	if index == "" || s.ForceIndex != "" && index != s.ForceIndex {
		return Plan{}, ErrStructure
	}
	s.CutoffUTC = s.CutoffUTC.UTC()
	s.Filters = append([]Filter(nil), s.Filters...)
	for i := range s.Filters {
		s.Filters[i].Values = append([]string(nil), s.Filters[i].Values...)
	}
	p := Plan{Spec: s, Version: s.mysqlVersion(), Time: cols[strings.ToLower(s.TimeColumn)].Column, PK: pk, Index: index, Prefix: prefix}
	if !p.validMySQLClockRule() {
		return Plan{}, ErrStructure
	}
	if s.usesUniqueKey() {
		p.Shape, err = planHash(forcedShape(s, p.Version, "InnoDB/base/no-delete-trigger/no-mutating-inbound", s.Target.TableID, cols, s.KeyIndex, p.PK, index, indexes[index])...)
	} else {
		var keyShape any = p.PK
		if len(p.PK) == 1 {
			keyShape = p.PK[0].Name
		}
		p.Shape, err = planHash(forcedShape(s, p.Version, "InnoDB/base/no-delete-trigger/no-mutating-inbound", s.Target.TableID, cols, keyShape, index, indexes[index])...)
	}
	if err != nil {
		return Plan{}, err
	}
	p.Digest, err = planHash(p.Version, s, p.Shape)
	if err != nil {
		return Plan{}, err
	}
	return p, nil
}
