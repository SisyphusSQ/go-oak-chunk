package periodic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const (
	obColumnsSQL = `SELECT c.COLUMN_NAME,c.COLUMN_TYPE,c.COLUMN_KEY,c.IS_NULLABLE,c.EXTRA,
COALESCE(c.COLLATION_NAME,''),COALESCE(c.CHARACTER_OCTET_LENGTH,0),COALESCE(c.DATETIME_PRECISION,0)
FROM information_schema.COLUMNS c JOIN information_schema.TABLES t
ON c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME
WHERE t.TABLE_SCHEMA=? AND t.TABLE_NAME=? AND t.TABLE_TYPE='BASE TABLE'
AND UPPER(t.ENGINE) IN ('OCEANBASE','INNODB') ORDER BY c.ORDINAL_POSITION`
	obPrimarySQL = `SELECT SEQ_IN_INDEX,COLUMN_NAME,SUB_PART,COLLATION FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' ORDER BY SEQ_IN_INDEX`
	obIndexSQL = `SELECT s.INDEX_NAME,s.SEQ_IN_INDEX,s.COLUMN_NAME,i.idx_id,
(s.COMMENT='VALID' AND s.IS_VISIBLE='YES' AND s.INDEX_TYPE='BTREE' AND s.COLLATION='A' AND s.SUB_PART IS NULL)
FROM information_schema.STATISTICS s
INNER JOIN oceanbase.DBA_PART_INDEXES p ON s.INDEX_NAME=p.INDEX_NAME AND s.TABLE_SCHEMA=p.OWNER AND s.TABLE_NAME=p.TABLE_NAME
INNER JOIN (SELECT INDEX_NAME,MIN(TABLE_ID) idx_id FROM oceanbase.DBA_OB_TABLE_LOCATIONS
WHERE DATABASE_NAME=? AND TABLE_TYPE='INDEX' AND DATA_TABLE_ID=? GROUP BY INDEX_NAME HAVING COUNT(DISTINCT TABLE_ID)=1) i ON i.INDEX_NAME=s.INDEX_NAME
WHERE s.TABLE_SCHEMA=? AND s.TABLE_NAME=? AND p.LOCALITY='LOCAL' ORDER BY s.INDEX_NAME,s.SEQ_IN_INDEX`
	obTabletsSQL = `SELECT p.PARTITION_NAME,p.PARTITION_METHOD,p.PARTITION_EXPRESSION,p.SUBPARTITION_NAME,
MIN(l.TABLET_ID),COUNT(DISTINCT l.TABLET_ID)
FROM information_schema.PARTITIONS p LEFT JOIN oceanbase.DBA_OB_TABLE_LOCATIONS l
ON p.TABLE_SCHEMA=l.DATABASE_NAME AND p.TABLE_NAME=l.TABLE_NAME AND p.PARTITION_NAME=l.PARTITION_NAME
AND l.TABLE_TYPE='USER TABLE' AND l.TABLE_ID=? WHERE p.TABLE_SCHEMA=? AND p.TABLE_NAME=?
GROUP BY p.PARTITION_NAME,p.PARTITION_METHOD,p.PARTITION_EXPRESSION,p.SUBPARTITION_NAME ORDER BY p.PARTITION_NAME`
)

func obSpec(s Spec) error {
	if s.Strategy != OBPrimary && s.Strategy != OBPartition {
		return ErrPlan
	}
	return validateSpecFor(s, s.Strategy)
}

func obCatalog(ctx context.Context, q mysqlQuery, s Spec) (OBPlan, error) {
	if err := obSpec(s); err != nil {
		return OBPlan{}, err
	}
	t := s.Target
	var account string
	if err := q.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&account); err != nil {
		return OBPlan{}, obReadFailure(ctx, "ob_init_account", ErrIdentity, err)
	}
	if fmt.Sprintf("%x", sha256.Sum256([]byte(account))) != t.AccountDigest {
		return OBPlan{}, ErrIdentity
	}
	user, host, ok := strings.Cut(account, "@")
	if !ok || user == "" || host == "" || strings.ContainsAny(user+host, "'\x60\\\x00\r\n@") {
		return OBPlan{}, ErrIdentity
	}
	grantee := "'" + user + "'@'" + host + "'"
	var visible, triggers, unsafe, access int
	if err := q.QueryRowContext(ctx, planSafetyQuery, grantee, grantee, grantee, t.Schema, t.Table, t.Schema, t.Table, t.Table, t.Schema).Scan(&visible, &access, &triggers, &unsafe); err != nil {
		return OBPlan{}, obReadFailure(ctx, "ob_init_safety", ErrStructure, err)
	}
	if visible != 1 || access != 1 || triggers != 0 || unsafe != 0 {
		return OBPlan{}, ErrStructure
	}
	s.CutoffUTC = s.CutoffUTC.UTC()
	s.Filters = slices.Clone(s.Filters)
	for i := range s.Filters {
		s.Filters[i].Values = slices.Clone(s.Filters[i].Values)
	}
	p := OBPlan{Plan: Plan{Spec: s, Version: string(s.Strategy), Index: "PRIMARY"}, Partitions: []string{""}}
	rows, err := q.QueryContext(ctx, obColumnsSQL, t.Schema, t.Table)
	if err != nil {
		return OBPlan{}, obReadFailure(ctx, "ob_init_columns", ErrStructure, err)
	}
	defer rows.Close()
	cols := map[string]planColumn{}
	keys := map[string]bool{}
	for rows.Next() {
		var c planColumn
		var key string
		if err := rows.Scan(&c.Name, &c.SQLType, &key, &c.Nullable, &c.Extra, &c.Collation, &c.MaxBytes, &c.Precision); err != nil {
			return OBPlan{}, obReadFailure(ctx, "ob_init_columns", ErrStructure, err)
		}
		if len(cols) >= 4096 || c.Name == "" || cols[c.Name].Name != "" {
			return OBPlan{}, ErrStructure
		}
		cols[c.Name] = c
		if key == "PRI" {
			keys[c.Name] = true
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return OBPlan{}, obReadFailure(ctx, "ob_init_columns", ErrStructure, err)
	}
	if len(keys) == 0 || len(keys) > 64 {
		return OBPlan{}, ErrStructure
	}
	generated := func(c planColumn) bool { return strings.Contains(strings.ToUpper(c.Extra), " GENERATED") }
	clock := cols[s.TimeColumn]
	if (planBaseType(clock.SQLType) != "datetime" && planBaseType(clock.SQLType) != "timestamp") || clock.Precision < 0 || clock.Precision > 6 || generated(clock) {
		return OBPlan{}, ErrStructure
	}
	p.Time = clock.Column
	if p.Spec.Target.TimeRule == BeijingCalendar && planBaseType(p.Time.SQLType) == "datetime" {
		return OBPlan{}, ErrStructure
	}
	for _, f := range s.Filters {
		c, ok := cols[f.Field]
		if !ok || generated(c) || !validFilterColumn(f, c.Column, s.TimeColumn) {
			return OBPlan{}, ErrStructure
		}
	}
	rows, err = q.QueryContext(ctx, obPrimarySQL, t.Schema, t.Table)
	if err != nil {
		return OBPlan{}, obReadFailure(ctx, "ob_init_primary", ErrStructure, err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, dir string
		var ord int
		var prefix sql.NullInt64
		if err := rows.Scan(&ord, &name, &prefix, &dir); err != nil {
			return OBPlan{}, obReadFailure(ctx, "ob_init_primary", ErrStructure, err)
		}
		if !sessionIdentifier.MatchString(name) || !keys[name] || ord != len(p.PK)+1 || prefix.Valid || dir != "A" {
			return OBPlan{}, ErrStructure
		}
		c := cols[name]
		if c.Nullable != "NO" || generated(c) || name != s.TimeColumn && !planPK(c) {
			return OBPlan{}, ErrStructure
		}
		p.PK = append(p.PK, c.Column)
		delete(keys, name)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return OBPlan{}, obReadFailure(ctx, "ob_init_primary", ErrStructure, err)
	}
	if len(keys) > 0 {
		return OBPlan{}, ErrStructure
	}
	var shape string
	if s.Strategy == OBPrimary {
		if len(p.PK) != 1 || mysqlIntegerBits(p.PK[0].SQLType) == 0 {
			return OBPlan{}, ErrStructure
		}
	} else {
		shape, err = obCatalogParts(ctx, q, &p)
		if err != nil {
			return OBPlan{}, err
		}
	}
	p.Shape, err = planHash(t.TableID, cols, p.PK, p.Index, p.IndexID, p.Prefix, p.Partitions, p.Tablets, shape)
	if err != nil {
		return OBPlan{}, err
	}
	p.Digest, err = planHash(p.Version, s, p.Shape)
	return p, err
}

func obCatalogParts(ctx context.Context, q mysqlQuery, p *OBPlan) (string, error) {
	t := p.Spec.Target
	rows, err := q.QueryContext(ctx, obIndexSQL, t.Schema, t.TableID, t.Schema, t.Table)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}
	defer rows.Close()
	order := []string{p.Time.Name}
	for _, c := range p.PK {
		if c.Name != p.Time.Name {
			order = append(order, c.Name)
		}
	}
	var name string
	var id int64
	var fields []string
	valid := false
	for rows.Next() {
		var index string
		var col sql.NullString
		var physical int64
		var n int
		var good sql.NullBool
		if err := rows.Scan(&index, &n, &col, &physical, &good); err != nil {
			return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
		}
		if index != name {
			if valid {
				break
			}
			name, id = index, physical
			fields = nil
			valid = id > 0 && sessionIdentifier.MatchString(name)
		}
		valid = valid && id == physical && n == len(fields)+1 && n <= len(order) && good.Valid && good.Bool && col.Valid && col.String == order[n-1]
		fields = append(fields, col.String)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}
	if !valid {
		return "", ErrStructure
	}
	p.Index, p.IndexID, p.Prefix = name, id, fields
	rows, err = q.QueryContext(ctx, obTabletsSQL, t.TableID, t.Schema, t.Table)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	defer rows.Close()
	p.Partitions = nil
	p.Tablets = map[string]int64{}
	seen := map[int64]bool{}
	var shape string
	for rows.Next() {
		var part, method, expr string
		var sub sql.NullString
		var tablet, count int64
		if err := rows.Scan(&part, &method, &expr, &sub, &tablet, &count); err != nil {
			return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
		}
		if method == "" || expr == "" || sub.Valid || count != 1 || tablet < 1 || seen[tablet] || !sessionIdentifier.MatchString(part) || p.Tablets[part] != 0 || len(p.Partitions) >= 8192 {
			return "", ErrStructure
		}
		next := method + "\x00" + expr
		if shape != "" && shape != next {
			return "", ErrStructure
		}
		shape = next
		seen[tablet] = true
		p.Tablets[part] = tablet
		p.Partitions = append(p.Partitions, part)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	if len(p.Partitions) == 0 {
		return "", ErrStructure
	}
	return shape, nil
}

// Plan proves an ordered access path on every partition and caps the aggregate
// count at Cap+1. A timeout never produces an approvable zero.
func (OBEngine) Plan(ctx context.Context, c *sql.Conn, s Spec, count CountRequest) (OBPlan, error) {
	if ctx == nil || c == nil || obSpec(s) != nil || count.Cap < 1 || count.Cap > 1_000_000 || count.Timeout <= 0 {
		return OBPlan{}, ErrPlan
	}
	op, cancel := context.WithTimeout(ctx, count.Timeout)
	defer cancel()
	session, err := obInspect(op, c, s.Target, "planner")
	if err != nil {
		return OBPlan{}, err
	}
	s.Target = session.Target
	p, err := obCatalog(op, c, s)
	if err != nil {
		return OBPlan{}, sessionError(op, err)
	}
	p.Count = Count{At: time.Now().UTC(), State: "unavailable"}
	var total int64
	for _, part := range p.Partitions {
		body, args, err := obSelect(p, part, nil, 1)
		if err != nil || obExplain(op, c, p, body, args, false) != nil {
			return OBPlan{}, sessionError(op, ErrStructure)
		}
		if total > count.Cap {
			continue
		}
		left := count.Cap + 1 - total
		where, values, _ := p.boundFilters()
		sqlBody := "COUNT(*) FROM (SELECT /*+ PARALLEL(1) */ 1 FROM " + obSource(p, part) + " FORCE INDEX (" + quoted(p.Index) + ") WHERE " + quoted(p.Time.Name) + " < ?" + where + " LIMIT ?) AS candidates"
		params := append(append([]any{p.wall(s.CutoffUTC)}, values...), left)
		var n int64
		if obExplain(op, c, p, sqlBody, params, true) != nil || c.QueryRowContext(op, obReadSQL(op, sqlBody), params...).Scan(&n) != nil || n < 0 || n > left {
			p.Digest = ""
			return p, errors.Join(ErrCount, op.Err())
		}
		total += n
	}
	if op.Err() != nil {
		return OBPlan{}, sessionError(op, ErrCount)
	}
	p.Count.Rows, p.Count.State = total, "exact"
	if total > count.Cap {
		p.Count.State = "at_least"
	}
	return p, nil
}
