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
	obUniqueKeySQL = `SELECT SEQ_IN_INDEX,COLUMN_NAME,SUB_PART,COLLATION,NON_UNIQUE,INDEX_TYPE,IS_VISIBLE,COMMENT FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME=? ORDER BY SEQ_IN_INDEX`
	obLocalIndexSQL = `SELECT INDEX_NAME FROM oceanbase.DBA_PART_INDEXES
WHERE OWNER=? AND TABLE_NAME=? AND LOCALITY='LOCAL'`
	obPartIndexCountSQL = `SELECT COUNT(*) FROM oceanbase.DBA_PART_INDEXES
WHERE OWNER=? AND TABLE_NAME=? AND INDEX_NAME=?`
	obGlobalIndexLocSQL = `SELECT INDEX_NAME,TABLE_ID,PARTITION_NAME,SUBPARTITION_NAME,TABLET_ID
FROM oceanbase.DBA_OB_TABLE_LOCATIONS
WHERE DATABASE_NAME=? AND TABLE_TYPE='INDEX' AND DATA_TABLE_ID=? AND BINARY INDEX_NAME=BINARY ?`
	obIndexIDSQL = `SELECT INDEX_NAME,MIN(TABLE_ID) idx_id,COUNT(DISTINCT TABLE_ID)
FROM oceanbase.DBA_OB_TABLE_LOCATIONS
WHERE DATABASE_NAME=? AND TABLE_TYPE='INDEX' AND DATA_TABLE_ID=? GROUP BY INDEX_NAME`
	obIndexColsSQL = `SELECT INDEX_NAME,SEQ_IN_INDEX,COLUMN_NAME,
(COMMENT='VALID' AND IS_VISIBLE='YES' AND INDEX_TYPE='BTREE' AND COLLATION='A' AND SUB_PART IS NULL)
FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY INDEX_NAME,SEQ_IN_INDEX`
	obPartitionsSQL = `SELECT PARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION,SUBPARTITION_NAME
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY PARTITION_NAME`
	obTabletLocsSQL = `SELECT PARTITION_NAME,MIN(TABLET_ID),COUNT(DISTINCT TABLET_ID)
FROM oceanbase.DBA_OB_TABLE_LOCATIONS
WHERE DATABASE_NAME=? AND TABLE_NAME=? AND TABLE_TYPE='USER TABLE' AND TABLE_ID=? GROUP BY PARTITION_NAME`
	// Two-level tables are read only after obPartitionsSQL reports a non-NULL
	// SUBPARTITION_NAME, so one-level catalog reads stay unchanged.
	obSubpartitionsSQL = `SELECT PARTITION_NAME,SUBPARTITION_NAME,PARTITION_METHOD,PARTITION_EXPRESSION,SUBPARTITION_METHOD,SUBPARTITION_EXPRESSION
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY PARTITION_NAME,SUBPARTITION_NAME`
	obSubTabletLocsSQL = `SELECT PARTITION_NAME,SUBPARTITION_NAME,MIN(TABLET_ID),COUNT(DISTINCT TABLET_ID)
FROM oceanbase.DBA_OB_TABLE_LOCATIONS
WHERE DATABASE_NAME=? AND TABLE_NAME=? AND TABLE_TYPE='USER TABLE' AND TABLE_ID=? GROUP BY PARTITION_NAME,SUBPARTITION_NAME`
	obSingleTabletSQL = `SELECT IF(COUNT(DISTINCT TABLET_ID)=1,MIN(TABLET_ID),0)
FROM oceanbase.DBA_OB_TABLE_LOCATIONS
WHERE DATABASE_NAME=? AND TABLE_NAME=? AND TABLE_TYPE='USER TABLE' AND TABLE_ID=?`
)

func obEmptyLocationPart(v sql.NullString) bool {
	return !v.Valid || v.String == "NULL"
}

func obSpec(s Spec) error {
	if s.Strategy != OBPrimary && s.Strategy != OBTime && s.Strategy != OBPartition {
		return ErrPlan
	}
	return validateSpecFor(s, s.Strategy)
}

// On an OB 4.3.5 plan miss, dynamic sampling of these metadata views can
// clear ODP's explicit transaction marker. Disable sampling on this probe and
// obTableIDSQL. A hint is never proof of binding: the transaction, proxy and
// backend are still checked after the probe and before every DELETE.
const obPlanSafetyQuery = "SELECT /*+ DYNAMIC_SAMPLING(0) */ " + planSafetyChecks

func obCheckSafety(ctx context.Context, q mysqlQuery, t Target) error {
	var account string
	if err := q.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&account); err != nil {
		return obReadFailure(ctx, "ob_init_account", ErrIdentity, err)
	}
	if fmt.Sprintf("%x", sha256.Sum256([]byte(account))) != t.AccountDigest {
		return ErrIdentity
	}
	user, host, ok := strings.Cut(account, "@")
	if !ok || user == "" || host == "" || strings.ContainsAny(user+host, "'\x60\\\x00\r\n@") {
		return ErrIdentity
	}
	grantee := "'" + user + "'@'" + host + "'"
	var visible, triggers, unsafe, access int
	if err := q.QueryRowContext(ctx, obPlanSafetyQuery, grantee, grantee, grantee, t.Schema, t.Table, t.Schema, t.Table, t.Table, t.Schema).Scan(&visible, &access, &triggers, &unsafe); err != nil {
		return obReadFailure(ctx, "ob_init_safety", ErrStructure, err)
	}
	if visible != 1 || access != 1 || triggers != 0 || unsafe != 0 {
		return ErrStructure
	}
	return nil
}

func obCloseRows(ctx context.Context, stage string, rows *sql.Rows, kind, cause error) error {
	cerr := rows.Close()
	if cerr != nil {
		return obReadFailure(ctx, stage, kind, errors.Join(cause, cerr))
	}
	if cause != nil {
		return obReadFailure(ctx, stage, kind, cause)
	}
	return kind
}

// PartitionTextKeyLimit is the maximum declared octet length per CHAR or
// VARCHAR partition key component. Callers may use it for metadata preflight.
func (OBEngine) PartitionTextKeyLimit() int { return 1024 }

func obPlanPK(strategy Strategy, c planColumn) bool {
	if strategy == OBPartition {
		return planPKWithin(c, OBEngine{}.PartitionTextKeyLimit())
	}
	return planPK(c)
}

func obCatalog(ctx context.Context, q mysqlQuery, s Spec) (OBPlan, error) {
	if err := obSpec(s); err != nil {
		return OBPlan{}, err
	}
	if strings.EqualFold(s.KeyIndex, "PRIMARY") {
		s.KeyIndex = ""
	}
	t := s.Target
	if err := obCheckSafety(ctx, q, t); err != nil {
		return OBPlan{}, err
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
			return OBPlan{}, obCloseRows(ctx, "ob_init_columns", rows, ErrStructure, err)
		}
		if len(cols) >= 4096 || c.Name == "" || cols[c.Name].Name != "" {
			return OBPlan{}, obCloseRows(ctx, "ob_init_columns", rows, ErrStructure, nil)
		}
		cols[c.Name] = c
		if key == "PRI" {
			keys[c.Name] = true
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return OBPlan{}, obReadFailure(ctx, "ob_init_columns", ErrStructure, err)
	}
	generated := func(c planColumn) bool { return slices.Contains(strings.Fields(strings.ToUpper(c.Extra)), "GENERATED") }
	clock := cols[s.TimeColumn]
	base := planBaseType(clock.SQLType)
	if clock.Name == "" || generated(clock) {
		return OBPlan{}, ErrStructure
	}
	switch {
	case s.Target.unixClock():
		if base != "bigint" {
			return OBPlan{}, ErrStructure
		}
		clock.Precision = 0
	case base == "date":
		if clock.Precision != 0 {
			return OBPlan{}, ErrStructure
		}
	case base == "datetime" || base == "timestamp":
		if clock.Precision < 0 || clock.Precision > 6 {
			return OBPlan{}, ErrStructure
		}
	default:
		return OBPlan{}, ErrStructure
	}
	p.Time = clock.Column
	if !p.validMySQLClockRule() {
		return OBPlan{}, ErrStructure
	}
	for _, f := range s.Filters {
		c, ok := cols[f.Field]
		if !ok || generated(c) || !validFilterColumn(f, c.Column, s.TimeColumn) {
			return OBPlan{}, ErrStructure
		}
	}
	p.PK, err = obKeyColumns(ctx, q, s, cols, keys)
	if err != nil {
		return OBPlan{}, err
	}
	var shape string
	switch s.Strategy {
	case OBPrimary:
		if len(p.PK) != 1 || p.PK[0].Name == s.TimeColumn || mysqlIntegerBits(p.PK[0].SQLType) == 0 {
			return OBPlan{}, ErrStructure
		}
	case OBTime:
		if len(p.PK) < 1 || len(p.PK) > 8 || (len(p.PK) == 1 && p.PK[0].Name == s.TimeColumn) {
			return OBPlan{}, ErrStructure
		}
		var nonIntBytes int
		for _, col := range p.PK {
			if col.Name != s.TimeColumn && mysqlIntegerBits(col.SQLType) == 0 {
				nonIntBytes += col.MaxBytes
				if nonIntBytes > 2048 {
					return OBPlan{}, ErrStructure
				}
			}
		}
		shape, err = obCatalogTime(ctx, q, &p)
		if err != nil {
			return OBPlan{}, err
		}
	default:
		shape, err = obCatalogParts(ctx, q, &p)
		if err != nil {
			return OBPlan{}, err
		}
	}
	parts := []any{t.TableID, cols}
	if s.usesUniqueKey() {
		parts = append(parts, s.KeyIndex)
	}
	parts = append(parts, p.PK, p.Index, p.IndexID, p.Prefix, p.Partitions, p.Tablets, shape)
	parts = forcedShape(s, parts...)
	if p.Subpartitioned {
		parts = append(parts, obSubpartitionMarker)
	}
	if p.GlobalIndex {
		parts = append(parts, "global-index", true)
	}
	p.Shape, err = planHash(parts...)
	if err != nil {
		return OBPlan{}, err
	}
	if p.Subpartitioned {
		p.Digest, err = planHash(p.Version, s, p.Shape, obSubpartitionMarker)
	} else {
		p.Digest, err = planHash(p.Version, s, p.Shape)
	}
	return p, err
}

// obKeyColumns validates and returns the ordered key columns for either the
// declared PRIMARY KEY or an explicitly requested non-null UNIQUE KEY.
func obKeyColumns(ctx context.Context, q mysqlQuery, s Spec, cols map[string]planColumn, priKeys map[string]bool) ([]Column, error) {
	t := s.Target
	generated := func(c planColumn) bool { return slices.Contains(strings.Fields(strings.ToUpper(c.Extra)), "GENERATED") }
	if !s.usesUniqueKey() {
		if len(priKeys) == 0 || len(priKeys) > 64 {
			return nil, ErrStructure
		}
		rows, err := q.QueryContext(ctx, obPrimarySQL, t.Schema, t.Table)
		if err != nil {
			return nil, obReadFailure(ctx, "ob_init_primary", ErrStructure, err)
		}
		defer rows.Close()
		var pk []Column
		for rows.Next() {
			var name, dir string
			var ord int
			var prefix sql.NullInt64
			if err := rows.Scan(&ord, &name, &prefix, &dir); err != nil {
				return nil, obCloseRows(ctx, "ob_init_primary", rows, ErrStructure, err)
			}
			if !sessionIdentifier.MatchString(name) || !priKeys[name] || ord != len(pk)+1 || prefix.Valid || dir != "A" {
				return nil, obCloseRows(ctx, "ob_init_primary", rows, ErrStructure, nil)
			}
			c := cols[name]
			if c.Nullable != "NO" || generated(c) || name != s.TimeColumn && !obPlanPK(s.Strategy, c) {
				return nil, obCloseRows(ctx, "ob_init_primary", rows, ErrStructure, nil)
			}
			pk = append(pk, c.Column)
			delete(priKeys, name)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, obReadFailure(ctx, "ob_init_primary", ErrStructure, err)
		}
		if len(priKeys) > 0 {
			return nil, ErrStructure
		}
		return pk, nil
	}

	rows, err := q.QueryContext(ctx, obUniqueKeySQL, t.Schema, t.Table, s.KeyIndex)
	if err != nil {
		return nil, obReadFailure(ctx, "ob_init_primary", ErrStructure, err)
	}
	defer rows.Close()
	var pk []Column
	seen := make(map[string]bool)
	size := 0
	for rows.Next() {
		var name, dir, indexType, visible, comment string
		var ord, nonUnique int
		var prefix sql.NullInt64
		if err := rows.Scan(&ord, &name, &prefix, &dir, &nonUnique, &indexType, &visible, &comment); err != nil {
			return nil, obCloseRows(ctx, "ob_init_primary", rows, ErrStructure, err)
		}
		if len(pk) >= 8 || !sessionIdentifier.MatchString(name) || seen[name] || ord != len(pk)+1 ||
			prefix.Valid || dir != "A" || nonUnique != 0 || indexType != "BTREE" || visible != "YES" || comment != "VALID" {
			return nil, obCloseRows(ctx, "ob_init_primary", rows, ErrStructure, nil)
		}
		c, ok := cols[name]
		if !ok || c.Nullable != "NO" || generated(c) {
			return nil, obCloseRows(ctx, "ob_init_primary", rows, ErrStructure, nil)
		}
		if name != s.TimeColumn {
			if !obPlanPK(s.Strategy, c) {
				return nil, obCloseRows(ctx, "ob_init_primary", rows, ErrStructure, nil)
			}
			if mysqlIntegerBits(c.SQLType) == 0 {
				size += c.MaxBytes
				if size > 2048 {
					return nil, obCloseRows(ctx, "ob_init_primary", rows, ErrStructure, nil)
				}
			}
		}
		seen[name] = true
		pk = append(pk, c.Column)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, obReadFailure(ctx, "ob_init_primary", ErrStructure, err)
	}
	if len(pk) < 1 || len(pk) > 8 || (len(pk) == 1 && pk[0].Name == s.TimeColumn) {
		return nil, ErrStructure
	}
	return pk, nil
}

func obCatalogParts(ctx context.Context, q mysqlQuery, p *OBPlan) (string, error) {
	t := p.Spec.Target
	localRows, err := q.QueryContext(ctx, obLocalIndexSQL, t.Schema, t.Table)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}
	defer localRows.Close()
	localIdx := map[string]bool{}
	for localRows.Next() {
		var index string
		if err := localRows.Scan(&index); err != nil {
			return "", obCloseRows(ctx, "ob_init_index", localRows, ErrStructure, err)
		}
		if index != "" {
			localIdx[index] = true
		}
	}
	if err := errors.Join(localRows.Err(), localRows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}

	idRows, err := q.QueryContext(ctx, obIndexIDSQL, t.Schema, t.TableID)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}
	defer idRows.Close()
	idxID := map[string]int64{}
	for idRows.Next() {
		var index string
		var physical, count int64
		if err := idRows.Scan(&index, &physical, &count); err != nil {
			return "", obCloseRows(ctx, "ob_init_index", idRows, ErrStructure, err)
		}
		if count == 1 && physical > 0 && index != "" {
			idxID[index] = physical
		}
	}
	if err := errors.Join(idRows.Err(), idRows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}

	forced := p.Spec.ForceIndex
	global := false
	var globalTablet int64
	if forced != "" {
		if strings.EqualFold(forced, "PRIMARY") || idxID[forced] <= 0 {
			return "", ErrStructure
		}
		if !localIdx[forced] {
			var partRowsCount int
			if err := q.QueryRowContext(ctx, obPartIndexCountSQL, t.Schema, t.Table, forced).Scan(&partRowsCount); err != nil {
				return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
			}
			// Partitioned GLOBAL indexes are listed in DBA_PART_INDEXES and can
			// emit PX/EXCHANGE plans when scanning across index partitions.
			if partRowsCount != 0 {
				return "", ErrStructure
			}
			gRows, err := q.QueryContext(ctx, obGlobalIndexLocSQL, t.Schema, t.TableID, forced)
			if err != nil {
				return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
			}
			defer gRows.Close()
			count := 0
			for gRows.Next() {
				var idxName string
				var tableID, tabletID int64
				var partName, subName sql.NullString
				if err := gRows.Scan(&idxName, &tableID, &partName, &subName, &tabletID); err != nil {
					return "", obCloseRows(ctx, "ob_init_index", gRows, ErrStructure, err)
				}
				count++
				// OB 4.3.5.2 reports unpartitioned global index locations with
				// literal string "NULL" (not SQL NULL) in DBA_OB_TABLE_LOCATIONS.
				if count > 1 || idxName != forced || tableID != idxID[forced] || !obEmptyLocationPart(partName) || !obEmptyLocationPart(subName) || tabletID < 1 {
					return "", obCloseRows(ctx, "ob_init_index", gRows, ErrStructure, nil)
				}
				globalTablet = tabletID
			}
			if err := errors.Join(gRows.Err(), gRows.Close()); err != nil {
				return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
			}
			if count != 1 || globalTablet < 1 {
				return "", ErrStructure
			}
			global = true
		}
	}

	rows, err := q.QueryContext(ctx, obIndexColsSQL, t.Schema, t.Table)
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
	matched := func() bool {
		if !valid {
			return false
		}
		if p.Spec.usesUniqueKey() {
			return len(fields) == len(order)
		}
		return true
	}
	for rows.Next() {
		var index string
		var col sql.NullString
		var n int
		var good sql.NullBool
		if err := rows.Scan(&index, &n, &col, &good); err != nil {
			return "", obCloseRows(ctx, "ob_init_index", rows, ErrStructure, err)
		}
		physical := idxID[index]
		if forced != "" {
			if index != forced || physical <= 0 {
				continue
			}
		} else if !localIdx[index] || physical <= 0 {
			continue
		}
		if index != name {
			if matched() {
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
	if !matched() || (forced != "" && name != forced) {
		return "", ErrStructure
	}
	p.Index, p.IndexID, p.Prefix, p.GlobalIndex = name, id, fields, global

	partRows, err := q.QueryContext(ctx, obPartitionsSQL, t.Schema, t.Table)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	defer partRows.Close()
	p.Partitions = nil
	p.Tablets = map[string]int64{}
	partSeen := map[string]bool{}
	var shape string
	leafRows, flatRows := 0, 0
	for partRows.Next() {
		var part, method, expr string
		var sub sql.NullString
		if err := partRows.Scan(&part, &method, &expr, &sub); err != nil {
			return "", obCloseRows(ctx, "ob_init_tablets", partRows, ErrStructure, err)
		}
		if sub.Valid {
			// Two-level rows are re-read in a deterministic order below.
			leafRows++
			if flatRows > 0 || leafRows > 8192 {
				return "", obCloseRows(ctx, "ob_init_tablets", partRows, ErrStructure, nil)
			}
			continue
		}
		flatRows++
		if leafRows > 0 || method == "" || expr == "" || !sessionIdentifier.MatchString(part) || partSeen[part] || len(p.Partitions) >= 8192 {
			return "", obCloseRows(ctx, "ob_init_tablets", partRows, ErrStructure, nil)
		}
		next := method + "\x00" + expr
		if shape != "" && shape != next {
			return "", obCloseRows(ctx, "ob_init_tablets", partRows, ErrStructure, nil)
		}
		shape = next
		partSeen[part] = true
		p.Partitions = append(p.Partitions, part)
	}
	if err := errors.Join(partRows.Err(), partRows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	if leafRows > 0 {
		var err error
		shape, err = obCatalogSubparts(ctx, q, p, leafRows)
		if err != nil {
			return "", err
		}
	} else {
		if len(p.Partitions) == 0 {
			return "", ErrStructure
		}

		locRows, err := q.QueryContext(ctx, obTabletLocsSQL, t.Schema, t.Table, t.TableID)
		if err != nil {
			return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
		}
		defer locRows.Close()
		type tabletLoc struct {
			id    int64
			count int64
		}
		locs := map[string]tabletLoc{}
		for locRows.Next() {
			var part string
			var tablet, count int64
			if err := locRows.Scan(&part, &tablet, &count); err != nil {
				return "", obCloseRows(ctx, "ob_init_tablets", locRows, ErrStructure, err)
			}
			if _, dup := locs[part]; dup {
				return "", obCloseRows(ctx, "ob_init_tablets", locRows, ErrStructure, nil)
			}
			locs[part] = tabletLoc{id: tablet, count: count}
		}
		if err := errors.Join(locRows.Err(), locRows.Close()); err != nil {
			return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
		}
		if len(locs) != len(p.Partitions) {
			return "", ErrStructure
		}
		seen := map[int64]bool{}
		for _, part := range p.Partitions {
			loc, ok := locs[part]
			if !ok || loc.count != 1 || loc.id < 1 || seen[loc.id] {
				return "", ErrStructure
			}
			seen[loc.id] = true
			p.Tablets[part] = loc.id
		}
	}
	if p.GlobalIndex {
		// Unpartitioned global index scans the whole table without PARTITION(...),
		// using a single cursor key "" and binding its own physical tablet ID,
		// while base partition metadata stays hashed in shape for drift detection.
		baseDigest, err := planHash(p.Partitions, p.Tablets)
		if err != nil {
			return "", err
		}
		p.Partitions = []string{""}
		p.Tablets = map[string]int64{"": globalTablet}
		return shape + "\x00global\x00" + baseDigest, nil
	}
	return shape, nil
}

const obSubpartitionMarker = "subpartitioned:v1"

func obCatalogSubparts(ctx context.Context, q mysqlQuery, p *OBPlan, expectedCount int) (string, error) {
	t := p.Spec.Target
	rows, err := q.QueryContext(ctx, obSubpartitionsSQL, t.Schema, t.Table)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	defer rows.Close()
	p.Partitions = nil
	p.Tablets = map[string]int64{}
	p.Subpartitioned = true
	partSeen := map[string]bool{}
	subSeen := map[string]bool{}
	parentBySub := map[string]string{}
	var baseShape string
	for rows.Next() {
		var part, sub, method, expr, subMethod, subExpr sql.NullString
		if err := rows.Scan(&part, &sub, &method, &expr, &subMethod, &subExpr); err != nil {
			return "", obCloseRows(ctx, "ob_init_tablets", rows, ErrStructure, err)
		}
		if !part.Valid || !sub.Valid || !method.Valid || !expr.Valid || !subMethod.Valid || !subExpr.Valid ||
			method.String == "" || expr.String == "" || subMethod.String == "" || subExpr.String == "" ||
			!sessionIdentifier.MatchString(part.String) || !sessionIdentifier.MatchString(sub.String) ||
			len(p.Partitions) >= 8192 {
			return "", obCloseRows(ctx, "ob_init_tablets", rows, ErrStructure, nil)
		}
		subKey := strings.ToLower(sub.String)
		if subSeen[subKey] {
			return "", obCloseRows(ctx, "ob_init_tablets", rows, ErrStructure, nil)
		}
		next := method.String + "\x00" + expr.String + "\x00" + subMethod.String + "\x00" + subExpr.String
		if baseShape != "" && baseShape != next {
			return "", obCloseRows(ctx, "ob_init_tablets", rows, ErrStructure, nil)
		}
		baseShape = next
		partSeen[strings.ToLower(part.String)] = true
		subSeen[subKey] = true
		parentBySub[sub.String] = part.String
		p.Partitions = append(p.Partitions, sub.String)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	if len(p.Partitions) == 0 || len(p.Partitions) != expectedCount {
		return "", ErrStructure
	}
	for _, sub := range p.Partitions {
		if partSeen[strings.ToLower(sub)] {
			return "", ErrStructure
		}
	}

	locRows, err := q.QueryContext(ctx, obSubTabletLocsSQL, t.Schema, t.Table, t.TableID)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	defer locRows.Close()
	type tabletLoc struct {
		id    int64
		count int64
	}
	locs := map[string]tabletLoc{}
	for locRows.Next() {
		var part, sub sql.NullString
		var tablet, count int64
		if err := locRows.Scan(&part, &sub, &tablet, &count); err != nil {
			return "", obCloseRows(ctx, "ob_init_tablets", locRows, ErrStructure, err)
		}
		if !part.Valid || !sub.Valid || part.String == "" || sub.String == "" {
			return "", obCloseRows(ctx, "ob_init_tablets", locRows, ErrStructure, nil)
		}
		key := part.String + "\x00" + sub.String
		if _, dup := locs[key]; dup {
			return "", obCloseRows(ctx, "ob_init_tablets", locRows, ErrStructure, nil)
		}
		locs[key] = tabletLoc{id: tablet, count: count}
	}
	if err := errors.Join(locRows.Err(), locRows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	if len(locs) != len(p.Partitions) {
		return "", ErrStructure
	}
	seenTablets := map[int64]bool{}
	var shape strings.Builder
	shape.WriteString(baseShape)
	for _, sub := range p.Partitions {
		parent := parentBySub[sub]
		loc, ok := locs[parent+"\x00"+sub]
		if !ok || loc.count != 1 || loc.id < 1 || seenTablets[loc.id] {
			return "", ErrStructure
		}
		seenTablets[loc.id] = true
		p.Tablets[sub] = loc.id
		shape.WriteByte('\x00')
		shape.WriteString(parent)
		shape.WriteByte('\x00')
		shape.WriteString(sub)
	}
	return shape.String(), nil
}

func obCatalogTime(ctx context.Context, q mysqlQuery, p *OBPlan) (string, error) {
	t := p.Spec.Target
	partRows, err := q.QueryContext(ctx, obPartitionsSQL, t.Schema, t.Table)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	defer partRows.Close()
	for partRows.Next() {
		var part, method, expr, sub sql.NullString
		if err := partRows.Scan(&part, &method, &expr, &sub); err != nil {
			return "", obCloseRows(ctx, "ob_init_tablets", partRows, ErrStructure, err)
		}
		if part.Valid || method.Valid || expr.Valid || sub.Valid {
			return "", obCloseRows(ctx, "ob_init_tablets", partRows, ErrStructure, nil)
		}
	}
	if err := errors.Join(partRows.Err(), partRows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}

	var tablet int64
	if err := q.QueryRowContext(ctx, obSingleTabletSQL, t.Schema, t.Table, t.TableID).Scan(&tablet); err != nil {
		return "", obReadFailure(ctx, "ob_init_tablets", ErrStructure, err)
	}
	if tablet < 1 {
		return "", ErrStructure
	}
	p.Partitions = []string{""}
	p.Tablets = map[string]int64{"": tablet}

	idRows, err := q.QueryContext(ctx, obIndexIDSQL, t.Schema, t.TableID)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}
	defer idRows.Close()
	idxID := map[string]int64{}
	for idRows.Next() {
		var index string
		var physical, count int64
		if err := idRows.Scan(&index, &physical, &count); err != nil {
			return "", obCloseRows(ctx, "ob_init_index", idRows, ErrStructure, err)
		}
		if count == 1 && physical > 0 && index != "" {
			idxID[index] = physical
		}
	}
	if err := errors.Join(idRows.Err(), idRows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}

	rows, err := q.QueryContext(ctx, obIndexColsSQL, t.Schema, t.Table)
	if err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}
	defer rows.Close()
	indexes := map[string][]string{}
	for rows.Next() {
		var index string
		var col sql.NullString
		var n int
		var good sql.NullBool
		if err := rows.Scan(&index, &n, &col, &good); err != nil {
			return "", obCloseRows(ctx, "ob_init_index", rows, ErrStructure, err)
		}
		if index == "PRIMARY" || idxID[index] <= 0 {
			continue
		}
		prior, exists := indexes[index]
		if (exists && prior == nil) || n != len(prior)+1 || !sessionIdentifier.MatchString(index) || !good.Valid || !good.Bool || !col.Valid || !sessionIdentifier.MatchString(col.String) {
			indexes[index] = nil
			continue
		}
		indexes[index] = append(prior, col.String)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return "", obReadFailure(ctx, "ob_init_index", ErrStructure, err)
	}
	pkNames := make([]string, len(p.PK))
	for i, col := range p.PK {
		pkNames[i] = col.Name
	}
	best, prefix := choosePlanIndex(p.Spec, forcedIndexes(p.Spec, indexes), pkNames)
	if best == "" || idxID[best] <= 0 || p.Spec.ForceIndex != "" && best != p.Spec.ForceIndex {
		return "", ErrStructure
	}
	p.Index, p.IndexID, p.Prefix = best, idxID[best], prefix
	return "non-partitioned\x00" + strings.Join(indexes[best], "\x00"), nil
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
		pred, values, predErr := p.mysqlPredicate()
		if predErr != nil {
			return OBPlan{}, sessionError(op, ErrStructure)
		}
		sqlBody := "COUNT(*) FROM (SELECT /*+ PARALLEL(1) */ 1 FROM " + obSource(p, part) + " FORCE INDEX (" + quoted(p.Index) + ") WHERE " + pred + " LIMIT ?) AS candidates"
		params := append(values, left)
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
