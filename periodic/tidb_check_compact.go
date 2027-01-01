package periodic

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

func tidbCompactCheckSQL(expected TiDBPlan, oomConfig, legacyPK bool) (string, []any) {
	t := expected.Spec.Target
	oomExpr := "@@global.tidb_mem_oom_action"
	if oomConfig {
		oomExpr = tidbOOMConfig
	}
	pkCol := "t.TIDB_PK_TYPE"
	if legacyPK {
		pkCol = "t.TIDB_ROW_ID_SHARDING_INFO"
	}
	dateOrderExpr := "CAST(NULL AS SIGNED)"
	if expected.datePrefix() {
		dateOrderExpr = "CAST((" + tidbDateOrdering + ") AS SIGNED)"
	}

	var b strings.Builder
	b.Grow(2048)
	b.WriteString("SELECT 0,")
	b.WriteString("CAST(IF(TIDB_VERSION() IS NOT NULL,'tidb-cluster',NULL) AS CHAR),")
	b.WriteString("CAST(CURRENT_USER() AS CHAR),")
	b.WriteString("CAST(DATABASE() AS CHAR),")
	b.WriteString("CAST(CONNECTION_ID() AS CHAR),")
	b.WriteString("CAST(@@session.time_zone AS CHAR),")
	b.WriteString("CAST(VERSION() AS CHAR),")
	b.WriteString("CAST(" + oomExpr + " AS CHAR),")
	b.WriteString("CAST(t.ENGINE AS CHAR),")
	b.WriteString("CAST(" + pkCol + " AS CHAR),")
	b.WriteString("CAST(@@autocommit AS SIGNED),")
	b.WriteString("CAST(@@tidb_mem_quota_query AS SIGNED),")
	b.WriteString("CAST(t.TIDB_TABLE_ID AS SIGNED),")
	b.WriteString("CAST(EXISTS(SELECT 1 FROM information_schema.USER_PRIVILEGES WHERE BINARY GRANTEE=BINARY ? AND PRIVILEGE_TYPE='SELECT') AS SIGNED),")
	b.WriteString("CAST(EXISTS(SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE REFERENCED_TABLE_NAME=? AND (UNIQUE_CONSTRAINT_SCHEMA=? OR UNIQUE_CONSTRAINT_SCHEMA IS NULL OR UNIQUE_CONSTRAINT_SCHEMA='') AND (DELETE_RULE IS NULL OR DELETE_RULE NOT IN ('RESTRICT','NO ACTION'))) AS SIGNED),")
	b.WriteString("CAST(EXISTS(SELECT 1 FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=? AND EVENT_MANIPULATION='DELETE') AS SIGNED),")
	b.WriteString(dateOrderExpr)
	b.WriteString(" FROM (SELECT 1) AS _tidb_chk LEFT JOIN information_schema.TABLES t ON t.TABLE_SCHEMA=? AND t.TABLE_NAME=? AND t.TABLE_TYPE='BASE TABLE'")

	b.WriteString(" UNION ALL SELECT 1,")
	b.WriteString("CAST(c.COLUMN_NAME AS CHAR),")
	b.WriteString("CAST(c.COLUMN_TYPE AS CHAR),")
	b.WriteString("CAST(COALESCE(c.COLLATION_NAME,'') AS CHAR),")
	b.WriteString("CAST(c.EXTRA AS CHAR),")
	b.WriteString("CAST(c.IS_NULLABLE AS CHAR),")
	b.WriteString("NULL,NULL,NULL,NULL,")
	b.WriteString("CAST(COALESCE(c.CHARACTER_OCTET_LENGTH,0) AS SIGNED),")
	b.WriteString("CAST(COALESCE(c.DATETIME_PRECISION,0) AS SIGNED),")
	b.WriteString("CAST(s.SEQ_IN_INDEX AS SIGNED),")
	b.WriteString("CAST(s.SUB_PART AS SIGNED),")
	b.WriteString("NULL,NULL,NULL")
	b.WriteString(" FROM information_schema.COLUMNS c LEFT JOIN information_schema.STATISTICS s")
	b.WriteString(" ON c.TABLE_SCHEMA=s.TABLE_SCHEMA AND c.TABLE_NAME=s.TABLE_NAME AND c.COLUMN_NAME=s.COLUMN_NAME")
	b.WriteString(" AND s.INDEX_NAME='PRIMARY' AND s.TABLE_SCHEMA=? AND s.TABLE_NAME=? AND ?=1")
	b.WriteString(" WHERE c.TABLE_SCHEMA=? AND c.TABLE_NAME=? AND (s.SEQ_IN_INDEX IS NOT NULL OR c.COLUMN_NAME IN ('_tidb_rowid',?")
	b.WriteString(strings.Repeat(",?", len(expected.Spec.Filters)))
	b.WriteString("))")

	expectedClustered := expected.Index != "_tidb_rowid"
	args := make([]any, 0, 16+len(expected.Spec.Filters))
	// Placeholder for grantee filled by caller at index 0.
	args = append(args, "", t.Table, t.Schema, t.Schema, t.Table, t.Schema, t.Table)
	args = append(args, t.Schema, t.Table, expectedClustered, t.Schema, t.Table, expected.Spec.TimeColumn)
	for _, f := range expected.Spec.Filters {
		args = append(args, f.Field)
	}

	if len(expected.GroupColumns) > 0 {
		b.WriteString(" UNION ALL SELECT 2,")
		b.WriteString("CAST(s.INDEX_NAME AS CHAR),")
		b.WriteString("CAST(s.INDEX_TYPE AS CHAR),")
		b.WriteString("CAST(s.COLLATION AS CHAR),")
		b.WriteString("CAST(s.IS_VISIBLE AS CHAR),")
		b.WriteString("CAST(c.COLUMN_NAME AS CHAR),")
		b.WriteString("CAST(c.COLUMN_TYPE AS CHAR),")
		b.WriteString("CAST(c.COLLATION_NAME AS CHAR),")
		b.WriteString("CAST(c.IS_NULLABLE AS CHAR),")
		b.WriteString("CAST(c.EXTRA AS CHAR),")
		b.WriteString("CAST(i.INDEX_ID AS SIGNED),")
		b.WriteString("CAST(s.SEQ_IN_INDEX AS SIGNED),")
		b.WriteString("CAST(s.NON_UNIQUE AS SIGNED),")
		b.WriteString("CAST(s.SUB_PART AS SIGNED),")
		b.WriteString("CAST(c.CHARACTER_OCTET_LENGTH AS SIGNED),")
		b.WriteString("NULL,NULL")
		b.WriteString(" FROM information_schema.STATISTICS s")
		b.WriteString(" JOIN information_schema.TIDB_INDEXES i ON i.TABLE_SCHEMA=s.TABLE_SCHEMA")
		b.WriteString(" AND i.TABLE_NAME=s.TABLE_NAME AND i.KEY_NAME=s.INDEX_NAME AND i.SEQ_IN_INDEX=s.SEQ_IN_INDEX")
		b.WriteString(" LEFT JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA=s.TABLE_SCHEMA")
		b.WriteString(" AND c.TABLE_NAME=s.TABLE_NAME AND c.COLUMN_NAME=s.COLUMN_NAME")
		b.WriteString(" WHERE s.TABLE_SCHEMA=? AND s.TABLE_NAME=? AND s.INDEX_NAME<>'PRIMARY'")
		args = append(args, t.Schema, t.Table)
	}
	return b.String(), args
}

// checkPlanCompact verifies every session, physical-table, privilege,
// foreign-key, trigger, date-ordering, column, and secondary-index invariant
// of checkPlan in a single UNION ALL round trip inside the active transaction.
func (e TiDBEngine) checkPlanCompact(ctx context.Context, q mysqlQuery, s Session, expected TiDBPlan, expectedAccount, expectedGrantee string, oomConfig, legacyPK bool) (TiDBPlan, error) {
	t := s.Target
	if s.ConnectionID == 0 || s.LockName != "" || strings.TrimSpace(s.Worker) == "" ||
		strings.TrimSpace(t.Resource) == "" || t.ServerUUID != TiDBClusterIdentity ||
		!sessionIdentifier.MatchString(t.Schema) || !sessionIdentifier.MatchString(t.Table) ||
		t.TableID == "" || t.AccountDigest == "" || expectedAccount == "" || expectedGrantee == "" ||
		expected.Spec.Target != t {
		return TiDBPlan{}, ErrIdentity
	}

	var rows *sql.Rows
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		stmt, args := tidbCompactCheckSQL(expected, oomConfig, legacyPK)
		args[0] = expectedGrantee
		rows, err = q.QueryContext(ctx, stmt, args...)
		if err == nil {
			break
		}
		if tidbServerError(err, 1193) && !oomConfig {
			oomConfig = true
			continue
		}
		if tidbServerError(err, 1054) && !legacyPK {
			legacyPK = true
			continue
		}
		return TiDBPlan{}, sessionError(ctx, ErrStructure)
	}
	if err != nil {
		return TiDBPlan{}, sessionError(ctx, ErrStructure)
	}
	defer rows.Close()

	type idRow struct {
		cluster, account, schema, connStr, zone, version, oom, engine, pkRaw sql.NullString
		auto, quota, tableID, visible, fk, trigger, dateOrder                sql.NullInt64
	}
	var idRows []idRow
	var colRows []tidbColumnRow
	var groupRows []tidbGroupMetadataRow

	for rows.Next() {
		var rowKind int
		var s1, s2, s3, s4, s5, s6, s7, s8, s9 sql.NullString
		var i1, i2, i3, i4, i5, i6, i7 sql.NullInt64
		if rows.Scan(&rowKind, &s1, &s2, &s3, &s4, &s5, &s6, &s7, &s8, &s9, &i1, &i2, &i3, &i4, &i5, &i6, &i7) != nil {
			return TiDBPlan{}, ErrStructure
		}
		switch rowKind {
		case 0:
			idRows = append(idRows, idRow{
				cluster: s1, account: s2, schema: s3, connStr: s4, zone: s5, version: s6, oom: s7, engine: s8, pkRaw: s9,
				auto: i1, quota: i2, tableID: i3, visible: i4, fk: i5, trigger: i6, dateOrder: i7,
			})
		case 1:
			if !s1.Valid || !s2.Valid || !s3.Valid || !s4.Valid || !s5.Valid || !i1.Valid || !i2.Valid {
				return TiDBPlan{}, ErrStructure
			}
			colRows = append(colRows, tidbColumnRow{
				c: planColumn{
					Column: Column{
						Name:      s1.String,
						SQLType:   s2.String,
						Collation: s3.String,
						MaxBytes:  int(i1.Int64),
						Precision: int(i2.Int64),
					},
					Extra:    s4.String,
					Nullable: s5.String,
				},
				seq:    i3,
				prefix: i4,
			})
		case 2:
			if !s1.Valid || !s2.Valid || !s4.Valid || !i1.Valid || !i2.Valid || !i3.Valid {
				return TiDBPlan{}, ErrStructure
			}
			groupRows = append(groupRows, tidbGroupMetadataRow{
				name:      s1.String,
				kind:      s2.String,
				order:     s3,
				visible:   s4.String,
				field:     s5,
				typ:       s6,
				collation: s7,
				nullable:  s8,
				extra:     s9,
				id:        i1.Int64,
				seq:       int(i2.Int64),
				nonunique: int(i3.Int64),
				prefix:    i4,
				width:     i5,
			})
		default:
			return TiDBPlan{}, ErrStructure
		}
	}
	if rows.Err() != nil || rows.Close() != nil {
		return TiDBPlan{}, sessionError(ctx, ErrStructure)
	}

	if len(idRows) != 1 {
		return TiDBPlan{}, sessionError(ctx, ErrIdentity)
	}
	id := idRows[0]
	if !id.cluster.Valid || !id.account.Valid || !id.schema.Valid || !id.connStr.Valid ||
		!id.zone.Valid || !id.version.Valid || !id.oom.Valid || !id.auto.Valid || !id.quota.Valid {
		return TiDBPlan{}, sessionError(ctx, ErrIdentity)
	}
	connection, connErr := strconv.ParseUint(id.connStr.String, 10, 64)
	user, host, ok := strings.Cut(id.account.String, "@")
	if connErr != nil || !ok || user == "" || host == "" ||
		strings.ContainsAny(id.account.String, "'\\") || strings.Contains(host, "@") ||
		id.cluster.String != t.ServerUUID || id.schema.String != t.Schema ||
		connection == 0 || connection != s.ConnectionID ||
		!(t.acceptsZone(id.zone.String) || t.unixClock() && id.zone.String == "+08:00") ||
		!tidbRelease.MatchString(id.version.String) ||
		id.auto.Int64 != 1 || id.quota.Int64 != 100<<20 ||
		!strings.EqualFold(id.oom.String, "cancel") {
		return TiDBPlan{}, sessionError(ctx, ErrIdentity)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(id.account.String)))
	grantee := "'" + user + "'@'" + host + "'"
	if t.AccountDigest != digest || id.account.String != expectedAccount || grantee != expectedGrantee {
		return TiDBPlan{}, ErrIdentity
	}

	if !id.engine.Valid || !id.pkRaw.Valid || !id.tableID.Valid || id.tableID.Int64 <= 0 || id.engine.String != "InnoDB" {
		return TiDBPlan{}, sessionError(ctx, ErrStructure)
	}
	kind, pkOK := tidbParsePKKind(id.pkRaw.String, legacyPK)
	if !pkOK {
		return TiDBPlan{}, ErrStructure
	}
	tableIDStr := strconv.FormatInt(id.tableID.Int64, 10)
	if t.TableID != tableIDStr {
		return TiDBPlan{}, ErrIdentity
	}
	expectedClustered := expected.Index != "_tidb_rowid"
	if (kind == "CLUSTERED") != expectedClustered {
		return TiDBPlan{}, ErrStructure
	}
	if !id.visible.Valid || id.visible.Int64 != 1 || !id.fk.Valid || id.fk.Int64 != 0 || !id.trigger.Valid || id.trigger.Int64 != 0 {
		return TiDBPlan{}, sessionError(ctx, ErrStructure)
	}
	var dateOrder *sql.NullInt64
	if expected.datePrefix() {
		if !id.dateOrder.Valid || (id.dateOrder.Int64 != 1 && id.dateOrder.Int64 != 2) {
			return TiDBPlan{}, ErrStructure
		}
		o := id.dateOrder
		dateOrder = &o
	}

	slices.SortStableFunc(colRows, func(a, b tidbColumnRow) int {
		if a.seq.Valid != b.seq.Valid {
			if !a.seq.Valid {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.seq.Int64, b.seq.Int64)
	})
	spec := expected.Spec
	if spec.TiDBScan != nil {
		cfg := *spec.TiDBScan
		spec.TiDBScan = &cfg
	}
	spec.CutoffUTC = spec.CutoffUTC.UTC()
	spec.Filters = slices.Clone(spec.Filters)
	for i := range spec.Filters {
		spec.Filters[i].Values = slices.Clone(spec.Filters[i].Values)
	}
	p, err := tidbBuildPlanShape(spec, t, kind, colRows)
	if err != nil {
		return TiDBPlan{}, err
	}

	fresh := TiDBPlan{Plan: p, Fallback: expected.Fallback}
	if len(expected.GroupColumns) > 0 {
		cfg := p.Spec.TiDBScan
		if cfg == nil || cfg.GroupIndex == "" || cfg.GroupIndex != "auto" && cfg.GroupIndex != expected.Index || expected.Fallback != "" {
			return TiDBPlan{}, ErrPlan
		}
		slices.SortStableFunc(groupRows, func(a, b tidbGroupMetadataRow) int {
			if c := cmp.Compare(a.name, b.name); c != 0 {
				return c
			}
			return cmp.Compare(a.seq, b.seq)
		})
		ok, err := tidbApplyGroupMetadata(ctx, q, &fresh, expected.Index, expected.UsesDateIndex(), dateOrder, groupRows)
		if err != nil {
			return TiDBPlan{}, err
		}
		if !ok || !slices.Equal(fresh.GroupColumns, expected.GroupColumns) {
			return TiDBPlan{}, ErrStructure
		}
	} else if cfg := p.Spec.TiDBScan; cfg != nil {
		if !singleISOHandle(p) || cfg.GroupIndex != "" && (!cfg.AllowPrimary || expected.Fallback == "") {
			return TiDBPlan{}, ErrPlan
		}
	} else if expected.Fallback != "" {
		return TiDBPlan{}, ErrPlan
	}
	if fresh.Shape != expected.Shape {
		return TiDBPlan{}, ErrStructure
	}
	high := copyCursor(Cursor{Key: expected.HighKey}).Key
	if high != nil {
		if _, err := tidbValues(p, high); err != nil {
			return TiDBPlan{}, ErrPlan
		}
	}
	fresh.HighKey, fresh.Count = high, expected.Count
	if expected.DateWindow != nil {
		window := *expected.DateWindow
		fresh.DateWindow = &window
	}
	fresh.Digest, err = fresh.digest()
	if err != nil || !matchesPlan(fresh.Plan, expected.Plan) {
		return TiDBPlan{}, ErrPlan
	}
	return fresh, nil
}
