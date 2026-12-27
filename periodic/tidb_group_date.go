package periodic

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
)

// A date prefix does not depend on the types or the order of equal-date
// suffixes. Bind all of them to detect a different access path on resume.
func (p *TiDBPlan) bindDatePrefix(ctx context.Context, q mysqlQuery, idx *tidbGroupIndex) (bool, error) {
	names := make([]string, 0, len(idx.columns))
	for _, col := range idx.columns {
		if slices.Contains(names, col.Name) {
			return false, nil
		}
		names = append(names, col.Name)
	}
	if idx.columns[0].Collation != "utf8mb4_bin" || idx.columns[1].Collation != "utf8mb4_bin" {
		return false, nil
	}
	// Older TiDB clusters can compare binary VARCHARs byte for byte.
	// Require the session to demonstrate one complete, known ordering.
	const probe = `SELECT CASE WHEN
        @@character_set_client='utf8mb4' AND @@character_set_connection='utf8mb4'
        AND (@@character_set_results IS NULL OR @@character_set_results IN ('utf8mb4','binary'))
        AND COLLATION(_utf8mb4'a' COLLATE utf8mb4_bin)='utf8mb4_bin'
        AND _utf8mb4'A' COLLATE utf8mb4_bin < _utf8mb4'a'
        AND _utf8mb4'a' COLLATE utf8mb4_bin < _utf8mb4 0x6109
        AND _utf8mb4 0x6109 COLLATE utf8mb4_bin < _utf8mb4'a!'
      THEN CASE WHEN _utf8mb4'' COLLATE utf8mb4_bin = _utf8mb4' '
        AND _utf8mb4'a' COLLATE utf8mb4_bin = _utf8mb4'a  ' THEN 1
        WHEN _utf8mb4'' COLLATE utf8mb4_bin < _utf8mb4' '
        AND _utf8mb4 0x6109 COLLATE utf8mb4_bin < _utf8mb4'a '
        AND _utf8mb4'a ' COLLATE utf8mb4_bin < _utf8mb4'a  '
        AND _utf8mb4'a  ' COLLATE utf8mb4_bin < _utf8mb4'a!' THEN 2
        ELSE 0 END ELSE 0 END`
	var order sql.NullInt64
	if q.QueryRowContext(ctx, probe).Scan(&order) != nil {
		return false, sessionError(ctx, ErrStructure)
	}
	if !order.Valid || (order.Int64 != 1 && order.Int64 != 2) {
		return false, nil
	}
	p.noPad = order.Int64 == 2
	p.Index, p.Prefix, p.GroupColumns = idx.name, names, slices.Clone(idx.columns[:2])
	var err error
	p.Shape, err = planHash(p.Shape, "tidb.group_date.v1", idx.name, idx.id, idx.columns, order.Int64)
	return true, err
}

func (p TiDBPlan) datePrefix() bool {
	return p.Spec.TiDBScan != nil && p.Spec.TiDBScan.GroupDatePrefix && len(p.GroupColumns) == 2
}

// Keep original bytes in the cursor and the locked predicate. Normalize
// only equivalent PAD SPACE bounds before comparing and explaining a seek.
func (p TiDBPlan) groupBound(value sql.NullString) sql.NullString {
	if p.datePrefix() && !p.noPad {
		value.String = strings.TrimRight(value.String, " ")
	}
	return value
}

func (p TiDBPlan) groupOrder(value sql.NullString) string {
	if p.datePrefix() && p.noPad {
		return value.String
	}
	return tidbOrderKey(value)
}

func (p TiDBPlan) groupLiteral(value sql.NullString) string {
	if p.datePrefix() && p.noPad && value.Valid {
		return strconv.Quote(value.String)
	}
	return tidbRangeValue(value)
}

// Equal dates are deliberately inclusive. A committed page removes its
// locked rows before a successor is read. A tie can span any number of
// pages, including a checkpoint. Only an empty range closes the group.
func (p TiDBPlan) datePageQuery(pos tidbPosition, limit int, high any) tidbGroupQuery {
	group, date, id := quoted(p.Prefix[0]), quoted(p.Prefix[1]), quoted(p.PK[0].Name)
	pred, args := groupComparison(p.Prefix[0], p.groupBound(pos.fields[0]), false)
	g := p.groupLiteral(pos.fields[0])
	floor := "-inf"
	if pos.id != nil {
		pred += " AND " + date + " >= ?"
		args = append(args, pos.fields[1].String)
		floor = strconv.Quote(pos.fields[1].String)
	}
	cutoff := tidbCutoff(p.Plan)
	pred += " AND " + date + " < ? AND " + id + " <= ?"
	args = append(args, cutoff, high, int64(limit))
	stmt := "SELECT /*+ MAX_EXECUTION_TIME(3000) */ " + date + ", " + id + " FROM " + p.groupSource() + " WHERE " + pred + " ORDER BY " + group + ", " + date + " LIMIT ?"
	return tidbGroupQuery{stmt, args, "[" + g + " " + floor + "," + g + " " + strconv.Quote(cutoff) + ")"}
}
