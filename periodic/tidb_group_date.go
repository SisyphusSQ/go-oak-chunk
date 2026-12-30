package periodic

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Older TiDB clusters can compare binary VARCHARs byte for byte.
// Require the session to demonstrate one complete, known ordering.
const tidbDateOrdering = `CASE WHEN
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

// A date prefix does not depend on the types or the order of equal-date
// suffixes. Bind all of them to detect a different access path on resume.
func (p *TiDBPlan) bindDatePrefix(ctx context.Context, q mysqlQuery, idx *tidbGroupIndex, checkedOrder *sql.NullInt64) (bool, error) {
	names := make([]string, 0, len(idx.columns))
	for _, col := range idx.columns {
		if slices.Contains(names, col.Name) {
			return false, nil
		}
		names = append(names, col.Name)
	}
	if idx.columns[0].Collation != "utf8mb4_bin" || !idx.leading && idx.columns[1].Collation != "utf8mb4_bin" {
		return false, nil
	}
	var order sql.NullInt64
	if checkedOrder != nil {
		order = *checkedOrder
	} else if q.QueryRowContext(ctx, "SELECT "+tidbDateOrdering).Scan(&order) != nil {
		return false, sessionError(ctx, ErrStructure)
	}
	if !order.Valid || (order.Int64 != 1 && order.Int64 != 2) {
		return false, nil
	}
	p.noPad = order.Int64 == 2
	var err error
	if idx.leading {
		p.Index, p.Prefix, p.GroupColumns = idx.name, names, slices.Clone(idx.columns[:1])
		p.Shape, err = planHash(p.Shape, "tidb.date_index.v1", idx.name, idx.id, idx.columns, idx.nonunique, order.Int64)
		return true, err
	}
	p.Index, p.Prefix, p.GroupColumns = idx.name, names, slices.Clone(idx.columns[:2])
	p.Shape, err = planHash(p.Shape, "tidb.group_date.v1", idx.name, idx.id, idx.columns, order.Int64)
	return true, err
}

// UsesDateIndex reports a single date range with no grouping column.
func (p TiDBPlan) UsesDateIndex() bool {
	return p.Spec.TiDBScan != nil && p.Spec.TiDBScan.GroupDatePrefix && len(p.GroupColumns) == 1 && p.GroupColumns[0].Column == p.Time
}

func (p TiDBPlan) datePrefix() bool {
	return p.UsesDateIndex() || p.Spec.TiDBScan != nil && p.Spec.TiDBScan.GroupDatePrefix && len(p.GroupColumns) == 2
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

// A covering date-leading index is one ordered range. The handle bounds
// the snapshot but is not part of the requested secondary order. Reread
// ties after each confirmed page, regardless of any suffix column types.
func (p TiDBPlan) dateIndexQuery(pos tidbPosition, limit int, high any) tidbGroupQuery {
	return p.dateIndexPage(pos, limit, high, true)
}

func (p TiDBPlan) dateIndexPage(pos tidbPosition, limit int, high any, ordered bool) tidbGroupQuery {
	date, id := quoted(p.Time.Name), quoted(p.PK[0].Name)
	floor, pred := "-inf", ""
	var args []any
	start := pos.probeDate
	if w := p.DateWindow; w != nil {
		start = sql.NullString{String: w.Start, Valid: w.Start != ""}
	}
	if pos.id != nil {
		start = pos.fields[1]
	}
	if start.Valid {
		pred = date + " >= ? AND "
		args = append(args, start.String)
		floor = strconv.Quote(start.String)
	}
	cutoff := tidbCutoff(p.Plan)
	if w := p.DateWindow; w != nil {
		cutoff = w.Before
	}
	pred += date + " < ? AND " + id + " <= ?"
	args = append(args, cutoff, high, int64(limit))
	order := ""
	if ordered {
		order = " ORDER BY " + date
	}
	stmt := p.datePageSelect(pos) + date + ", " + id + " FROM " + p.groupSource() + " WHERE " + pred + order + " LIMIT ?"
	return tidbGroupQuery{stmt, args, "[" + floor + "," + strconv.Quote(cutoff) + ")"}
}

func (p TiDBPlan) firstPageReadTimeout(pos tidbPosition) time.Duration {
	if pos.id == nil && p.datePrefix() {
		if pos.ordinal == 1 && p.firstRead > 0 {
			if !pos.probeDate.Valid && pos.fullPreview > p.firstRead {
				return pos.fullPreview
			}
			return p.firstRead
		}
		if !p.UsesDateIndex() {
			if pos.ordinal > 1 && p.continued && pos.pageBudget > 5*time.Second && pos.pageBudget <= 8*time.Second {
				return pos.pageBudget
			}
			return p.Spec.TiDBScan.FirstPageReadTimeout
		}
	}
	return 0
}

func (p TiDBPlan) datePageSelect(pos tidbPosition) string {
	hint := "3000"
	if pos.id != nil && p.continued {
		hint = "5000"
	} else if d := p.firstPageReadTimeout(pos); d > 0 {
		hint = strconv.FormatInt(d.Milliseconds(), 10)
	}
	return "SELECT /*+ MAX_EXECUTION_TIME(" + hint + ") */ "
}

// Equal dates are deliberately inclusive. A committed page removes its
// locked rows before a successor is read. A tie can span any number of
// pages, including a checkpoint. Only an empty range closes the group.
func (p TiDBPlan) datePageQuery(pos tidbPosition, limit int, high any, ordered bool) tidbGroupQuery {
	group, date, id := quoted(p.Prefix[0]), quoted(p.Prefix[1]), quoted(p.PK[0].Name)
	pred, args := groupComparison(p.Prefix[0], p.groupBound(pos.fields[0]), false)
	g := p.groupLiteral(pos.fields[0])
	floor := "-inf"
	start := pos.probeDate
	if w := p.DateWindow; w != nil {
		start = sql.NullString{String: w.Start, Valid: w.Start != ""}
	}
	if pos.id != nil {
		start = pos.fields[1]
	}
	if start.Valid {
		pred += " AND " + date + " >= ?"
		args = append(args, start.String)
		floor = strconv.Quote(start.String)
	}
	cutoff := tidbCutoff(p.Plan)
	if w := p.DateWindow; w != nil {
		cutoff = w.Before
	}
	pred += " AND " + date + " < ? AND " + id + " <= ?"
	args = append(args, cutoff, high, int64(limit))
	stmt := p.datePageSelect(pos) + date + ", " + id + " FROM " + p.groupSource() + " WHERE " + pred
	if ordered {
		stmt += " ORDER BY " + group + ", " + date
	}
	stmt += " LIMIT ?"
	return tidbGroupQuery{stmt, args, "[" + g + " " + floor + "," + g + " " + strconv.Quote(cutoff) + ")"}
}
