package periodic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// The physical index ID detects a drop/recreate even with identical DDL.
// Restrict the first implementation to ascending, nonunique, covering
// varchar indexes whose implicit final key is the integer handle.
const tidbGroupSQL = `SELECT s.INDEX_NAME,i.INDEX_ID,s.SEQ_IN_INDEX,s.NON_UNIQUE,s.INDEX_TYPE,
 s.COLLATION,s.IS_VISIBLE,s.SUB_PART,c.COLUMN_NAME,c.COLUMN_TYPE,c.COLLATION_NAME,
 c.CHARACTER_OCTET_LENGTH,c.IS_NULLABLE,c.EXTRA
 FROM information_schema.STATISTICS s
 JOIN information_schema.TIDB_INDEXES i ON i.TABLE_SCHEMA=s.TABLE_SCHEMA
 AND i.TABLE_NAME=s.TABLE_NAME AND i.KEY_NAME=s.INDEX_NAME AND i.SEQ_IN_INDEX=s.SEQ_IN_INDEX
 LEFT JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA=s.TABLE_SCHEMA
 AND c.TABLE_NAME=s.TABLE_NAME AND c.COLUMN_NAME=s.COLUMN_NAME
 WHERE s.TABLE_SCHEMA=? AND s.TABLE_NAME=? AND s.INDEX_NAME<>'PRIMARY'
 ORDER BY s.INDEX_NAME,s.SEQ_IN_INDEX`

type tidbGroupIndex struct {
	name      string
	id        int64
	columns   []TiDBGroupColumn
	invalid   bool
	leading   bool
	nonunique int
}

// Check the actual comparison semantics on the pinned session. A collation
// name alone cannot establish whether the cluster ignores trailing spaces.
// Only fixed identifiers may enter this SQL. Hex 6109 is "a" plus a tab.
func tidbGroupOrderCheck(collation string) string {
	switch collation {
	case "utf8mb4_bin", "utf8_bin", "ascii_bin":
	default:
		return ""
	}
	return fmt.Sprintf(`(COLLATION(_%[1]s'a' COLLATE %[2]s) = '%[2]s'
 AND _%[1]s'' COLLATE %[2]s = _%[1]s' '
 AND _%[1]s'a' COLLATE %[2]s = _%[1]s'a  '
 AND _%[1]s'A' COLLATE %[2]s < _%[1]s'a'
 AND _%[1]s'a' COLLATE %[2]s < _%[1]s 0x6109
 AND _%[1]s 0x6109 COLLATE %[2]s < _%[1]s'a!')`, strings.TrimSuffix(collation, "_bin"), collation)
}

func tidbGroupMetadata(ctx context.Context, q mysqlQuery, p *TiDBPlan, index string, allowDateIndex bool) (bool, error) {
	return tidbCheckedGroupMetadata(ctx, q, p, index, allowDateIndex, nil)
}

type tidbGroupMetadataRow struct {
	name, kind, visible                           string
	order, field, typ, collation, nullable, extra sql.NullString
	id                                            int64
	seq, nonunique                                int
	prefix, width                                 sql.NullInt64
}

func tidbCheckedGroupMetadata(ctx context.Context, q mysqlQuery, p *TiDBPlan, index string, allowDateIndex bool, dateOrder *sql.NullInt64) (bool, error) {
	if !singleISOHandle(p.Plan) || len(p.Spec.Filters) != 0 {
		return false, nil
	}
	t := p.Spec.Target
	rows, err := q.QueryContext(ctx, tidbGroupSQL, t.Schema, t.Table)
	if err != nil {
		return false, sessionError(ctx, ErrStructure)
	}
	defer rows.Close()
	var groupRows []tidbGroupMetadataRow
	for rows.Next() {
		var r tidbGroupMetadataRow
		if rows.Scan(&r.name, &r.id, &r.seq, &r.nonunique, &r.kind, &r.order, &r.visible, &r.prefix, &r.field, &r.typ, &r.collation, &r.width, &r.nullable, &r.extra) != nil {
			return false, ErrStructure
		}
		groupRows = append(groupRows, r)
	}
	if rows.Err() != nil || rows.Close() != nil {
		return false, sessionError(ctx, ErrStructure)
	}
	return tidbApplyGroupMetadata(ctx, q, p, index, allowDateIndex, dateOrder, groupRows)
}

func tidbApplyGroupMetadata(ctx context.Context, q mysqlQuery, p *TiDBPlan, index string, allowDateIndex bool, dateOrder *sql.NullInt64, groupRows []tidbGroupMetadataRow) (bool, error) {
	if !singleISOHandle(p.Plan) || len(p.Spec.Filters) != 0 {
		return false, nil
	}
	datePrefix := p.Spec.TiDBScan != nil && p.Spec.TiDBScan.GroupDatePrefix
	var indexes []*tidbGroupIndex
	for _, r := range groupRows {
		if index != "auto" && index != r.name {
			continue
		}
		if len(indexes) == 0 || indexes[len(indexes)-1].name != r.name {
			indexes = append(indexes, &tidbGroupIndex{name: r.name, id: r.id, nonunique: r.nonunique, leading: allowDateIndex && datePrefix && r.field.String == p.Time.Name})
		}
		idx := indexes[len(indexes)-1]
		col := TiDBGroupColumn{Column: Column{Name: r.field.String, SQLType: r.typ.String, Collation: r.collation.String, MaxBytes: int(r.width.Int64)}, Nullable: r.nullable.String == "YES"}
		if r.id < 1 || r.id != idx.id || r.seq != len(idx.columns)+1 || r.nonunique != idx.nonunique || (r.nonunique != 1 && (!idx.leading || r.nonunique != 0)) || r.kind != "BTREE" || r.order.String != "A" || r.visible != "YES" || r.prefix.Valid ||
			!sessionIdentifier.MatchString(r.name) || !sessionIdentifier.MatchString(col.Name) || !r.typ.Valid || r.typ.String == "" ||
			((!datePrefix || r.seq == 1 || r.seq == 2 && !idx.leading) && (planBaseType(col.SQLType) != "varchar" || col.MaxBytes <= 0 || col.MaxBytes > 3072)) ||
			(r.nullable.String != "YES" && r.nullable.String != "NO") || !r.extra.Valid || r.extra.String != "" {
			idx.invalid = true
		}
		idx.columns = append(idx.columns, col)
	}
	// Keep the original preference for an eligible group/date index.
	// Both paths consume the same catalog read.
	var leading *tidbGroupIndex
	for _, idx := range indexes {
		if idx.leading {
			if leading == nil && !idx.invalid && len(idx.columns) <= 16 && idx.columns[0].Column == p.Time {
				leading = idx
			}
			continue
		}
		if idx.invalid || len(idx.columns) < 2 || len(idx.columns) > 16 || (!datePrefix && len(idx.columns) != 4) || idx.columns[1].Column != p.Time {
			continue
		}
		if datePrefix {
			ok, err := p.bindDatePrefix(ctx, q, idx, dateOrder)
			if ok || err != nil {
				return ok, err
			}
			continue
		}
		names := make([]string, 0, 4)
		var checks []string
		for _, c := range idx.columns {
			check := tidbGroupOrderCheck(c.Collation)
			if check == "" {
				break
			}
			if !slices.Contains(checks, check) {
				checks = append(checks, check)
			}
			if !slices.Contains(names, c.Name) {
				names = append(names, c.Name)
			}
		}
		if len(names) != 4 {
			continue
		}
		var verified sql.NullInt64
		if q.QueryRowContext(ctx, "SELECT "+strings.Join(checks, " AND ")).Scan(&verified) != nil {
			return false, sessionError(ctx, ErrStructure)
		}
		if !verified.Valid || verified.Int64 != 1 {
			return false, nil
		}
		var err error
		p.Index, p.Prefix, p.GroupColumns = idx.name, names, idx.columns
		p.Shape, err = planHash(p.Shape, "tidb.grouped.v1", idx.name, idx.id, idx.columns)
		return true, err
	}
	if leading != nil {
		return p.bindDatePrefix(ctx, q, leading, dateOrder)
	}
	return false, nil
}

func (p TiDBPlan) digest() (string, error) {
	if p.DateWindow != nil {
		if !p.DateWindow.valid(p) {
			return "", ErrPlan
		}
		return planHash(p.Version, p.Spec, p.Shape, p.HighKey, p.Index, p.Prefix, p.GroupColumns, p.Fallback, p.Count.State, p.Count.Rows, "history-v1", *p.DateWindow)
	}
	if p.Spec.TiDBScan == nil {
		return planHash(p.Version, p.Spec, p.Shape, p.HighKey)
	}
	return planHash(p.Version, p.Spec, p.Shape, p.HighKey, p.Index, p.Prefix, p.GroupColumns, p.Fallback, p.Count.State, p.Count.Rows)
}

var errTiDBIndexPlan = errors.New("periodic: ordered TiDB index range unavailable")
var errTiDBGroups = errors.New("periodic: TiDB group limit exceeded")

// When probing the high group, obtain the validated column name before
// reading the ceiling. In both orders the catalog is read only once.
func (p TiDBPlan) groupCandidate(ctx context.Context, c *sql.Conn, v TiDBPreview) (*TiDBPlan, error) {
	if p.Spec.TiDBScan.GroupIndex == "" {
		return nil, nil
	}
	ok, err := tidbGroupMetadata(ctx, c, &p, p.Spec.TiDBScan.GroupIndex, v.AllowDateIndex)
	if err != nil || !ok {
		return nil, err
	}
	return &p, nil
}

// Probe the complete group cardinality before counting, even if the first
// group alone meets the cap. Only eligibility failures allow a pre-bind
// fallback. A query failure, identity error or timeout always ends preview.
func (p *TiDBPlan) chooseScan(ctx context.Context, c *sql.Conn, l *tidbLimiter, capRows int64, preview TiDBPreview, candidate *TiDBPlan) error {
	cfg := p.Spec.TiDBScan
	if cfg.GroupIndex != "" {
		if candidate == nil {
			p.Fallback = "index_ineligible"
		} else {
			err := candidate.countGroups(ctx, c, l, capRows, preview)
			switch {
			case err == nil:
				*p = *candidate
				return nil
			case errors.Is(err, errTiDBGroups):
				p.Fallback = "group_limit"
			case errors.Is(err, errTiDBIndexPlan):
				p.Fallback = "index_plan"
			default:
				return err
			}
		}
		if !cfg.AllowPrimary || preview.History != nil {
			return ErrPlan
		}
	}
	if p.HighKey == nil {
		p.Count.State = "exact"
		return nil
	}
	prefix := preview.PrefixRows
	if prefix == 0 {
		prefix = cfg.PageRows
	}
	return countISOPrefix(ctx, c, p, min(prefix, cfg.PageRows), capRows, l)
}

func (p *TiDBPlan) countGroups(ctx context.Context, q mysqlQuery, l *tidbLimiter, capRows int64, preview TiDBPreview) error {
	if p.HighKey == nil {
		p.Count.State = "exact"
		return nil
	}
	budget := p.Spec.TiDBScan.ProbeTimeout
	if preview.GroupDiscoveryTimeout != 0 {
		budget = preview.GroupDiscoveryTimeout
	}
	probe, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	rotate := preview.History != nil && capRows == 1 && p.datePrefix() && (len(p.GroupColumns) == 2 || p.UsesDateIndex()) && tidbISO(p.Plan) && len(p.Spec.Filters) == 0
	var groups []tidbPosition
	if !rotate {
		var done bool
		var err error
		groups, done, err = p.previewGroupSet(probe, q, l, capRows, &preview)
		if done || err != nil {
			return err
		}
	}
	var witness *tidbPosition
	if len(groups) == 0 {
		var previous *tidbPosition
		triedReverse := false
		for {
			pos, err := p.nextGroup(probe, q, l, previous, &preview, witness)
			if err != nil {
				return err
			}
			if pos == nil {
				break
			}
			groups = append(groups, *pos)
			if rotate {
				if !triedReverse && !pos.lastPreview && pos.fields[0].Valid && len(p.GroupColumns) == 2 {
					triedReverse = true
					limit := preview.FirstGroupReadTimeout
					if limit <= 0 {
						limit = l.statement
					}
					start := len(groups)
					complete, err := p.reverseGroups(probe, q, l, *pos, limit, func(group sql.NullString) {
						var g tidbPosition
						g.fields[0] = group
						groups = append(groups, g)
					})
					if err != nil {
						return err
					}
					if complete {
						slices.Reverse(groups[start:])
						for i := start; i < len(groups); i++ {
							groups[i].ordinal = i + 1
						}
						break
					}
				}
				previous = pos
				if pos.lastPreview {
					break
				}
				continue
			}
			reverse := preview.ReverseProgressTail && preview.UseProgressTailBudget && preview.UseRemainingGroupBudget
			if reverse && preview.ProbeFirstDate && pos.ordinal == 1 && !pos.lastPreview && preview.FirstGroup != nil &&
				!preview.FirstGroup.dateOnly && !preview.FirstGroup.progress && len(p.GroupColumns) == 2 {
				// Move the same narrow date probe ahead of the tail, at most
				// once. A miss still requires the unrestricted first page.
				if date := preview.FirstGroup.probeDate(*p, *pos, capRows); date.Valid {
					preview.ProbeFirstDate = false
					first := *pos
					first.probeDate = date
					page, err := p.previewDateSubset(probe, q, l, first)
					if err != nil {
						return err
					}
					if len(page) == 1 {
						hit, err := p.decodePosition(page[0])
						if err != nil {
							return err
						}
						witness = &hit
					}
				}
			}
			// After a hit we need cardinality only. Keep the ascending prefix
			// through the witness for countProgress and its page plan checks.
			if reverse && witness != nil && witness.id != nil && witness.ordinal == pos.ordinal {
				complete, err := p.reverseProgressTail(probe, q, l, *witness, preview.FirstGroupReadTimeout)
				if err != nil {
					return err
				}
				if complete {
					break
				}
			}
			if pos.ordinal == 1 && capRows == 1 && preview.ProbeProgress && preview.FirstGroup != nil &&
				preview.FirstGroup.progress && p.firstGroup.Valid && pos.fields[0] == p.firstGroup &&
				preview.FirstGroup.forPlan(*p) == p.firstGroup && !pos.emptyPreview {
				if later := preview.FirstGroup.later; reverse && preview.ProbeLaterGroup && !pos.lastPreview &&
					p.simpleGroup(later).Valid && p.groupOrder(later) > p.groupOrder(pos.fields[0]) {
					fresh, hit, err := p.discoverLaterGroup(probe, q, l, *pos, later, preview.FirstGroupReadTimeout)
					if err != nil {
						return err
					}
					if fresh != nil {
						groups, witness = fresh, hit
						if hit != nil {
							p.rememberSuccessors(fresh)
						}
						break
					}
				}
				witness = &tidbPosition{}
			}
			previous = pos
			if pos.lastPreview {
				break
			}
		}
	}
	if probe.Err() != nil {
		return probe.Err()
	}
	cancel()
	if rotate && len(groups) >= 1 {
		return p.countDateWindow(ctx, q, l, groups, *preview.History)
	}
	if witness != nil && witness.id != nil {
		p.rememberGroupBounds(groups)
		return p.countProgress(ctx, q, l, groups, *witness)
	}
	checkedSuccessor := false
	for _, pos := range groups {
		// A full group can cross a large deleted prefix even when no rows
		// remain. Spend only unused preview time on the unrestricted
		// read. A narrow probe or a later group never gets this allowance.
		dateIndex := preview.UseRemainingDateIndexBudget && preview.ProbeDateIndex && p.UsesDateIndex()
		if preview.UseRemainingGroupBudget && capRows == 1 && pos.ordinal == 1 && !pos.emptyPreview && (len(p.GroupColumns) == 2 || dateIndex) {
			if end, ok := ctx.Deadline(); ok {
				pos.fullPreview = min(10*time.Second, time.Until(end).Truncate(time.Millisecond))
			}
		}
		if preview.ProbeFirstDate {
			pos.probeDate = preview.FirstGroup.probeDate(*p, pos, capRows)
			if len(groups) == 1 && capRows == 1 && preview.UseRemainingGroupBudget {
				pos.unorderedCount = preview.UnorderedSingleGroupCount && preview.FirstGroup.canCountUnordered(*p, pos) ||
					preview.UnorderedFirstRangeCount && p.canCountFirstRange(pos, dateIndex)
			}
		}
		for {
			limit := int(min(int64(l.config.PageRows), capRows-p.Count.Rows))
			page, err := p.groupPage(ctx, q, l, pos, limit, true)
			if err != nil {
				return err
			}
			if len(page) == 0 {
				break
			}
			p.Count.Rows += int64(len(page))
			pos, err = p.decodePosition(page[len(page)-1])
			if err != nil {
				return err
			}
			// A cap of one can otherwise bind a first-page-only plan.
			// Test a real successor before allowing the first write.
			if !checkedSuccessor && (p.datePrefix() || p.Count.Rows == capRows || len(page) < limit) {
				continuation, err := p.groupQuery(pos, l.config.PageRows)
				if err != nil {
					return err
				}
				if err = continuation.explain(ctx, q, l, *p); err != nil {
					return err
				}
			}
			checkedSuccessor = true
			// A preview cannot delete a page to consume a same-date tie.
			// A full page therefore proves only a lower bound.
			if p.Count.Rows == capRows || p.datePrefix() && len(page) == limit {
				p.rememberGroupBounds(groups)
				p.Count.State = "at_least"
				return nil
			}
			if len(page) < limit {
				break
			}
		}
	}
	p.Count.State = "exact"
	return nil
}

// A bounded probe already observed this row inside the fresh high key
// and before the cutoff. Preserve the page plans up to the hit and check
// a real continuation. The witness is neither a cursor nor proof that
// earlier ranges are empty. Execution must read those ranges from scratch.
func (p *TiDBPlan) countProgress(ctx context.Context, q mysqlQuery, l *tidbLimiter, groups []tidbPosition, hit tidbPosition) error {
	if hit.ordinal < 1 || hit.ordinal > len(groups) || hit.fields[0] != groups[hit.ordinal-1].fields[0] {
		return ErrCandidate
	}
	for _, pos := range groups[:hit.ordinal] {
		page, err := p.groupQuery(pos, 1)
		if err != nil {
			return err
		}
		if err = page.explain(ctx, q, l, *p); err != nil {
			return err
		}
	}
	row, err := p.decodePosition(hit.cursor())
	if err != nil {
		return err
	}
	continuation, err := p.groupQuery(row, l.config.PageRows)
	if err != nil {
		return err
	}
	if err = continuation.explain(ctx, q, l, *p); err != nil {
		return err
	}
	p.Count.State, p.Count.Rows, p.probeHit = "at_least", 1, true
	if hit.ordinal > 1 && len(p.successorSplits) == len(groups) && p.successorSplits[hit.ordinal-1] == hit.fields[0] {
		p.successorPage = hit.ordinal
	}
	return nil
}

func planTiDBScan(ctx context.Context, c *sql.Conn, base Plan, count CountRequest, preview TiDBPreview, verified bool) (TiDBPlan, error) {
	if !singleISOHandle(base) {
		return TiDBPlan{}, ErrPlan
	}
	l := newTiDBLimiter(base.Spec.TiDBScan, min(count.Timeout, 3*time.Second), nil)
	p := TiDBPlan{Plan: base, ScanStats: &l.stats}
	if preview.UnorderedFirstRangeCount || preview.UnorderedSingleGroupCount || preview.History != nil {
		l.countProbe = &tidbCountProbe{stage: "bounds"}
		p.countProbe = l.countProbe
	}
	p.Count = Count{At: time.Now().UTC(), State: "unavailable"}
	var candidate *TiDBPlan
	var err error
	var group string
	if preview.ProbeHighGroup {
		candidate, err = p.groupCandidate(ctx, c, preview)
		if err != nil {
			return p, err
		}
		if candidate != nil && len(candidate.GroupColumns) == 2 {
			group = candidate.GroupColumns[0].Name
		}
	}
	if err = preview.bounds(ctx, c, &p, l, verified, group); err != nil {
		return p, err
	}
	if verified {
		l.noteCountProbe("shape")
	} else {
		l.noteCountProbe("unverified")
	}
	if !preview.ProbeHighGroup {
		candidate, err = p.groupCandidate(ctx, c, preview)
	} else if candidate != nil {
		candidate.HighKey, candidate.highGroup = p.HighKey, p.highGroup
		if verified && group != "" && len(p.HighKey) == 1 {
			candidate.firstGroup = preview.FirstGroup.forPlan(*candidate)
			candidate.dateOnly = candidate.firstGroup.Valid && preview.FirstGroup.dateOnly
		}
		p.highGroup = sql.NullString{}
	}
	if candidate != nil && (len(candidate.GroupColumns) == 2 || (preview.ProbeDateIndex || preview.History != nil) && candidate.UsesDateIndex()) {
		candidate.firstRead = preview.FirstGroupReadTimeout
		if !verified && candidate.UsesDateIndex() {
			preview.FirstGroup = nil
		}
	}
	if err == nil {
		preview.UseRemainingGroupBudget = verified && preview.UseRemainingGroupBudget
		preview.UnorderedFirstRangeCount = verified && preview.UnorderedFirstRangeCount
		err = p.chooseScan(ctx, c, l, count.Cap, preview, candidate)
	}
	if err != nil || ctx.Err() != nil {
		p.Count.State = "unavailable"
		if err == nil || errors.Is(err, ErrCandidate) {
			err = sessionError(ctx, ErrCount)
		}
		return p, err
	}
	// Keep only the local deadline of a verified, positive one-row
	// preview. A persisted plan cannot donate unused time to execution.
	groupHit := len(p.GroupColumns) == 2 && p.firstGroup.Valid
	dateHit := p.UsesDateIndex() && preview.UseRemainingDateIndexBudget
	if verified && preview.UseRemainingGroupBudget && p.probeHit && (groupHit || dateHit) {
		p.previewDeadline, _ = ctx.Deadline()
	}
	p.Digest, err = p.digest()
	return p, err
}
