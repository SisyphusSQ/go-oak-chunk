package periodic

import (
	"database/sql"
	"time"
)

// TiDBFirstGroup is an opaque split point for the first non-NULL seek.
// It contains no continuation key and cannot authorize a read or a write.
type TiDBFirstGroup struct {
	target               Target
	shape, index, column string
	split, date, later   sql.NullString
	dateIndex            bool
	dateOnly             bool
	singleEnd            bool
	progress             bool
}

// FirstGroupHint extracts a probe hint from a confirmed first-group row of
// an earlier multi-group plan. The caller must verify the completed run,
// binding, and receipt. A nil result retains the ordinary discovery path.
func (p TiDBPlan) FirstGroupHint(c Cursor) *TiDBFirstGroup {
	if !p.datePrefix() || len(p.GroupColumns) != 2 || p.ScanStats == nil || p.ScanStats.Groups < 2 || p.ScanStats.Groups > int64(p.Spec.TiDBScan.MaxGroups) {
		return nil
	}
	return p.confirmedFirstRow(c, false)
}

// SingleGroupDateHint opts a verified single-group receipt into a
// positive-only first date probe. Keep ordinary group discovery. The
// caller must check the completed run and receipt as for FirstGroupHint.
func (p TiDBPlan) SingleGroupDateHint(c Cursor) *TiDBFirstGroup {
	if !p.datePrefix() || len(p.GroupColumns) != 2 || p.ScanStats == nil || p.ScanStats.Groups != 1 {
		return nil
	}
	h := p.confirmedFirstRow(c, false)
	if h == nil || !h.date.Valid {
		return nil
	}
	h.dateOnly = true
	return h
}

// SingleGroupEndHint returns the previous calendar cutoff as a positive
// probe for one newly eligible day. Verify the completed run and receipt
// before calling it. A group end contains no date or continuation key.
func (p TiDBPlan) SingleGroupEndHint(c Cursor) *TiDBFirstGroup {
	if !p.datePrefix() || len(p.GroupColumns) != 2 || !tidbISO(p.Plan) || p.GroupColumns[1].Column != p.Time ||
		p.ScanStats == nil || p.ScanStats.Groups != 1 ||
		p.Count.State != "at_least" || p.Count.Rows != 1 || c.Confirmed <= int64(p.Spec.TiDBScan.PageRows) {
		return nil
	}
	pos, ok := p.confirmedHintPosition(c)
	if !ok || pos.id != nil || pos.ordinal != 1 || !p.simpleGroup(pos.fields[0]).Valid ||
		c.Partition != "" || c.Number < 3 || (c.Confirmed-1)/int64(p.Spec.TiDBScan.PageRows) >= int64(c.Number-1) {
		return nil
	}
	return &TiDBFirstGroup{
		target: p.Spec.Target, shape: p.Shape, index: p.Index, column: p.GroupColumns[0].Name,
		split: pos.fields[0], date: sql.NullString{String: tidbCutoff(p.Plan), Valid: true},
		dateOnly: true, singleEnd: true,
	}
}

// DateIndexHint is an optional existence probe for a single date range.
// As with FirstGroupHint, supply only an authenticated plan and receipt.
func (p TiDBPlan) DateIndexHint(c Cursor) *TiDBFirstGroup {
	if !p.UsesDateIndex() || p.ScanStats == nil || p.ScanStats.Groups != 0 {
		return nil
	}
	return p.confirmedFirstRow(c, true)
}

// ProgressGroupHint extracts group names only, never a date or continuation
// bound. The caller must verify the completed run and receipt as for
// FirstGroupHint. A later group also needs a verified earlier split for
// this same table shape. Never substitute the later group for the first.
func (p TiDBPlan) ProgressGroupHint(c Cursor, earlier *TiDBFirstGroup) *TiDBFirstGroup {
	return p.GroupProgress(c).FirstGroupHint(earlier)
}

// TiDBGroupProgress retains just the verified group and index binding.
// It contains no handle, date, plan snapshot or serialized cursor.
type TiDBGroupProgress struct {
	target       Target
	shape, index string
	column       TiDBGroupColumn
	group        sql.NullString
	later        bool
	multiSeek    bool
}

// GroupProgress validates a confirmed group end or later position. Use
// this form to check consecutive completed runs without interpreting
// cursor bytes in the controller. A nil result breaks the chain.
func (p TiDBPlan) GroupProgress(c Cursor) *TiDBGroupProgress {
	if !p.datePrefix() || len(p.GroupColumns) != 2 || p.ScanStats == nil ||
		p.ScanStats.Groups < 2 || p.ScanStats.Groups > int64(p.Spec.TiDBScan.MaxGroups) ||
		c.Confirmed <= int64(p.Spec.TiDBScan.PageRows) {
		return nil
	}
	pos, ok := p.confirmedHintPosition(c)
	if !ok || int64(pos.ordinal) > p.ScanStats.Groups {
		return nil
	}
	split := p.simpleGroup(pos.fields[0])
	if !split.Valid || pos.ordinal == 1 && pos.id != nil {
		return nil
	}
	return &TiDBGroupProgress{target: p.Spec.Target, shape: p.Shape, index: p.Index, column: p.GroupColumns[0], group: split, later: pos.ordinal > 1, multiSeek: pos.ordinal > 2}
}

// FirstGroupHint returns the split from a first group end, or checks the
// preceding verified split for a later position. Never cross a missing,
// incompatible or unverified step.
func (g *TiDBGroupProgress) FirstGroupHint(earlier *TiDBFirstGroup) *TiDBFirstGroup {
	if g == nil || !g.group.Valid {
		return nil
	}
	split := g.group
	var later sql.NullString
	if g.later {
		// Both values are simple ASCII with no spaces, so the admitted
		// binary collations agree on the strict ordering.
		if !earlier.matches(g.target, g.shape, g.index, g.column.Name) || earlier.dateOnly ||
			!simpleGroupValue(g.column, earlier.split).Valid || earlier.split.String >= split.String {
			return nil
		}
		split = earlier.split
		// An adjacent group needs only one forward seek. Avoid an
		// extra probe unless the last run crossed at least two groups.
		if g.multiSeek {
			later = g.group
		}
	}
	return &TiDBFirstGroup{target: g.target, shape: g.shape, index: g.index, column: g.column.Name, split: split, later: later, progress: true}
}

func (p TiDBPlan) confirmedHintPosition(c Cursor) (tidbPosition, bool) {
	if len(p.PK) != 1 || len(p.HighKey) != 1 || !tidbValidSpec(p.Spec) || p.Version != string(TiDBTuple) || p.Spec.Target.TableID == "" ||
		p.Index == "" || p.Shape == "" || p.Digest == "" || p.Digest != c.Digest || c.Version != p.Version ||
		c.Number <= 0 || c.Confirmed <= 0 || c.RunID == "" {
		return tidbPosition{}, false
	}
	if digest, err := p.digest(); err != nil || digest != p.Digest {
		return tidbPosition{}, false
	}
	pos, err := p.decodePosition(c)
	return pos, err == nil
}

func (p TiDBPlan) confirmedFirstRow(c Cursor, single bool) *TiDBFirstGroup {
	pos, ok := p.confirmedHintPosition(c)
	if !ok || pos.ordinal != 1 || pos.id == nil || !single && !p.simpleGroup(pos.fields[0]).Valid {
		return nil
	}
	h := &TiDBFirstGroup{target: p.Spec.Target, shape: p.Shape, index: p.Index, column: p.GroupColumns[0].Name, split: pos.fields[0], dateIndex: single}
	// A fast subset probe says nothing about the cost of scanning the
	// deleted prefix again. Keep the probe after more than a page of
	// confirmed work in this first group. Neither signal grants a skip.
	if p.ScanStats.MaxLatency >= tidbSlowScan || c.Confirmed > int64(p.Spec.TiDBScan.PageRows) {
		h.date = pos.fields[1]
	} else if single {
		return nil
	}
	return h
}

func (h *TiDBFirstGroup) matches(target Target, shape, index, column string) bool {
	return h != nil && !h.dateIndex && h.target == target && h.shape == shape && h.index == index && h.column == column
}

func (h *TiDBFirstGroup) forPlan(p TiDBPlan) sql.NullString {
	if len(p.GroupColumns) != 2 || !h.matches(p.Spec.Target, p.Shape, p.Index, p.GroupColumns[0].Name) {
		return sql.NullString{}
	}
	return p.simpleGroup(h.split)
}

// A fresh hit in a subset proves existence, never absence. No historical
// value can become a lower bound on a run or an exact count.
func (h *TiDBFirstGroup) probeDate(p TiDBPlan, pos tidbPosition, capRows int64) sql.NullString {
	if h == nil || !h.date.Valid || capRows != 1 || pos.ordinal != 1 || pos.id != nil || pos.emptyPreview {
		return sql.NullString{}
	}
	if h.dateIndex {
		if !p.UsesDateIndex() || p.firstRead == 0 || pos.fields[0].Valid || h.target != p.Spec.Target || h.shape != p.Shape || h.index != p.Index || h.column != p.Time.Name {
			return sql.NullString{}
		}
	} else if !p.firstGroup.Valid || pos.fields[0] != p.firstGroup || h.forPlan(p) != p.firstGroup {
		return sql.NullString{}
	}
	// A fresh high-group seek must have ruled out every other group.
	// Do not spend a query on an unchanged cutoff or a wider gap.
	if h.singleEnd && (!h.dateOnly || !pos.lastPreview || p.groupHint() != h.split ||
		!tidbISO(p.Plan) || len(p.GroupColumns) != 2 || p.GroupColumns[1].Column != p.Time ||
		p.dateBoundary().AddDate(0, 0, -1).Format(time.DateOnly) != h.date.String) {
		return sql.NullString{}
	}
	if ok, err := tidbEligibleDate(h.date, p.Plan); err != nil || !ok {
		return sql.NullString{}
	}
	return h.date
}
