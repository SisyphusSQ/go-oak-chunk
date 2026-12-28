package periodic

import "database/sql"

// TiDBFirstGroup is an opaque split point for the first non-NULL seek.
// It contains no continuation key and cannot authorize a read or a write.
type TiDBFirstGroup struct {
	target               Target
	shape, index, column string
	split, date          sql.NullString
}

// FirstGroupHint extracts a probe hint from a confirmed first-group row of
// an earlier multi-group plan. The caller must verify the completed run,
// binding, and receipt. A nil result retains the ordinary discovery path.
func (p TiDBPlan) FirstGroupHint(c Cursor) *TiDBFirstGroup {
	if !p.datePrefix() || len(p.GroupColumns) != 2 || len(p.PK) != 1 || len(p.HighKey) != 1 ||
		p.ScanStats == nil || p.ScanStats.Groups < 2 || p.ScanStats.Groups > int64(p.Spec.TiDBScan.MaxGroups) ||
		!tidbValidSpec(p.Spec) || p.Version != string(TiDBTuple) || p.Spec.Target.TableID == "" ||
		p.Index == "" || p.Shape == "" || p.Digest == "" || p.Digest != c.Digest || c.Version != p.Version ||
		c.Number <= 0 || c.Confirmed <= 0 || c.RunID == "" {
		return nil
	}
	if digest, err := p.digest(); err != nil || digest != p.Digest {
		return nil
	}
	pos, err := p.decodePosition(c)
	if err != nil || pos.ordinal != 1 || pos.id == nil || !p.simpleGroup(pos.fields[0]).Valid {
		return nil
	}
	h := &TiDBFirstGroup{target: p.Spec.Target, shape: p.Shape, index: p.Index, column: p.GroupColumns[0].Name, split: pos.fields[0]}
	// A fast subset probe says nothing about the cost of scanning the
	// deleted prefix again. Keep the probe after more than a page of
	// confirmed work in this first group. Neither signal grants a skip.
	if p.ScanStats.MaxLatency >= tidbSlowScan || c.Confirmed > int64(p.Spec.TiDBScan.PageRows) {
		h.date = pos.fields[1]
	}
	return h
}

func (h *TiDBFirstGroup) forPlan(p TiDBPlan) sql.NullString {
	if h == nil || h.target != p.Spec.Target || p.Shape != h.shape || p.Index != h.index ||
		len(p.GroupColumns) != 2 || h.column != p.GroupColumns[0].Name {
		return sql.NullString{}
	}
	return p.simpleGroup(h.split)
}

// A fresh hit in a subset proves existence, never absence. No historical
// value can become a lower bound on a run or an exact count.
func (h *TiDBFirstGroup) probeDate(p TiDBPlan, pos tidbPosition, capRows int64) sql.NullString {
	if h == nil || !h.date.Valid || capRows != 1 || pos.ordinal != 1 || pos.id != nil || pos.emptyPreview ||
		!p.firstGroup.Valid || pos.fields[0] != p.firstGroup || h.forPlan(p) != p.firstGroup {
		return sql.NullString{}
	}
	if ok, err := tidbEligibleDate(h.date, p.Plan); err != nil || !ok {
		return sql.NullString{}
	}
	return h.date
}
