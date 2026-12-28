package periodic

import (
	"context"
	"slices"
	"strings"
)

// MySQLBoundedVersion has a different cursor encoding and ordering contract
// from the numeric span scanner. It cannot resume a v1 cursor.
const MySQLBoundedVersion = "mysql.bounded.v1"

func scanPrefix(s Spec, index []string, pk string) ([]string, bool) {
	if len(index) > 0 && strings.EqualFold(index[len(index)-1], pk) {
		index = index[:len(index)-1]
	}
	if len(index) < 2 || len(index) > 4 || !strings.EqualFold(index[len(index)-1], s.TimeColumn) {
		return nil, false
	}
	seen := map[string]bool{strings.ToLower(pk): true, strings.ToLower(s.TimeColumn): true}
	for _, key := range index[:len(index)-1] {
		name := strings.ToLower(key)
		if seen[name] {
			return nil, false
		}
		seen[name] = true
	}
	for _, f := range s.Filters {
		if !seen[strings.ToLower(f.Field)] {
			return nil, false
		}
	}
	return index[:len(index)-1], true
}

// Only choose a secondary index if every read column is in the leaf.
// InnoDB appends the single PRIMARY to a secondary key when absent.
// Limit prefix arity to bound lexicographic predicates and durable state.
func inspectBounded(ctx context.Context, q mysqlQuery, s Spec, fields int) (Plan, error) {
	indexes, err := planIndexes(ctx, q, s.Target, fields)
	if err != nil || len(indexes["PRIMARY"]) != 1 {
		return Plan{}, sessionError(ctx, ErrStructure)
	}
	name := indexes["PRIMARY"][0]
	candidates := make(map[string][]string)
	var extra []string
	if !s.Target.unixClock() {
		for idx, cols := range indexes {
			prefix, ok := scanPrefix(s, cols, name)
			if !ok {
				continue
			}
			candidates[idx] = prefix
			extra = append(extra, prefix...)
		}
	}
	slices.Sort(extra)
	cols, err := planColumnsFor(ctx, q, s, slices.Compact(extra))
	if err != nil {
		return Plan{}, sessionError(ctx, err)
	}
	keys, err := mysqlPlanKeys(s, []string{name}, cols)
	if err != nil {
		return Plan{}, err
	}
	s.CutoffUTC = s.CutoffUTC.UTC()
	s.Filters = slices.Clone(s.Filters)
	for i := range s.Filters {
		s.Filters[i].Values = slices.Clone(s.Filters[i].Values)
	}
	stamp := cols[strings.ToLower(s.TimeColumn)]
	p := Plan{Spec: s, Version: MySQLBoundedVersion, Time: stamp.Column, PK: keys, Index: "PRIMARY", ScanOrder: slices.Clone(keys)}
	if !p.validMySQLClockRule() {
		return Plan{}, ErrStructure
	}
	if stamp.Nullable == "NO" {
		for idx, prefix := range candidates {
			if p.Index != "PRIMARY" && (len(prefix) > len(p.Prefix) || len(prefix) == len(p.Prefix) && idx >= p.Index) {
				continue
			}
			var order []Column
			for _, key := range prefix {
				col := cols[strings.ToLower(key)]
				if !planPK(col) || col.GenerationHash != "" {
					break
				}
				order = append(order, col.Column)
			}
			if len(order) != len(prefix) {
				continue
			}
			p.Index, p.Prefix = idx, slices.Clone(prefix)
			p.ScanOrder = append(order, p.Time, keys[0])
		}
	}
	p.Shape, err = planHash(p.Version, "InnoDB/base/no-delete-trigger/no-mutating-inbound", s.Target.TableID, cols, p.ScanOrder, p.Index, indexes[p.Index])
	if err != nil {
		return Plan{}, err
	}
	p.Digest, err = planHash(p.Version, s, p.Shape)
	return p, err
}
