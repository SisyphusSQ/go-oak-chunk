package periodic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

func mysqlPartitionPlanKeys(s Spec, names []string, cols map[string]planColumn) ([]Column, error) {
	var keys []Column
	var size int
	seen := make(map[string]bool)
	for _, name := range names {
		lower := strings.ToLower(name)
		c, ok := cols[lower]
		if !ok || seen[lower] || c.Nullable != "NO" {
			return nil, ErrStructure
		}
		seen[lower] = true
		if strings.EqualFold(name, s.TimeColumn) {
			// Partitioned tables often include the time column (including BIGINT
			// Unix) in a composite PRIMARY KEY to satisfy MySQL's partition key rule.
			if len(names) == 1 {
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

func inspectPartitionPlan(ctx context.Context, q mysqlQuery, s Spec) (MySQLPartitionPlan, error) {
	if ctx == nil || q == nil || validateSpecFor(s, MySQLPartition) != nil {
		return MySQLPartitionPlan{}, ErrPlan
	}
	fields, err := planSafety(ctx, q, s.Target)
	if err != nil {
		return MySQLPartitionPlan{}, sessionError(ctx, err)
	}
	catalog, legacy := "INNODB_TABLES", false
	if fields == 6 {
		catalog, legacy = "INNODB_SYS_TABLES", true
	}
	partitions, tableIDs, partShape, tableIDDigest, err := inspectPartitionCatalog(ctx, q, s.Target, catalog, legacy)
	if err != nil {
		return MySQLPartitionPlan{}, sessionError(ctx, err)
	}
	if s.Target.TableID != tableIDDigest {
		return MySQLPartitionPlan{}, ErrIdentity
	}
	cols, err := planColumns(ctx, q, s)
	if err != nil {
		return MySQLPartitionPlan{}, sessionError(ctx, err)
	}
	indexes, err := planIndexes(ctx, q, s.Target, fields)
	if err != nil {
		return MySQLPartitionPlan{}, sessionError(ctx, err)
	}
	pk, err := mysqlPartitionPlanKeys(s, indexes["PRIMARY"], cols)
	if err != nil {
		return MySQLPartitionPlan{}, err
	}
	index, prefix := choosePlanIndex(s, forcedIndexes(s, indexes), indexes["PRIMARY"])
	if index == "" || s.ForceIndex != "" && index != s.ForceIndex {
		return MySQLPartitionPlan{}, ErrStructure
	}
	s.CutoffUTC = s.CutoffUTC.UTC()
	s.Filters = append([]Filter(nil), s.Filters...)
	for i := range s.Filters {
		s.Filters[i].Values = append([]string(nil), s.Filters[i].Values...)
	}
	p := MySQLPartitionPlan{
		Plan: Plan{
			Spec:    s,
			Version: string(MySQLPartition),
			Time:    cols[strings.ToLower(s.TimeColumn)].Column,
			PK:      pk,
			Index:   index,
			Prefix:  prefix,
		},
		Partitions: partitions,
		TableIDs:   tableIDs,
	}
	if !p.validMySQLClockRule() {
		return MySQLPartitionPlan{}, ErrStructure
	}
	var keyShape any = p.PK
	if len(p.PK) == 1 {
		keyShape = p.PK[0].Name
	}
	p.Shape, err = planHash(forcedShape(s, p.Version, "InnoDB/partition/no-delete-trigger/no-mutating-inbound", s.Target.TableID, cols, keyShape, index, indexes[index], partShape, p.Partitions, p.TableIDs)...)
	if err != nil {
		return MySQLPartitionPlan{}, err
	}
	p.Digest, err = planHash(p.Version, s, p.Shape)
	if err != nil {
		return MySQLPartitionPlan{}, err
	}
	return p, nil
}

func matchesPartitionPlan(actual, approved MySQLPartitionPlan) bool {
	return matchesPlan(actual.Plan, approved.Plan) &&
		slices.Equal(actual.Partitions, approved.Partitions) &&
		maps.Equal(actual.TableIDs, approved.TableIDs)
}

// Plan proves an ordered access path on every partition and caps the aggregate
// count at Cap+1. An unavailable count never produces an approvable digest.
func (MySQLPartitionEngine) Plan(ctx context.Context, conn *sql.Conn, spec Spec, count CountRequest) (MySQLPartitionPlan, error) {
	if ctx == nil || conn == nil || validateSpecFor(spec, MySQLPartition) != nil || count.Cap < 1 || count.Cap > 1000000 || count.Timeout <= 0 {
		return MySQLPartitionPlan{}, ErrPlan
	}
	op, cancel := context.WithTimeout(ctx, count.Timeout)
	defer cancel()
	session, _, _, _, err := inspectPartitionIdentity(op, conn, spec.Target)
	if err != nil {
		return MySQLPartitionPlan{}, err
	}
	spec.Target = session.Target
	p, err := inspectPartitionPlan(op, conn, spec)
	if err != nil {
		return MySQLPartitionPlan{}, err
	}
	p.Count, err = boundedPartitionCount(op, conn, p, count.Cap)
	if err != nil {
		p.Digest = ""
		return p, errors.Join(ErrCount, op.Err())
	}
	return p, nil
}

func boundedPartitionCount(ctx context.Context, q mysqlQuery, p MySQLPartitionPlan, cap int64) (Count, error) {
	c := Count{State: "unavailable", At: time.Now().UTC()}
	where, baseArgs, err := p.mysqlPredicate()
	if err != nil {
		return c, ErrCount
	}
	var total int64
	for _, part := range p.Partitions {
		// Prove the candidate SELECT access path on every partition.
		selectQuery, selectArgs, err := p.partitionPageSelect(part, nil, 1)
		if err != nil {
			return c, ErrCount
		}
		if _, err := explainPartitionPage(ctx, q, p.Index, part, selectQuery, selectArgs); err != nil {
			return c, ErrCount
		}
		if total > cap {
			continue
		}
		left := cap + 1 - total
		inner := "SELECT 1 FROM " + partitionPageTable(p.Plan, part) + " FORCE INDEX (" + quoted(p.Index) + ") WHERE " + where + " LIMIT ?"
		args := append(slices.Clone(baseArgs), left)
		empty, err := explainPartitionPage(ctx, q, p.Index, part, inner, args)
		if err != nil {
			return c, ErrCount
		}
		if empty {
			continue
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) < time.Millisecond {
			return c, ErrCount
		}
		ms := max(int64(1), min(time.Until(deadline).Milliseconds(), int64(4294967295)))
		query := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ COUNT(*) FROM (%s) AS eligible", ms, inner)
		var n int64
		if err = q.QueryRowContext(ctx, query, args...).Scan(&n); err != nil || ctx.Err() != nil || n < 0 || n > left {
			return c, ErrCount
		}
		total += n
	}
	c.Rows = total
	c.State = "exact"
	if total > cap {
		c.State = "at_least"
	}
	return c, nil
}
