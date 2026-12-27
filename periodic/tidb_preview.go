package periodic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"
)

// TiDBPreview is scoped to a fresh PlanWithPreview call. Nothing here is a
// checkpoint, a delete predicate or a replacement for the locked row checks.
type TiDBPreview struct {
	// PrefixRows has the semantics of PlanWithISOPrefix. Zero uses Plan.
	PrefixRows int
	// HighReadTimeout opts into a bounded read of the current ceiling (max
	// 8s, inside CountRequest.Timeout). On a high-end single integer ISO scan
	// it also validates the sample in that one read when needed.
	HighReadTimeout time.Duration
	// GroupDiscoveryTimeout replaces the standard five-second aggregate
	// probe budget for a fresh preview. Zero preserves TiDBScan.ProbeTimeout.
	// Use whole milliseconds up to 10s. Individual statement limits, the
	// enclosing count deadline and the serialized plan stay unchanged.
	GroupDiscoveryTimeout time.Duration
	// AllowDateIndex can bind an ordered date-leading index when no
	// eligible group/date index is available. Requires GroupDatePrefix.
	// The selected index and cursor shape are part of the plan digest.
	AllowDateIndex bool
	// VerifyISO is called only for ISO columns, after the session, physical
	// table, key, column and safety checks. True requires a verified successful
	// sample for this exact target, schema and cleanup rule. The controller
	// owns durable evidence, including task identity and retention policy.
	// A miss returns false, nil. An error aborts admission. Never trust a
	// caller-supplied flag or a previous plan as evidence.
	VerifyISO func(context.Context, TiDBISOCheck) (bool, error)
	// AfterISOSample runs synchronously on a VerifyISO miss, once the
	// validated sample has been closed, before further planning. It can
	// persist evidence for the exact scope seen by VerifyISO. Its success
	// says nothing about plan eligibility. An error stops the preview.
	AfterISOSample func(context.Context) error
}

// TiDBISOCheck describes freshly observed facts. Shape covers columns used
// by this plan. A controller that tracks additional DDL must verify those
// facts too. The moving cutoff and the throughput limits do not identify a
// retention policy.
type TiDBISOCheck struct {
	Target              Target
	ConnectionID        uint64
	Time                Column
	Primary             []Column
	Shape, FilterDigest string
}

func (e TiDBEngine) PlanWithPreview(ctx context.Context, c *sql.Conn, s Spec, count CountRequest, preview TiDBPreview) (TiDBPlan, error) {
	if preview.AllowDateIndex && (s.TiDBScan == nil || !s.TiDBScan.GroupDatePrefix) {
		return TiDBPlan{}, ErrPlan
	}
	if preview.AfterISOSample != nil && preview.VerifyISO == nil {
		return TiDBPlan{}, ErrPlan
	}
	if d := preview.HighReadTimeout; d < 0 || d > 8*time.Second || d%time.Millisecond != 0 || preview.PrefixRows < 0 || preview.PrefixRows > 5000 {
		return TiDBPlan{}, ErrBudget
	}
	if d := preview.GroupDiscoveryTimeout; d != 0 && (d < 0 || d > 10*time.Second || d%time.Millisecond != 0 ||
		s.TiDBScan == nil || s.TiDBScan.GroupIndex == "" || s.TiDBScan.ProbeTimeout != 5*time.Second) {
		return TiDBPlan{}, ErrBudget
	}
	return e.plan(ctx, c, s, count, preview)
}

func (v TiDBPreview) verified(ctx context.Context, id uint64, p Plan) (bool, error) {
	if v.VerifyISO == nil || !tidbISO(p) {
		return false, nil
	}
	digest, err := planHash(p.Spec.Filters)
	if err != nil {
		return false, err
	}
	ok, err := v.VerifyISO(ctx, TiDBISOCheck{Target: p.Spec.Target, ConnectionID: id, Time: p.Time, Primary: slices.Clone(p.PK), Shape: p.Shape, FilterDigest: digest})
	if err != nil {
		return false, errors.Join(ErrStructure, err)
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	return ok, nil
}

func (v TiDBPreview) sampled(ctx context.Context) error {
	if v.AfterISOSample == nil || ctx.Err() != nil {
		return ctx.Err()
	}
	if err := v.AfterISOSample(ctx); err != nil {
		return errors.Join(ErrStructure, err)
	}
	return ctx.Err()
}

// Always obtain a fresh ceiling, including on a verified hit and when the
// date on the highest handle is NULL. Only publish it after EOF and Close.
func (v TiDBPreview) bounds(ctx context.Context, c *sql.Conn, p *TiDBPlan, l *tidbLimiter, verified bool) error {
	base := p.Plan
	high := v.HighReadTimeout
	combined := !verified && high > 0 && singleISOHandle(base) && base.Spec.TiDBScan != nil && base.Spec.TiDBScan.SampleFromHigh
	if !verified && !combined && tidbISO(base) {
		if err := l.previewPrimary(ctx, func(op context.Context) (int, error) { return tidbSampleISO(op, c, base) }); err != nil {
			return err
		}
		if err := v.sampled(ctx); err != nil {
			return err
		}
	}
	read := func(op context.Context) (int, error) {
		if combined {
			key, n, err := tidbSampleAndHigh(op, c, base, high)
			if err == nil {
				p.HighKey = key
			}
			return n, err
		}
		key, err := tidbHigh(op, c, base, high)
		if err != nil {
			return 0, err
		}
		p.HighKey = key
		if key == nil {
			return 0, nil
		}
		return 1, nil
	}
	if high == 0 {
		return l.do(ctx, false, read)
	}
	if l != nil {
		if err := l.doWithin(ctx, false, high, read); err != nil || !combined {
			return err
		}
		return v.sampled(ctx)
	}
	op, cancel := context.WithTimeout(ctx, high)
	defer cancel()
	if _, err := read(op); err != nil {
		return err
	}
	return op.Err()
}

func tidbSampleAndHigh(ctx context.Context, q mysqlQuery, p Plan, budget time.Duration) ([][]byte, int, error) {
	stmt := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ ", budget.Milliseconds()) + tidbColumns(p, "") + ", " + quoted(p.Time.Name) + " FROM " + tidbSource(p) + " ORDER BY " + tidbColumns(p, " DESC") + " LIMIT 8"
	rows, err := q.QueryContext(ctx, stmt)
	if err != nil {
		return nil, 0, sessionError(ctx, ErrCandidate)
	}
	defer rows.Close()
	var high [][]byte
	n := 0
	for rows.Next() {
		n++
		var value sql.NullString
		key, err := tidbScan(rows, p, &value)
		if err != nil || n > 8 {
			return nil, n, ErrStructure
		}
		if value.Valid {
			if _, err := tidbParseISO(value.String); err != nil {
				return nil, n, err
			}
		}
		if n == 1 {
			high = key.Key
		}
	}
	if rows.Err() != nil || rows.Close() != nil || ctx.Err() != nil {
		return nil, n, sessionError(ctx, ErrCandidate)
	}
	return high, n, nil
}
