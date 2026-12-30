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
	// History opts a recurring, single-group or date-leading ISO date task into bounded windows.
	History *TiDBHistory `json:"-"`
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
	// ProbeHighGroup reads a candidate group with the fresh high handle
	// and checks the rest of the ordered domain before using it. Requires
	// GroupDatePrefix, SampleFromHigh and a positive HighReadTimeout.
	// The hint is in memory only and has no authority on resume.
	ProbeHighGroup bool
	// ProbeGroupDate reads the first date in the same ordered seek as
	// the group. Only a fresh group/date preview may use it to prove
	// that a group has no eligible dates. It never changes execution.
	ProbeGroupDate bool
	// ProbeFirstDate permits a positive-only probe near a verified
	// FirstGroup date when the count cap is one. A miss needs the full
	// group. No historical date restricts a run.
	ProbeFirstDate bool
	// ProbeProgress permits a fresh, eligible row from an ordered
	// successor seek to prove a one-row lower bound after a verified
	// ProgressGroupHint. Never skips a group at execution or proves zero.
	ProbeProgress bool
	// ExtendProgressSeek applies the existing eight-second preview limit
	// to the first strict successor with a verified progress split and a
	// handle projection. Requires ProbeProgress. Does not extend discovery.
	ExtendProgressSeek bool
	// UseProgressTailBudget lets the remaining group discovery seeks
	// share the existing preview deadline after an eligible successor
	// was observed. Requires ExtendProgressSeek and UseRemainingGroupBudget.
	UseProgressTailBudget bool
	// ReverseProgressTail counts the remaining groups from the high end
	// after a fresh successor or first-date probe proves a lower bound
	// of one for a matched multi-group preview. It never
	// changes execution order. Requires UseProgressTailBudget.
	ReverseProgressTail bool
	// ProbeLaterGroup allows a verified third or later group to select one
	// fresh, descending date probe after checking all group ranges. A
	// miss still requires an ordinary count. Requires ReverseProgressTail.
	ProbeLaterGroup bool
	// ProbeDateIndex extends the initial group budget and positive-only
	// preview to an admitted date-leading index. It never limits execution.
	// Requires AllowDateIndex, ProbeFirstDate and FirstGroupReadTimeout.
	ProbeDateIndex bool
	// FirstGroupReadTimeout allows up to 8s on the first nonlocking
	// page of the first group, inside the count deadline. Requires
	// FirstPageReadTimeout of 5s. Execution must opt in separately.
	FirstGroupReadTimeout time.Duration
	// ExtendFirstGroupSeek applies FirstGroupReadTimeout to the first
	// non-NULL group/date seek of a fresh preview only. Requires a 5s
	// GroupReadTimeout and a sufficient aggregate discovery budget.
	ExtendFirstGroupSeek bool
	// UseRemainingGroupBudget lets the full first group/date page use
	// the remainder of a ten-second, one-row preview after verified ISO
	// reuse. Discovery, narrow probes and execution keep their limits.
	UseRemainingGroupBudget bool
	// UseRemainingDateIndexBudget separately opts the first full ordered
	// date-leading index count into the same remaining preview budget.
	// Requires ProbeDateIndex and UseRemainingGroupBudget.
	UseRemainingDateIndexBudget bool
	// UnorderedSingleGroupCount lets one complete existence check use
	// the existing session scan concurrency (1..15) without ordering. It
	// needs a verified SingleGroupEndHint for the current cutoff, a
	// freshly proven singleton and an exact covering plan. It cannot
	// change writes, execution order, saved cursors or session settings.
	UnorderedSingleGroupCount bool
	// UnorderedFirstRangeCount is an opt-in for callers that have verified
	// a previous planning timeout without writes. After a fresh ISO proof,
	// one unrestricted LIMIT 1 existence check may use the session's
	// existing scan concurrency (1..15). Only a date-leading index or a
	// single group proven in this preview qualifies. There is no ordering
	// change for discovery, cursor reads, locking, or execution.
	UnorderedFirstRangeCount bool
	// UnorderedGroupSetCount allows one union of 2..8 freshly
	// enumerated group ranges on validated TiDB releases. Requires
	// UnorderedFirstRangeCount. Only the existence check loses order.
	UnorderedGroupSetCount bool
	// HighKeyHint is an optional canonical decimal lower bound for a
	// verified, single-integer ISO high seek. It never becomes a ceiling
	// by itself. An empty suffix requires a fresh unrestricted read;
	// errors abort and cold samples retain their original scope.
	HighKeyHint string `json:"-"`
	// FirstGroup carries a verified FirstGroupHint or DateIndexHint.
	// It is not a resume position. The entire prefix must still be read.
	FirstGroup *TiDBFirstGroup `json:"-"`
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
	if preview.History != nil && (s.TiDBScan == nil || s.TiDBScan.GroupIndex == "" || !s.TiDBScan.GroupDatePrefix || count.Cap != 1) {
		return TiDBPlan{}, ErrPlan
	}
	if preview.UseRemainingGroupBudget && (!preview.ExtendFirstGroupSeek || preview.FirstGroupReadTimeout != 8*time.Second ||
		preview.GroupDiscoveryTimeout != 10*time.Second || count.Cap != 1 || count.Timeout != 10*time.Second) {
		return TiDBPlan{}, ErrBudget
	}
	if preview.UseRemainingDateIndexBudget && (!preview.ProbeDateIndex || !preview.UseRemainingGroupBudget) {
		return TiDBPlan{}, ErrBudget
	}
	if preview.UnorderedSingleGroupCount && (!preview.UseRemainingGroupBudget || !preview.ProbeFirstDate) {
		return TiDBPlan{}, ErrBudget
	}
	if preview.UnorderedFirstRangeCount && (!preview.UseRemainingGroupBudget || !preview.ProbeFirstDate || !preview.ProbeHighGroup) {
		return TiDBPlan{}, ErrBudget
	}
	if preview.UnorderedGroupSetCount && !preview.UnorderedFirstRangeCount {
		return TiDBPlan{}, ErrBudget
	}
	if preview.ProbeLaterGroup && !preview.ReverseProgressTail {
		return TiDBPlan{}, ErrBudget
	}
	if preview.ReverseProgressTail && !preview.UseProgressTailBudget {
		return TiDBPlan{}, ErrBudget
	}
	if preview.UseProgressTailBudget && (!preview.ExtendProgressSeek || !preview.UseRemainingGroupBudget) {
		return TiDBPlan{}, ErrBudget
	}
	if preview.ExtendProgressSeek && !preview.ProbeProgress {
		return TiDBPlan{}, ErrBudget
	}
	if preview.ProbeProgress && (!preview.ExtendFirstGroupSeek || preview.FirstGroupReadTimeout != 8*time.Second) {
		return TiDBPlan{}, ErrBudget
	}
	if preview.ExtendFirstGroupSeek && (!preview.ProbeGroupDate || !preview.ProbeHighGroup ||
		preview.FirstGroupReadTimeout == 0 || preview.GroupDiscoveryTimeout < preview.FirstGroupReadTimeout ||
		s.TiDBScan == nil || s.TiDBScan.GroupReadTimeout != 5*time.Second) {
		return TiDBPlan{}, ErrBudget
	}
	if preview.ProbeDateIndex && (!preview.AllowDateIndex || !preview.ProbeFirstDate || preview.FirstGroupReadTimeout == 0) {
		return TiDBPlan{}, ErrPlan
	}
	if preview.ProbeFirstDate && !preview.ProbeHighGroup {
		return TiDBPlan{}, ErrPlan
	}
	if d := preview.FirstGroupReadTimeout; d != 0 && (d <= 5*time.Second || d > 8*time.Second || d%time.Millisecond != 0 ||
		s.TiDBScan == nil || !s.TiDBScan.GroupDatePrefix || s.TiDBScan.FirstPageReadTimeout != 5*time.Second) {
		return TiDBPlan{}, ErrBudget
	}
	if (preview.AllowDateIndex || preview.ProbeGroupDate) && (s.TiDBScan == nil || !s.TiDBScan.GroupDatePrefix) {
		return TiDBPlan{}, ErrPlan
	}
	if preview.ProbeHighGroup && (s.TiDBScan == nil || s.TiDBScan.GroupIndex == "" || !s.TiDBScan.GroupDatePrefix || !s.TiDBScan.SampleFromHigh || preview.HighReadTimeout <= 0) {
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
func (v TiDBPreview) bounds(ctx context.Context, c *sql.Conn, p *TiDBPlan, l *tidbLimiter, verified bool, group string) error {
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
	if verified && high > 0 && l != nil && v.HighKeyHint != "" && len(v.HighKeyHint) <= 20 &&
		singleISOHandle(base) && base.Spec.TiDBScan != nil && base.Spec.TiDBScan.SampleFromHigh {
		if arg, err := pageKey(base.PK[0], []byte(v.HighKeyHint)); err == nil {
			return v.seekHigh(ctx, c, p, l, group, arg)
		}
	}
	read := func(op context.Context) (int, error) {
		if combined || group != "" {
			ceiling, err := tidbPreviewHigh(op, c, base, high, combined, group, nil)
			if err == nil {
				p.HighKey, p.highGroup = ceiling.key, ceiling.group
			}
			return ceiling.rows, err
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

// The maximum of a nonempty suffix is the maximum of the table.
// Only a successful empty suffix permits the full lookup. Both reads
// use the same high-key deadline, with separate limiter charges.
func (v TiDBPreview) seekHigh(ctx context.Context, c *sql.Conn, p *TiDBPlan, l *tidbLimiter, group string, arg any) error {
	op, cancel := context.WithTimeout(ctx, v.HighReadTimeout)
	defer cancel()
	for _, lower := range []any{arg, nil} {
		var hit tidbCeiling
		err := l.doWithin(op, false, v.HighReadTimeout, func(read context.Context) (int, error) {
			var seekErr error
			hit, seekErr = tidbPreviewHigh(read, c, p.Plan, v.HighReadTimeout, false, group, lower)
			return hit.rows, seekErr
		})
		if err != nil {
			return err
		}
		if lower != nil {
			if hit.rows == 0 {
				continue
			}
			if cmp, ok := tidbCompare(p.Plan, hit.key, [][]byte{[]byte(v.HighKeyHint)}); !ok || cmp < 0 {
				return ErrStructure
			}
		}
		p.HighKey, p.highGroup = hit.key, hit.group
		return nil
	}
	return ErrStructure
}

type tidbCeiling struct {
	key   [][]byte
	group sql.NullString
	rows  int
}

func tidbPreviewHigh(ctx context.Context, q mysqlQuery, p Plan, budget time.Duration, sample bool, group string, lower any) (tidbCeiling, error) {
	var result tidbCeiling
	columns, limit := tidbColumns(p, ""), 1
	var value, hint sql.NullString
	var extra []any
	if sample {
		columns += ", " + quoted(p.Time.Name)
		extra = append(extra, &value)
		limit = 8
	}
	if group != "" {
		columns += ", " + quoted(group)
		extra = append(extra, &hint)
	}
	stmt := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ ", budget.Milliseconds()) + columns + " FROM " + tidbSource(p)
	var args []any
	if lower != nil {
		stmt += " WHERE " + tidbColumns(p, "") + " >= ?"
		args = append(args, lower)
	}
	stmt += " ORDER BY " + tidbColumns(p, " DESC") + fmt.Sprintf(" LIMIT %d", limit)
	rows, err := q.QueryContext(ctx, stmt, args...)
	if err != nil {
		return result, sessionError(ctx, ErrCandidate)
	}
	defer rows.Close()
	for rows.Next() {
		result.rows++
		key, err := tidbScan(rows, p, extra...)
		if err != nil || result.rows > limit {
			return result, ErrStructure
		}
		if value.Valid {
			if _, err := tidbParseISO(value.String); err != nil {
				return result, err
			}
		}
		if result.rows == 1 {
			result.key, result.group = key.Key, hint
		} else if hint != result.group {
			result.group = sql.NullString{}
		}
	}
	if rows.Err() != nil || rows.Close() != nil || ctx.Err() != nil {
		return result, sessionError(ctx, ErrCandidate)
	}
	return result, nil
}
