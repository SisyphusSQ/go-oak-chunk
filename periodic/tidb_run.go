package periodic

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

var _ TiDBAPI = TiDBEngine{}

const (
	tidbDefaultPlanRecheckBatches = 20
	tidbMaxPlanRecheckInterval    = 30 * time.Second
	tidbMaxPlanRecheckBatches     = 100
	tidbMaxDateReadAheadBatches   = 8
	tidbMaxDateReadAheadTTL       = 10 * time.Second
	tidbMaxExplainReusePages      = 32
	tidbMaxSlowScanThreshold      = 2500 * time.Millisecond
)

type tidbRun struct {
	engine                TiDBEngine
	limiter               *tidbLimiter
	scanRows              int
	scanOnly              bool
	dense                 bool
	dateAhead             *tidbDateAhead
	dateAheadBatches      int
	dateAheadTTL          time.Duration
	explainReusePages     int
	explainCache          tidbExplainCache
	planRecheckInterval   time.Duration
	planRecheckBatches    int
	planChecked           bool
	forcePlanRecheck      bool
	lastPlanCheck         time.Time
	batchesSincePlanCheck int
	clock                 func() time.Time
	extendFirst           bool
	combineDateChecks     bool
	combinePlanCheck      bool
	writerAccount         string
	writerGrantee         string
	oomConfig             bool
	legacyPK              bool
	reverseGroupSeek      bool
	successors            tidbSuccessorBudget
	*mysqlRun             // common lifecycle, budget, batching and receipt handling only
	plan                  TiDBPlan
	beforeCommit          func(context.Context, Batch) error
}

func (r *tidbRun) now() time.Time {
	if r.clock != nil {
		return r.clock()
	}
	return time.Now()
}

func isTiDBSchemaError(code uint16) bool {
	switch code {
	case 8028, 1412, 1146, 1054, 1176:
		return true
	default:
		return false
	}
}

func (r *tidbRun) planCheckDue(now time.Time) bool {
	if r.planRecheckInterval <= 0 {
		return false
	}
	if !r.planChecked || r.forcePlanRecheck {
		return true
	}
	if r.planRecheckBatches > 0 && r.batchesSincePlanCheck >= r.planRecheckBatches {
		return true
	}
	return now.Sub(r.lastPlanCheck) >= r.planRecheckInterval
}

func (r *tidbRun) markPlanChecked(now time.Time) {
	if r.planRecheckInterval <= 0 {
		return
	}
	r.lastPlanCheck = now
	r.batchesSincePlanCheck = 0
	r.planChecked = true
	r.forcePlanRecheck = false
}

func (r *tidbRun) checkCurrentPlan(ctx context.Context, q mysqlQuery) (TiDBPlan, error) {
	if r.combinePlanCheck {
		return r.engine.checkPlanCompact(ctx, q, r.req.Writer, r.plan, r.writerAccount, r.writerGrantee, r.oomConfig, r.legacyPK)
	}
	return r.engine.checkPlan(ctx, q, r.req.Writer, r.plan, r.combineDateChecks)
}

func (r *tidbRun) forcedPlanRecheck(ctx context.Context) error {
	if err := r.checkTime(ctx); err != nil {
		return err
	}
	checkCtx, checkCancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
	defer checkCancel()
	if _, err := r.checkCurrentPlan(checkCtx, r.conn); err != nil {
		r.forcePlanRecheck = true
		r.invalidateReadCaches()
		return err
	}
	r.markPlanChecked(r.now())
	return nil
}

func tidbValidate(req TiDBRequest, h TiDBHooks) error {
	switch {
	case h.BeforeBatch == nil:
		return ErrBeforeBatch
	case h.BeforeStatement == nil:
		return ErrBeforeStatement
	case h.BeforeCommit == nil:
		return ErrTiDBBeforeCommit
	case h.AfterCommit == nil:
		return ErrAfterCommit
	}
	p, b, w, l := req.Plan, req.Binding, req.Window, req.Remaining
	if req.ISOScanRows < 0 || req.ISOScanRows > 5000 {
		return ErrBudget
	}
	if req.PlanRecheckInterval < 0 || req.PlanRecheckInterval > tidbMaxPlanRecheckInterval ||
		req.PlanRecheckBatches < 0 || req.PlanRecheckBatches > tidbMaxPlanRecheckBatches ||
		(req.PlanRecheckInterval == 0 && req.PlanRecheckBatches != 0) {
		return ErrBudget
	}
	if req.DateReadAheadBatches < 0 || req.DateReadAheadBatches == 1 || req.DateReadAheadBatches > tidbMaxDateReadAheadBatches ||
		(req.DateReadAheadBatches > 0 && !req.UseDateReadAhead) ||
		req.DateReadAheadTTL < 0 || req.DateReadAheadTTL > tidbMaxDateReadAheadTTL ||
		(req.DateReadAheadTTL > 0 && req.DateReadAheadTTL < tidbDefaultDateAheadTTL) ||
		(req.DateReadAheadBatches == 0 && req.DateReadAheadTTL != 0) {
		return ErrBudget
	}
	if req.ExplainReusePages < 0 || req.ExplainReusePages == 1 || req.ExplainReusePages > tidbMaxExplainReusePages {
		return ErrBudget
	}
	if req.SlowScanThreshold < 0 || req.SlowScanThreshold > tidbMaxSlowScanThreshold {
		return ErrBudget
	}
	if !tidbValidSpec(p.Spec) || p.Version != string(TiDBTuple) || p.Digest == "" || p.Digest != b.ApprovedDigest || strings.TrimSpace(b.TaskID) == "" || strings.TrimSpace(b.RunID) == "" || strings.TrimSpace(b.UnitID) == "" || b.Epoch == 0 || p.Count.At.IsZero() || p.Count.Rows < 0 || (p.Count.State != "exact" && p.Count.State != "at_least") {
		return ErrPlan
	}
	if req.Writer.Target != p.Spec.Target || p.Spec.Target.TableID == "" || p.Spec.Target.AccountDigest == "" || req.Writer.ConnectionID == 0 || req.Writer.LockName != "" || strings.TrimSpace(req.Writer.Worker) == "" {
		return ErrIdentity
	}
	if w.Unlimited {
		if !w.Start.IsZero() || !w.End.IsZero() {
			return ErrWindow
		}
	} else if !validBound(w.Start) || !validBound(w.End) || !w.Start.Before(w.End) {
		return ErrWindow
	}
	if l.BatchSize < 1 || l.BatchSize > 5000 || l.RowsPerSec < 1 || l.RowsPerSec > 30000 || l.Statement <= 0 || l.Statement > 5*time.Second || l.Receipt <= 0 || l.Duration != nil && (*l.Duration < 0 || *l.Duration > time.Hour) {
		return ErrBudget
	}
	if req.Confirmed < 0 || req.Confirmed > 1_000_000_000 || req.NextNumber < 1 || req.NextNumber == math.MaxInt {
		return ErrCursor
	}
	if l.Rows != nil && (*l.Rows < 0 || *l.Rows > 1_000_000_000-req.Confirmed) {
		return ErrBudget
	}
	if c := req.Resume; c != nil {
		if p.HighKey == nil || c.Version != p.Version || c.Digest != p.Digest || c.RunID != b.RunID || !c.TimeUTC.IsZero() || c.TimeRule != "" || c.UnixTime != "" || c.Partition != "" || c.Number < 1 || c.Number != req.NextNumber-1 || c.Confirmed != req.Confirmed {
			return ErrCursor
		}
	} else if req.NextNumber != 1 || req.Confirmed != 0 {
		return ErrCursor
	}
	return nil
}

func (e TiDBEngine) recheck(ctx context.Context, q mysqlQuery, s Session, expected TiDBPlan) (TiDBPlan, error) {
	p, _, err := e.checkPlanWithInfo(ctx, q, s, expected, false)
	return p, err
}

func (e TiDBEngine) checkPlan(ctx context.Context, q mysqlQuery, s Session, expected TiDBPlan, combined bool) (TiDBPlan, error) {
	p, _, err := e.checkPlanWithInfo(ctx, q, s, expected, combined)
	return p, err
}

func (e TiDBEngine) checkPlanWithInfo(ctx context.Context, q mysqlQuery, s Session, expected TiDBPlan, combined bool) (TiDBPlan, tidbTableCheck, error) {
	check, err := e.writer(ctx, q, s, combined && expected.datePrefix())
	if err != nil {
		return TiDBPlan{}, tidbTableCheck{}, err
	}
	p, err := e.shape(ctx, q, expected.Spec, check)
	if err != nil {
		return TiDBPlan{}, tidbTableCheck{}, err
	}
	fresh := TiDBPlan{Plan: p, Fallback: expected.Fallback}
	if len(expected.GroupColumns) > 0 {
		cfg := p.Spec.TiDBScan
		if cfg == nil || cfg.GroupIndex == "" || cfg.GroupIndex != "auto" && cfg.GroupIndex != expected.Index || expected.Fallback != "" {
			return TiDBPlan{}, tidbTableCheck{}, ErrPlan
		}
		var order *sql.NullInt64
		if check.date != nil {
			order = &check.date.order
		}
		ok, err := tidbCheckedGroupMetadata(ctx, q, &fresh, expected.Index, expected.UsesDateIndex(), order)
		if err != nil {
			return TiDBPlan{}, tidbTableCheck{}, err
		}
		if !ok || !slices.Equal(fresh.GroupColumns, expected.GroupColumns) {
			return TiDBPlan{}, tidbTableCheck{}, ErrStructure
		}
	} else if cfg := p.Spec.TiDBScan; cfg != nil {
		if !singleISOHandle(p) || cfg.GroupIndex != "" && (!cfg.AllowPrimary || expected.Fallback == "") {
			return TiDBPlan{}, tidbTableCheck{}, ErrPlan
		}
	} else if expected.Fallback != "" {
		return TiDBPlan{}, tidbTableCheck{}, ErrPlan
	}
	if fresh.Shape != expected.Shape {
		return TiDBPlan{}, tidbTableCheck{}, ErrStructure
	}
	high := copyCursor(Cursor{Key: expected.HighKey}).Key
	if high != nil {
		if _, err := tidbValues(p, high); err != nil {
			return TiDBPlan{}, tidbTableCheck{}, ErrPlan
		}
	}
	fresh.HighKey, fresh.Count = high, expected.Count
	if expected.DateWindow != nil {
		window := *expected.DateWindow
		fresh.DateWindow = &window
	}
	fresh.Digest, err = fresh.digest()
	if err != nil || !matchesPlan(fresh.Plan, expected.Plan) {
		return TiDBPlan{}, tidbTableCheck{}, ErrPlan
	}
	return fresh, check, nil
}

func (req *TiDBRequest) allowContinuedRead(p TiDBPlan) bool {
	selected := req.UseContinuedGroupReadTimeout && len(p.GroupColumns) == 2 ||
		req.UseContinuedDateIndexReadTimeout && p.UsesDateIndex() && req.Plan.UsesDateIndex()
	return selected && req.UseFreshGroupReadTimeout &&
		req.Resume == nil && req.NextNumber == 1 && req.Confirmed == 0 &&
		req.Remaining.Statement == 5*time.Second && req.Plan.firstRead == 8*time.Second &&
		p.datePrefix() && p.Count.State == "at_least" && p.Count.Rows == 1 &&
		p.Spec.TiDBScan.FirstPageReadTimeout == 5*time.Second && p.Spec.TiDBScan.GroupReadTimeout == 5*time.Second
}

func (e TiDBEngine) NewRun(ctx context.Context, c *sql.Conn, req TiDBRequest, h TiDBHooks) (Runner, error) {
	if ctx == nil || c == nil {
		return nil, ErrIdentity
	}
	if err := tidbValidate(req, h); err != nil {
		return nil, err
	}
	op, cancel := context.WithTimeout(ctx, req.Remaining.Statement)
	defer cancel()
	p, initCheck, err := e.checkPlanWithInfo(op, c, req.Writer, req.Plan, false)
	if err != nil {
		return nil, err
	}
	var extendFirst bool
	if req.Resume == nil && p.datePrefix() {
		if !p.UsesDateIndex() {
			p.highGroup = req.Plan.highGroup
			p.firstGroup = req.Plan.firstGroup
			p.dateOnly = req.Plan.dateOnly
		}
		if req.UseFreshGroupReadTimeout && req.Remaining.Statement == 5*time.Second && p.Spec.TiDBScan.FirstPageReadTimeout == 5*time.Second {
			p.firstRead = req.Plan.firstRead
			p.continued = req.allowContinuedRead(p)
			probed := req.UseProbedGroupReadTimeout && p.firstGroup.Valid
			if p.UsesDateIndex() {
				probed = req.UseProbedDateIndexReadTimeout && p.continued
			}
			p.probeHit = probed && req.NextNumber == 1 && req.Confirmed == 0 &&
				req.Plan.probeHit && p.firstRead == 8*time.Second &&
				p.Count.State == "at_least" && p.Count.Rows == 1
			share, extend := req.ShareGroupPreviewBudget && len(p.GroupColumns) == 2, req.UseExtendedGroupReadTimeout
			if p.UsesDateIndex() {
				share, extend = req.UseExtendedDateIndexReadTimeout, req.UseExtendedDateIndexReadTimeout
			}
			if share && p.probeHit && p.continued {
				p.previewDeadline = req.Plan.previewDeadline
				extendFirst = extend && !p.previewDeadline.IsZero()
			}
		}
	}
	if len(p.PK)*req.Remaining.BatchSize+1100 > 65535 {
		return nil, ErrBudget
	}
	if req.Resume != nil {
		checkpoint := copyCursor(*req.Resume)
		if len(p.GroupColumns) > 0 {
			if _, err := p.decodePosition(checkpoint); err != nil || p.Count.State == "exact" && p.Count.Rows == 0 {
				return nil, ErrCursor
			}
		} else if _, err := tidbValues(p.Plan, checkpoint.Key); err != nil {
			return nil, err
		} else if cmp, ok := tidbCompare(p.Plan, checkpoint.Key, p.HighKey); ok && cmp > 0 {
			return nil, ErrCursor
		}
		req.Resume = &checkpoint
	}
	rows := int64(1_000_000_000) - req.Confirmed
	if req.Remaining.Rows != nil {
		rows = *req.Remaining.Rows
	}
	req.Remaining.Rows = &rows
	if req.Remaining.Duration != nil {
		d := *req.Remaining.Duration
		req.Remaining.Duration = &d
	}
	if op.Err() != nil {
		return nil, op.Err()
	}
	var lw *serialLockWaitState
	if h.ReleaseLockWait != nil || h.ReleaseTerminalLockWait != nil || h.ReleaseGuardTimeout != nil {
		lw = newSerialLockWaitState(isTiDBRetryableError)
		lw.releaseTiDBGuard = h.ReleaseGuardTimeout
	}
	base := &mysqlRun{conn: c, done: make(chan struct{}), lockWait: lw,
		req: MySQLRequest{Plan: p.Plan, Binding: req.Binding, Writer: req.Writer, Window: req.Window, Remaining: req.Remaining, Resume: req.Resume, NextNumber: req.NextNumber, Confirmed: req.Confirmed},
		hooks: MySQLHooks{
			BeforeBatch:             h.BeforeBatch,
			BeforeStatement:         h.BeforeStatement,
			AfterCommit:             h.AfterCommit,
			ReleaseLockWait:         h.ReleaseLockWait,
			ReleaseTerminalLockWait: h.ReleaseTerminalLockWait,
		}}
	scanRows := 0
	if singleISOHandle(p.Plan) {
		scanRows = req.ISOScanRows
		if cfg := p.Spec.TiDBScan; cfg != nil {
			scanRows = cfg.PageRows
		}
	}
	readLimit := req.Remaining.Statement
	if cfg := p.Spec.TiDBScan; cfg != nil && len(p.GroupColumns) == 0 && cfg.PrimaryReadTimeout > 0 {
		readLimit = min(readLimit, cfg.PrimaryReadTimeout)
	}
	l := newTiDBLimiter(p.Spec.TiDBScan, readLimit, h.OnScan)
	l.setSlowThreshold(req.SlowScanThreshold)
	successors := req.successorBudget(p)
	if req.UseSuccessorSplits && p.probeHit && successors.groups > 1 && len(req.Plan.successorSplits) == successors.groups {
		p.successorSplits = req.Plan.successorSplits
		if n := req.Plan.successorPage; req.ShareSuccessorPageBudget && n > 1 && n <= successors.groups {
			p.successorPage = n
		}
	}
	var ahead *tidbDateAhead
	var dateAheadTTL time.Duration
	if req.UseDateReadAhead && (p.continued || req.DateReadAheadBatches > 0 && p.datePrefix()) {
		ahead = &tidbDateAhead{}
		if req.DateReadAheadBatches > 0 {
			dateAheadTTL = req.DateReadAheadTTL
			if dateAheadTTL == 0 {
				dateAheadTTL = tidbExpandedDateAheadTTL
			}
		}
	}
	planRecheckBatches := req.PlanRecheckBatches
	if req.PlanRecheckInterval > 0 && planRecheckBatches == 0 {
		planRecheckBatches = tidbDefaultPlanRecheckBatches
	}
	reverseGroupSeek := false
	if req.Resume == nil && req.UseReverseGroupSeek && req.UseFreshGroupReadTimeout &&
		req.Remaining.Statement == 5*time.Second && len(p.GroupColumns) == 2 &&
		p.firstRead == 8*time.Second && len(req.Plan.groupBounds) >= 2 {
		p.groupBounds = slices.Clone(req.Plan.groupBounds)
		reverseGroupSeek = true
	}
	return &tidbRun{engine: e, limiter: l, scanRows: scanRows, mysqlRun: base, plan: p, dateAhead: ahead,
		dateAheadBatches:    req.DateReadAheadBatches,
		dateAheadTTL:        dateAheadTTL,
		explainReusePages:   req.ExplainReusePages,
		planRecheckInterval: req.PlanRecheckInterval,
		planRecheckBatches:  planRecheckBatches,
		combineDateChecks:   req.CombineDateChecks && p.continued && e.CompactChecks,
		combinePlanCheck:    req.CombinePlanCheck && e.CompactChecks && initCheck.account != "" && initCheck.grantee != "",
		writerAccount:       initCheck.account,
		writerGrantee:       initCheck.grantee,
		oomConfig:           initCheck.oomConfig,
		legacyPK:            initCheck.legacyPK,
		extendFirst:         extendFirst,
		reverseGroupSeek:    reverseGroupSeek,
		successors:          successors, beforeCommit: h.BeforeCommit}, nil
}

func (r *tidbRun) Run(ctx context.Context) (Result, error) {
	start := time.Now()
	out, err := r.run(ctx, r.read, r.write)
	// The shared loop uses one deadline for duration and window. Attribute
	// a scan or pacing wait interrupted by the window to its actual fence.
	w, d := r.req.Window, r.req.Remaining.Duration
	if r.limiter != nil && out.Reason == oak.ControlledTimeout && (out.Phase == "select" || out.Phase == "") &&
		!w.Unlimited && !time.Now().Before(w.End) && ctx.Err() == nil && (d == nil || !start.Add(*d).Before(w.End)) {
		out.Reason = oak.ControlledGuardDenied
		err = ErrWindow
	}
	return out, err
}

// A single transaction per batch. The controller must reconcile failed
// registration and any uncertain result. No error authorizes local replay.
func (r *tidbRun) write(ctx context.Context, page []Cursor, b Batch, out *Result) (failure error) {
	if !r.scanOnly && r.planCheckDue(r.now()) {
		out.Phase = "structure"
		checkCtx, checkCancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
		_, err := r.checkCurrentPlan(checkCtx, r.conn)
		checkCancel()
		if err != nil {
			r.forcePlanRecheck = true
			r.invalidateReadCaches()
			return err
		}
		if err := r.checkTime(ctx); err != nil {
			return err
		}
		r.markPlanChecked(r.now())
	}
	op, writeCtx, cancel := statementContexts(ctx, r.req.Remaining.Statement)
	defer cancel()
	if r.scanOnly {
		// The sole key is a scan boundary, never a DELETE candidate.
		if err := r.guardPage(op, r.conn, b, out, true); err != nil {
			r.forcePlanRecheck = true
			r.invalidateReadCaches()
			return err
		}
		r.markPlanChecked(r.now())
		if err := r.finishGuard(op, b); err != nil {
			r.forcePlanRecheck = true
			r.invalidateReadCaches()
			return err
		}
		out.Effect = NoWrite
		r.recordPage(b, out, 0)
		return nil
	}
	out.Phase = "begin"
	if err := op.Err(); err != nil {
		return err
	}
	txCtx, txCancel := transactionContext(op, r.req.Remaining.Statement)
	defer txCancel()
	tx, err := r.conn.BeginTx(txCtx, nil)
	if err != nil {
		r.forcePlanRecheck = true
		r.invalidateReadCaches()
		return sessionError(op, ErrTiDBWrite)
	}
	txStart := time.Now()
	var expired *BatchDiagnostic
	var recheckAfterRollback bool
	committed := false
	defer func() {
		if committed {
			return
		}
		r.forcePlanRecheck = true
		r.invalidateReadCaches()
		if err := tx.Rollback(); err != nil {
			r.lastDirectErr = 0
			r.afterLockRelease = nil
			if out.Effect == Unknown {
				failure = errors.Join(ErrCommitUnknown, ErrRollback)
			} else {
				failure = errors.Join(failure, ErrRollback)
			}
		} else {
			if out.Effect == Unknown {
				out.Effect = RolledBack
				if expired != nil {
					out.Diagnostic = expired
					failure = rolledBackGuardDeadline{failure}
				}
			}
			if recheckAfterRollback && r.planRecheckInterval > 0 {
				r.afterLockRelease = r.forcedPlanRecheck
			}
		}
	}()
	out.Phase = "lock"
	keys, scope, err := r.plan.lockScope(page)
	if err != nil {
		return err
	}
	eligible, lockDiag, directErr, err := tidbLockWithDiag(op, tx, r.plan.Plan, keys, scope, txStart)
	if err != nil {
		if lockDiag.Phase != "" {
			r.lastDiag = lockDiag
			r.lastDirectErr = directErr
			d := lockDiag
			out.Diagnostic = &d
		}
		if isTiDBSchemaError(directErr) {
			recheckAfterRollback = true
		}
		return err
	}
	if err = r.guardPage(op, tx, b, out, r.planRecheckInterval <= 0); err != nil {
		return err
	}
	var n int64
	var delDiag BatchDiagnostic
	if len(eligible) > 0 {
		out.Phase, out.Effect = "execute", Unknown
		n, delDiag, directErr, err = tidbDeleteWithDiag(writeCtx, tx, r.plan.Plan, eligible, r.req.Window, scope, txStart)
		if err != nil {
			if delDiag.Phase != "" {
				r.lastDiag = delDiag
				r.lastDirectErr = directErr
				d := delDiag
				out.Diagnostic = &d
			}
			if isTiDBSchemaError(directErr) {
				recheckAfterRollback = true
			}
			return err
		}
	}
	if r.plan.Spec.RequireFullBatch && n != int64(len(page)) {
		out.Phase = "rows_affected"
		r.lastDiag = BatchDiagnostic{Phase: "rows_affected", Kind: "partial_batch", Registered: true, Before: delDiag.Before, Elapsed: delDiag.Elapsed}
		r.lastDirectErr = 0
		d := r.lastDiag
		out.Diagnostic = &d
		return ErrPartialBatch
	}
	out.Phase = "guard"
	start := time.Now()
	if err = r.finishGuard(op, b); err != nil {
		if out.Effect == Unknown && r.lockWait != nil && r.lockWait.releaseTiDBGuard != nil && localGuardDeadline(op, err) {
			expired = &BatchDiagnostic{Phase: "guard", Kind: "deadline", Registered: true,
				Before: start.Sub(txStart), Elapsed: time.Since(start)}
		}
		return err
	}
	out.Phase, out.Effect = "commit", Unknown
	commitStart := time.Now()
	committed = true // database/sql owns completion after Commit is attempted.
	if commitErr := tx.Commit(); commitErr != nil {
		diag := classifyBatchDiagnostic("commit", commitErr, op, true, commitStart.Sub(txStart), time.Since(commitStart))
		r.lastDiag = diag
		r.lastDirectErr = 0
		out.Diagnostic = &diag
		return ErrCommitUnknown
	}
	out.Effect = Committed
	if r.planRecheckInterval > 0 {
		r.batchesSincePlanCheck++
	}
	r.recordPage(b, out, n)
	return nil
}

func (r *tidbRun) guardPage(op context.Context, q mysqlQuery, b Batch, out *Result, checkPlan bool) error {
	if checkPlan {
		out.Phase = "structure"
		if _, err := r.checkCurrentPlan(op, q); err != nil {
			return err
		}
	}
	out.Phase = "guard"
	if err := r.checkTime(op); err != nil {
		return err
	}
	permit, err := r.hooks.BeforeStatement(op, copyBatch(b))
	if err != nil {
		return hookFailure{err}
	}
	if permit.Batch != b.ControlledBatch || !permit.Registered || !permit.Authorized {
		return ErrBeforeStatement
	}
	if err := r.checkTime(op); err != nil {
		return err
	}
	return nil
}

func (r *tidbRun) finishGuard(op context.Context, b Batch) error {
	if err := r.checkTime(op); err != nil {
		return err
	}
	if err := r.beforeCommit(op, copyBatch(b)); err != nil {
		return hookFailure{err}
	}
	if err := r.checkTime(op); err != nil {
		return err
	}
	return nil
}

func (r *tidbRun) recordPage(b Batch, out *Result, n int64) {
	out.CommittedRows += n
	out.Batches++
	out.Ack = Unconfirmed
	b.Next.Confirmed = out.CommittedRows
	out.LastReceipt = &Receipt{ControlledReceipt: oak.ControlledReceipt{Number: b.Number, AffectedRows: n, CommittedRows: out.CommittedRows}, Batch: b}
}
