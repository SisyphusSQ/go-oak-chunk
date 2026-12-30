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
	tidbRecheckInterval = 30 * time.Second
	tidbRecheckBatches  = 50
)

type tidbExplainKey struct {
	stmt         string
	limit        int
	shape        string
	index        string
	digest       string
	groupOrdinal int
	groupValid   bool
	groupValue   string
	exact        bool
	mode         tidbScanOrder
}

type tidbExplainCache struct {
	valid bool
	key   tidbExplainKey
}

func (c *tidbExplainCache) matches(key tidbExplainKey) bool {
	return c != nil && c.valid && c.key == key
}

func (c *tidbExplainCache) store(key tidbExplainKey) {
	if c == nil {
		return
	}
	c.key = key
	c.valid = true
}

func (c *tidbExplainCache) reset() {
	if c == nil {
		return
	}
	c.valid = false
	c.key = tidbExplainKey{}
}

type tidbRun struct {
	engine              TiDBEngine
	limiter             *tidbLimiter
	scanRows            int
	scanOnly            bool
	dense               bool
	successors          tidbSuccessorBudget
	explainCache        tidbExplainCache
	recheckedAt         time.Time
	batchesSinceRecheck int
	nowFn               func() time.Time
	*mysqlRun           // common lifecycle, budget, batching and receipt handling only
	plan                TiDBPlan
	beforeCommit        func(context.Context, Batch) error
}

func (r *tidbRun) now() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

func (r *tidbRun) needsRecheck() bool {
	if r.recheckedAt.IsZero() || r.batchesSinceRecheck >= tidbRecheckBatches {
		return true
	}
	elapsed := r.now().Sub(r.recheckedAt)
	return elapsed < 0 || elapsed >= tidbRecheckInterval
}

func (r *tidbRun) invalidateRuntimeCaches() {
	r.explainCache.reset()
	r.recheckedAt = time.Time{}
	r.batchesSinceRecheck = 0
}

func (r *tidbRun) ensureRecheck(op context.Context, out *Result) error {
	if !r.needsRecheck() {
		return nil
	}
	out.Phase = "structure"
	if _, err := r.engine.recheck(op, r.conn, r.req.Writer, r.plan); err != nil {
		r.invalidateRuntimeCaches()
		return err
	}
	r.recheckedAt = r.now()
	r.batchesSinceRecheck = 0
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
	check, err := e.writer(ctx, q, s)
	if err != nil {
		return TiDBPlan{}, err
	}
	p, err := e.shape(ctx, q, expected.Spec, check)
	if err != nil {
		return TiDBPlan{}, err
	}
	fresh := TiDBPlan{Plan: p, Fallback: expected.Fallback}
	if len(expected.GroupColumns) > 0 {
		cfg := p.Spec.TiDBScan
		if cfg == nil || cfg.GroupIndex == "" || cfg.GroupIndex != "auto" && cfg.GroupIndex != expected.Index || expected.Fallback != "" {
			return TiDBPlan{}, ErrPlan
		}
		ok, err := tidbGroupMetadata(ctx, q, &fresh, expected.Index, expected.UsesDateIndex())
		if err != nil {
			return TiDBPlan{}, err
		}
		if !ok || !slices.Equal(fresh.GroupColumns, expected.GroupColumns) {
			return TiDBPlan{}, ErrStructure
		}
	} else if cfg := p.Spec.TiDBScan; cfg != nil {
		if !singleISOHandle(p) || cfg.GroupIndex != "" && (!cfg.AllowPrimary || expected.Fallback == "") {
			return TiDBPlan{}, ErrPlan
		}
	} else if expected.Fallback != "" {
		return TiDBPlan{}, ErrPlan
	}
	if fresh.Shape != expected.Shape {
		return TiDBPlan{}, ErrStructure
	}
	high := copyCursor(Cursor{Key: expected.HighKey}).Key
	if high != nil {
		if _, err := tidbValues(p, high); err != nil {
			return TiDBPlan{}, ErrPlan
		}
	}
	fresh.HighKey, fresh.Count = high, expected.Count
	fresh.Digest, err = fresh.digest()
	if err != nil || !matchesPlan(fresh.Plan, expected.Plan) {
		return TiDBPlan{}, ErrPlan
	}
	return fresh, nil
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
	p, err := e.recheck(op, c, req.Writer, req.Plan)
	if err != nil {
		return nil, err
	}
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
			if req.ShareGroupPreviewBudget && p.probeHit && p.continued && len(p.GroupColumns) == 2 {
				p.previewDeadline = req.Plan.previewDeadline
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
	successors := req.successorBudget(p)
	if req.UseSuccessorSplits && p.probeHit && successors.groups > 1 && len(req.Plan.successorSplits) == successors.groups {
		p.successorSplits = req.Plan.successorSplits
	}
	return &tidbRun{engine: e, limiter: l, scanRows: scanRows, mysqlRun: base, plan: p,
		successors: successors, beforeCommit: h.BeforeCommit}, nil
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
	defer func() {
		if failure != nil {
			r.invalidateRuntimeCaches()
		}
	}()
	op, writeCtx, cancel := statementContexts(ctx, r.req.Remaining.Statement)
	defer cancel()
	// Run session, catalog, privilege, FK, trigger and index rechecks outside
	// any FOR UPDATE transaction, reusing a verified check within the bounded
	// 30s / 50-batch window while always checking the first batch and retries.
	if err := r.ensureRecheck(op, out); err != nil {
		return err
	}
	if r.scanOnly {
		// The sole key is a scan boundary, never a DELETE candidate.
		if err := r.guardPage(op, b, out); err != nil {
			return err
		}
		if err := r.finishGuard(op, b); err != nil {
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
		return sessionError(op, ErrTiDBWrite)
	}
	txStart := time.Now()
	var expired *BatchDiagnostic
	committed := false
	defer func() {
		if committed {
			return
		}
		if err := tx.Rollback(); err != nil {
			r.lastDirectErr = 0
			if out.Effect == Unknown {
				failure = errors.Join(ErrCommitUnknown, ErrRollback)
			} else {
				failure = errors.Join(failure, ErrRollback)
			}
		} else if out.Effect == Unknown {
			out.Effect = RolledBack
			if expired != nil {
				out.Diagnostic = expired
				failure = rolledBackGuardDeadline{failure}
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
		return err
	}
	if err = r.guardPage(op, b, out); err != nil {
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
	r.recordPage(b, out, n)
	return nil
}

func (r *tidbRun) guardPage(op context.Context, b Batch, out *Result) error {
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
	r.batchesSinceRecheck++
	out.CommittedRows += n
	out.Batches++
	out.Ack = Unconfirmed
	b.Next.Confirmed = out.CommittedRows
	out.LastReceipt = &Receipt{ControlledReceipt: oak.ControlledReceipt{Number: b.Number, AffectedRows: n, CommittedRows: out.CommittedRows}, Batch: b}
}
