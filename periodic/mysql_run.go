package periodic

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

var _ MySQLAPI = MySQLEngine{}

type mysqlRun struct {
	conn             *sql.Conn
	req              MySQLRequest
	hooks            MySQLHooks
	lockWait         *serialLockWaitState
	released         int
	lastDiag         BatchDiagnostic
	lastDirectErr    uint16
	afterLockRelease func(context.Context) error
	started          atomic.Bool
	mu               sync.Mutex
	stopped          bool
	cancel           context.CancelFunc
	done             chan struct{}
}

// NewRun re-derives the approved plan on the pinned writer. The caller
// retains the lock and the connection until reconciliation and release.
func (MySQLEngine) NewRun(ctx context.Context, conn *sql.Conn, req MySQLRequest, h MySQLHooks) (Runner, error) {
	if err := req.Lag.validate(h.LagGuard != nil, h.BeforeBatch != nil, h.BeforeStatement != nil, h.AfterCommit != nil); err != nil {
		return nil, err
	}
	if ctx == nil || conn == nil {
		return nil, ErrIdentity
	}
	if err := validateRequest(req); err != nil {
		return nil, err
	}
	op, cancel := context.WithTimeout(ctx, req.Remaining.Statement)
	defer cancel()
	if err := checkWriter(op, conn, req.Writer); err != nil {
		return nil, err
	}
	plan, err := inspectPlan(op, conn, req.Plan.Spec)
	if err != nil {
		return nil, err
	}
	if !matchesPlan(plan, req.Plan) {
		return nil, ErrPlan
	}
	req.Plan = plan
	if req.Resume != nil {
		if err := validateCursor(plan, *req.Resume); err != nil {
			return nil, err
		}
		checkpoint := copyCursor(*req.Resume)
		req.Resume = &checkpoint
	}
	if req.Remaining.Rows != nil {
		n := *req.Remaining.Rows
		req.Remaining.Rows = &n
	}
	if req.Remaining.Duration != nil {
		d := *req.Remaining.Duration
		req.Remaining.Duration = &d
	}
	if err := op.Err(); err != nil {
		return nil, err
	}
	var lw *serialLockWaitState
	if h.ReleaseLockWait != nil || h.ReleaseTerminalLockWait != nil {
		lw = newSerialLockWaitState(isMySQLRetryableError)
	}
	return &mysqlRun{conn: conn, req: req, hooks: h, lockWait: lw, done: make(chan struct{})}, nil
}

// SerialLockWaitStatsV1 reports completed lock-wait retries and circuit-breaker
// limit flags (consecutive, total). Read only after Wait.
func (r *mysqlRun) SerialLockWaitStatsV1() (int, bool, bool) {
	select {
	case <-r.done:
		if r.lockWait != nil {
			return r.lockWait.total, r.lockWait.consecutiveHit, r.lockWait.totalHit
		}
	default:
	}
	return 0, false, false
}

func (r *mysqlRun) nextBatchNumber(out Result) int {
	return r.req.NextNumber + out.Batches + r.released
}

func matchesPlan(actual, approved Plan) bool {
	return slices.Equal(actual.ScanOrder, approved.ScanOrder) && actual.Digest == approved.Digest && actual.Version == approved.Version && actual.Shape == approved.Shape &&
		actual.Spec.KeyIndex == approved.Spec.KeyIndex && actual.Spec.ForceIndex == approved.Spec.ForceIndex &&
		actual.Index == approved.Index && actual.Time == approved.Time && slices.Equal(actual.Prefix, approved.Prefix) && slices.Equal(actual.PK, approved.PK)
}

func validateRequest(req MySQLRequest) error {
	return validateBindings(req, MySQLTime)
}

func validateBindings(req MySQLRequest, strategy Strategy) error {
	p, b, w, l := req.Plan, req.Binding, req.Window, req.Remaining
	scanOnly := strategy == MySQLPrimary && p.Count.State == "not_requested" && p.Count.Rows == 0
	if p.Spec.Strategy != strategy || p.Digest == "" || p.Digest != b.ApprovedDigest || p.Version != p.Spec.mysqlVersion() ||
		strings.TrimSpace(b.TaskID) == "" || strings.TrimSpace(b.RunID) == "" || strings.TrimSpace(b.UnitID) == "" || b.Epoch == 0 ||
		(!scanOnly && p.Count.State != "exact" && p.Count.State != "at_least") || p.Count.Rows < 0 || p.Count.At.IsZero() {
		return ErrPlan
	}
	if req.Writer.Target != p.Spec.Target || req.Writer.ConnectionID == 0 || req.Writer.LockName == "" || p.Spec.Target.TableID == "" || p.Spec.Target.AccountDigest == "" {
		return ErrIdentity
	}
	if w.Unlimited {
		if !w.Start.IsZero() || !w.End.IsZero() {
			return ErrWindow
		}
	} else if !validBound(w.Start) || !validBound(w.End) || !w.Start.Before(w.End) {
		return ErrWindow
	}
	if l.BatchSize < 1 || l.BatchSize > 5000 || l.RowsPerSec < 1 || l.RowsPerSec > 10000 ||
		l.Statement <= 0 || l.Statement > 5*time.Second || l.Receipt <= 0 ||
		(l.Rows != nil && (*l.Rows < 0 || *l.Rows > 1000000)) ||
		(l.Duration != nil && (*l.Duration < 0 || *l.Duration > time.Hour)) {
		return ErrBudget
	}
	if req.Confirmed < 0 || req.NextNumber < 1 || req.NextNumber == math.MaxInt {
		return ErrCursor
	}
	if strategy != MySQLTime {
		return nil
	}
	if c := req.Resume; c != nil {
		if c.Version != p.Version || c.Digest != p.Digest || c.RunID != b.RunID || c.Partition != "" || c.Number < 1 || c.Number != req.NextNumber-1 || c.Confirmed != req.Confirmed {
			return ErrCursor
		}
	} else if req.NextNumber != 1 || req.Confirmed != 0 {
		return ErrCursor
	}
	return nil
}

func validBound(t time.Time) bool {
	_, offset := t.Zone()
	return offset == 0 && t.Year() >= 1000 && t.Year() <= 9999
}

func copyCursor(c Cursor) Cursor {
	c.Key = slices.Clone(c.Key)
	for i := range c.Key {
		c.Key[i] = slices.Clone(c.Key[i])
	}
	return c
}
func copyBatch(b Batch) Batch { b.Next = copyCursor(b.Next); return b }

func (r *mysqlRun) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = true
	if r.cancel != nil {
		r.cancel()
	}
}
func (r *mysqlRun) Wait(ctx context.Context) error {
	if ctx == nil {
		return ErrPlan
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *mysqlRun) Run(parent context.Context) (Result, error) {
	return r.run(parent, r.read, r.write)
}

// Share the one-shot control loop only. All target I/O stays dialect-specific.
func (r *mysqlRun) run(parent context.Context, read func(context.Context, *Cursor, int) ([]Cursor, error), write func(context.Context, []Cursor, Batch, *Result) error) (out Result, err error) {
	if parent == nil {
		return out, ErrPlan
	}
	if !r.started.CompareAndSwap(false, true) {
		return out, oak.ErrExecutorAlreadyRun
	}
	req := r.req
	out = Result{Effect: NoWrite, Ack: NotDue, CommittedRows: req.Confirmed, ConfirmedRows: req.Confirmed, DurableCursor: req.Resume, NextNumber: req.NextNumber}
	ctx, readCtx, cancel := runContexts(parent, req.Window, req.Remaining.Duration)
	r.mu.Lock()
	r.cancel = cancel
	if r.stopped {
		cancel()
	}
	r.mu.Unlock()
	defer func() {
		cancel()
		r.mu.Lock()
		r.cancel = nil
		r.mu.Unlock()
		if recover() != nil {
			switch out.Effect {
			case Unknown:
				out.Reason, err = oak.ControlledUnknown, ErrCommitUnknown
			case Committed:
				out.Reason, err = oak.ControlledFailed, ErrReceipt
			default:
				out.Reason, err = oak.ControlledFailed, errors.New("periodic: callback or execution panic")
			}
		}
		out.NextNumber = r.nextBatchNumber(out)
		close(r.done)
	}()
	if parent.Err() != nil {
		return failed(out, parent.Err())
	}
	if d := req.Remaining.Duration; d != nil && *d == 0 {
		out.Reason = oak.ControlledBudgetReached
		return out, nil
	}
	for {
		limit := req.Remaining.BatchSize
		if r.lockWait != nil {
			limit = r.lockWait.limit("", limit)
		}
		if rows := req.Remaining.Rows; rows != nil {
			left := *rows - (out.CommittedRows - req.Confirmed)
			if left == 0 {
				out.Reason = oak.ControlledBudgetReached
				return out, nil
			}
			limit = min(limit, int(left))
		}
		if err = r.checkTime(ctx); err != nil {
			return failed(out, err)
		}
		started := time.Now()
		out.Last, out.LastReceipt, out.Diagnostic = nil, nil, nil
		out.Effect, out.Ack, out.Phase = NoWrite, NotDue, "select"
		r.lastDiag, r.lastDirectErr, r.afterLockRelease = BatchDiagnostic{}, 0, nil
		if out.CommittedRows > math.MaxInt64-int64(limit) || out.Batches+r.released >= math.MaxInt-req.NextNumber {
			return failed(out, ErrBudget)
		}
		page, readErr := read(readCtx, out.DurableCursor, limit)
		if readErr == nil {
			readErr = r.checkTime(readCtx)
		}
		if readErr != nil {
			readErr = readStopError(readErr, r.checkTime(ctx))
			return failed(out, readErr)
		}
		if len(page) == 0 {
			out.Reason = oak.ControlledExhausted
			return out, nil
		}
		if len(page) > limit {
			return failed(out, ErrCandidate)
		}
		batch, batchErr := r.batch(page, limit, out)
		if batchErr != nil {
			return failed(out, batchErr)
		}
		out.Last = &batch
		if err = r.prepare(ctx, batch, &out); err != nil {
			return failed(out, err)
		}
		if err = write(ctx, page, batch, &out); err != nil {
			if recovered, stopErr := r.handleSerialLockWait(ctx, readCtx, batch, &out, err); recovered {
				continue
			} else {
				return failed(out, stopErr)
			}
		}
		if err = r.receipt(ctx, &out); err != nil {
			return failed(out, err)
		}
		if r.lockWait != nil {
			r.lockWait.recordCommit("", req.Remaining.BatchSize)
		}
		if rows := req.Remaining.Rows; rows != nil && out.CommittedRows-req.Confirmed == *rows {
			out.Reason = oak.ControlledBudgetReached
			return out, nil
		}
		if err = pace(readCtx, started, out.LastReceipt.AffectedRows, req.Remaining.RowsPerSec); err != nil {
			err = readStopError(err, r.checkTime(ctx))
			return failed(out, err)
		}
	}
}

func (r *mysqlRun) checkTime(ctx context.Context) error {
	now := time.Now()
	if w := r.req.Window; !w.Unlimited && (now.Before(w.Start) || !now.Before(w.End)) {
		return ErrWindow
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if end, ok := ctx.Deadline(); ok && !now.Before(end) {
		return context.DeadlineExceeded
	}
	return nil
}

func (r *mysqlRun) read(ctx context.Context, after *Cursor, limit int) ([]Cursor, error) {
	op, cancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
	defer cancel()
	page, err := readPage(op, r.conn, r.req.Plan, after, limit)
	if op.Err() != nil {
		return nil, op.Err()
	}
	return page, err
}

func (r *mysqlRun) batch(page []Cursor, limit int, out Result) (Batch, error) {
	req := r.req
	b := oak.ControlledBatch{Number: r.nextBatchNumber(out), Limit: limit, CommittedRows: out.CommittedRows}
	next := copyCursor(page[len(page)-1])
	next.Version, next.RunID, next.Digest = req.Plan.Version, req.Binding.RunID, req.Plan.Digest
	next.Number, next.Confirmed = b.Number, b.CommittedRows
	digest, err := planHash(req.Binding, b, page)
	if err != nil {
		return Batch{}, err
	}
	return Batch{ControlledBatch: b, Binding: req.Binding, Writer: req.Writer, CandidateDigest: digest, Next: next}, nil
}

func (r *mysqlRun) isRecoverableLockWait(ctx context.Context, out Result, cause error) bool {
	if r.lockWait == nil || r.lastDirectErr == 0 || !r.lockWait.isRetryable(r.lastDirectErr) ||
		ctx.Err() != nil || out.Diagnostic == nil ||
		out.Diagnostic.Kind != "server" || out.Diagnostic.ErrorNumber != r.lastDirectErr ||
		errors.Is(cause, ErrRollback) || errors.Is(cause, ErrCommitUnknown) || errors.Is(cause, ErrPrimaryCheckpoint) {
		return false
	}
	if out.Phase == "execute" && out.Effect == RolledBack && out.Ack == NotDue && out.Diagnostic.Registered {
		return true
	}
	if out.Phase == "lock" && out.Effect == NoWrite && out.Ack == NotDue && !out.Diagnostic.Registered {
		return true
	}
	return false
}

func (r *mysqlRun) willSettleRegisteredLockWait(ctx context.Context, out Result, cause error) bool {
	return r.isRecoverableLockWait(ctx, out, cause) && out.Diagnostic.Registered &&
		(r.hooks.ReleaseLockWait != nil || r.hooks.ReleaseTerminalLockWait != nil)
}

func (r *mysqlRun) handleSerialLockWait(ctx, readCtx context.Context, b Batch, out *Result, cause error) (bool, error) {
	runAfter := func(baseErr error) error {
		if r.afterLockRelease == nil {
			return baseErr
		}
		fn := r.afterLockRelease
		r.afterLockRelease = nil
		if afterErr := fn(ctx); afterErr != nil {
			return errors.Join(baseErr, afterErr)
		}
		return baseErr
	}
	release := r.hooks.ReleaseLockWait
	guard := r.canReleaseTiDBGuard(ctx, readCtx, b, *out, cause)
	if guard {
		release = r.lockWait.releaseTiDBGuard
		r.lockWait.releaseTiDBGuard = nil
	} else if !r.isRecoverableLockWait(ctx, *out, cause) {
		return false, runAfter(cause)
	}
	diag := *out.Diagnostic
	canRetry := release != nil && r.lockWait.canRetry() && r.checkTime(ctx) == nil && readCtx.Err() == nil
	if canRetry {
		if err := invokeSerialReleaseHook(ctx, r.req.Remaining.Receipt, release, b, diag); err != nil {
			out.Ack = Unconfirmed
			r.afterLockRelease = nil
			return false, err
		}
		if diag.Registered {
			r.released++
		}
		if err := runAfter(nil); err != nil {
			out.Ack = Durable
			return false, errors.Join(cause, err)
		}
		delay := r.lockWait.recordWait("", b.Limit)
		if guard {
			delay += tiDBGuardJitter()
		}
		out.Ack = Durable
		if waitErr := waitSerialBackoff(ctx, readCtx, delay, r.checkTime); waitErr != nil {
			out.Phase = "backoff"
			out.Diagnostic = nil
			return false, waitErr
		}
		out.Diagnostic = nil
		return true, nil
	}
	if guard {
		return false, runAfter(cause)
	}
	r.lockWait.markExhausted()
	if r.hooks.ReleaseTerminalLockWait != nil {
		if err := invokeSerialReleaseHook(ctx, r.req.Remaining.Receipt, r.hooks.ReleaseTerminalLockWait, b, diag); err != nil {
			out.Ack = Unconfirmed
			r.afterLockRelease = nil
			return false, err
		}
		if diag.Registered {
			r.released++
		}
		if err := runAfter(nil); err != nil {
			out.Ack = Durable
			return false, errors.Join(cause, err)
		}
		out.Ack = Durable
		return false, cause
	}
	return false, runAfter(cause)
}

func (r *mysqlRun) prepare(ctx context.Context, b Batch, out *Result) error {
	if r.req.Lag.Mode == LagRequired {
		out.Phase = "lag"
		if err := r.hooks.LagGuard(ctx, b.ControlledBatch); err != nil {
			return hookFailure{err}
		}
		if err := r.checkTime(ctx); err != nil {
			return err
		}
	}
	out.Phase = "prepare"
	if err := r.hooks.BeforeBatch(ctx, copyBatch(b)); err != nil {
		return hookFailure{err}
	}
	return r.checkTime(ctx)
}

func pace(ctx context.Context, start time.Time, rows, rate int64) error {
	wait := time.Duration((rows*int64(time.Second)+rate-1)/rate) - time.Since(start)
	if wait <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// One transaction per batch. Never create a fresh deadline between the
// synchronous fence and the write. A failed COMMIT is never replayed.
func (r *mysqlRun) write(ctx context.Context, page []Cursor, b Batch, out *Result) error {
	return r.writeChecked(ctx, page, b, out, inspectPlan)
}
func (r *mysqlRun) writeChecked(ctx context.Context, page []Cursor, b Batch, out *Result, inspect func(context.Context, mysqlQuery, Spec) (Plan, error)) (failure error) {
	op, writeCtx, cancel := statementContexts(ctx, r.req.Remaining.Statement)
	defer cancel()
	out.Phase = "begin"
	if err := op.Err(); err != nil {
		return err
	}
	txCtx, txCancel := transactionContext(op, r.req.Remaining.Statement)
	defer txCancel()
	tx, err := r.conn.BeginTx(txCtx, nil)
	if err != nil {
		return sessionError(op, ErrWrite)
	}
	txStart := time.Now()
	defer func() {
		// Preserve a failed cleanup of a read/lock transaction as a distinct
		// diagnostic. It does not imply a DELETE was sent.
		if out.Effect == NoWrite {
			if rb := tx.Rollback(); rb != nil {
				r.lastDirectErr = 0
				failure = errors.Join(failure, ErrRollback)
			}
		} else if out.Effect == Unknown && failure == nil {
			// A driver panic can leave a transaction open. Never infer the
			// disposition of an attempted commit from a second rollback.
			_ = tx.Rollback()
		}
	}()
	out.Phase = "structure"
	if err = pinPage(op, tx, r.req.Plan); err != nil {
		return err
	}
	out.Phase = "identity"
	if err = checkWriter(op, tx, r.req.Writer); err != nil {
		return err
	}
	out.Phase = "structure"
	fresh, err := inspect(op, tx, r.req.Plan.Spec)
	if err != nil {
		return err
	}
	if !matchesPlan(fresh, r.req.Plan) {
		return ErrStructure
	}
	out.Phase = "lock"
	lockDiag, directErr, err := lockPageWithDiag(op, tx, fresh, page, txStart)
	if err != nil {
		if lockDiag.Phase != "" {
			r.lastDiag = lockDiag
			r.lastDirectErr = directErr
			d := lockDiag
			out.Diagnostic = &d
		}
		return err
	}
	if err = r.checkTime(op); err != nil {
		return err
	}
	out.Phase = "guard"
	permit, err := r.hooks.BeforeStatement(op, copyBatch(b))
	if err != nil {
		return hookFailure{err}
	}
	if permit.Batch != b.ControlledBatch || !permit.Registered || !permit.Authorized {
		return ErrBeforeStatement
	}
	if err = r.checkTime(op); err != nil {
		return err
	}
	out.Effect, out.Phase = Unknown, "execute"
	n, delDiag, directErr, err := deletePageWithDiag(writeCtx, tx, fresh, page, r.req.Window, txStart)
	if err != nil {
		if delDiag.Phase != "" {
			r.lastDiag = delDiag
			r.lastDirectErr = directErr
		}
	} else if fresh.Spec.RequireFullBatch && n != int64(len(page)) {
		out.Phase = "rows_affected"
		err = ErrPartialBatch
		r.lastDiag = BatchDiagnostic{Phase: "rows_affected", Kind: "partial_batch", Registered: true, Before: delDiag.Before, Elapsed: delDiag.Elapsed}
		r.lastDirectErr = 0
	} else if err = r.checkTime(op); err != nil {
		r.lastDiag = classifyBatchDiagnostic("execute", err, op, true, delDiag.Before, delDiag.Elapsed)
		r.lastDirectErr = 0
	}
	if err != nil {
		if r.lastDiag.Phase != "" {
			d := r.lastDiag
			out.Diagnostic = &d
		}
		if tx.Rollback() != nil {
			r.lastDirectErr = 0
			return errors.Join(ErrCommitUnknown, ErrRollback)
		}
		out.Effect = RolledBack
		return err
	}
	out.Phase = "commit"
	commitStart := time.Now()
	if err = tx.Commit(); err != nil {
		diag := classifyBatchDiagnostic("commit", err, op, true, commitStart.Sub(txStart), time.Since(commitStart))
		r.lastDiag = diag
		r.lastDirectErr = 0
		out.Diagnostic = &diag
		return ErrCommitUnknown
	}
	out.CommittedRows += n
	out.Batches++
	out.Effect, out.Ack = Committed, Unconfirmed
	b.Next.Confirmed = out.CommittedRows
	out.LastReceipt = &Receipt{ControlledReceipt: oak.ControlledReceipt{Number: b.Number, AffectedRows: n, CommittedRows: out.CommittedRows}, Batch: b}
	return nil
}

func (r *mysqlRun) receipt(ctx context.Context, out *Result) error {
	out.Phase = "receipt"
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	receipt := *out.LastReceipt
	receipt.Batch = copyBatch(receipt.Batch)
	if err := r.hooks.AfterCommit(op, receipt); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	// A nil acknowledgement is the controller's durable confirmation, even
	// when the parent was cancelled while the target committed.
	c := copyCursor(out.LastReceipt.Batch.Next)
	out.DurableCursor = &c
	out.ConfirmedRows = out.CommittedRows
	out.Ack = Durable
	out.Phase = ""
	return nil
}

// Keep errors.Is semantics for business sentinels without publishing private
// hook diagnostics or returning the original error in the unwrap chain.
type hookFailure struct{ cause error }

func (h hookFailure) Error() string        { return "periodic: controller refused operation" }
func (h hookFailure) Is(target error) bool { return errors.Is(h.cause, target) }

func failed(out Result, err error) (Result, error) {
	switch {
	case out.Effect == Unknown:
		out.Reason = oak.ControlledUnknown
	case out.Ack == Unconfirmed:
		out.Reason = oak.ControlledFailed
	case errors.Is(err, context.Canceled):
		out.Reason = oak.ControlledCanceled
	case errors.Is(err, context.DeadlineExceeded):
		out.Reason = oak.ControlledTimeout
	case errors.Is(err, ErrWindow) || out.Phase == "guard" || out.Phase == "lag" || out.Phase == "prepare":
		out.Reason = oak.ControlledGuardDenied
	default:
		out.Reason = oak.ControlledFailed
	}
	return out, err
}
