package periodic

import (
	"context"
	"database/sql"
	"errors"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type primaryRun struct {
	*mysqlRun
	pace         *primaryReadPacer
	scan         PrimaryLimits
	save         func(context.Context, PrimaryEvent) error
	cursor       PrimaryCursor
	segment      PrimaryEvent
	enforce      bool
	yieldAt      time.Time
	lastEmpty    bool
	mixedThrough string
}

var errPrimaryYield = errors.New("periodic: primary scan paused")

func primaryCheckpoint(p Plan, req PrimaryRequest) (PrimaryCursor, error) {
	c := PrimaryCursor{Version: p.Version, RunID: req.Binding.RunID, Digest: p.Digest}
	if req.Checkpoint == nil {
		if req.NextNumber != 1 || req.Confirmed != 0 {
			return PrimaryCursor{}, ErrCursor
		}
		return c, nil
	}
	saved := *req.Checkpoint
	if saved.Version != c.Version || saved.RunID != c.RunID || saved.Digest != c.Digest ||
		saved.Pending || saved.Blocked || saved.Complete ||
		saved.Number != req.NextNumber-1 || saved.Confirmed != req.Confirmed ||
		saved.Scanned < saved.Confirmed || saved.Scanned > req.Scan.Rows ||
		saved.Elapsed < 0 || saved.Elapsed > req.Scan.Duration ||
		saved.Number == 0 && saved.Confirmed != 0 || int64(saved.Number) > saved.Scanned {
		return PrimaryCursor{}, ErrCursor
	}
	if p.Spec.BoundedScan {
		if saved.High == "" || saved.After == saved.High || saved.After == "" && saved.Number != 0 {
			return PrimaryCursor{}, ErrCursor
		}
		for _, key := range []string{saved.High, saved.After} {
			if key != "" {
				if _, err := p.scanArgs(saved.High, key); err != nil {
					return PrimaryCursor{}, ErrCursor
				}
			}
		}
		return saved, nil
	}
	if _, err := primaryKey(p, saved.High); err != nil {
		return PrimaryCursor{}, ErrCursor
	}
	if saved.After == "" {
		if saved.Number != 0 {
			return PrimaryCursor{}, ErrCursor
		}
	} else if _, err := primaryKey(p, saved.After); err != nil || primaryCompare(saved.After, saved.High) >= 0 {
		return PrimaryCursor{}, ErrCursor
	}
	return saved, nil
}

// NewRun borrows the dedicated, locked writer. A primary scan cannot resume
// from the time-index Resume field: empty segments advance without a receipt.
func (e PrimaryEngine) NewRun(ctx context.Context, conn *sql.Conn, req PrimaryRequest, h PrimaryHooks) (Runner, error) {
	if req.Plan.Count.State == "not_requested" {
		return nil, ErrPlan
	}
	run, err := e.newPrimaryRun(ctx, conn, req, h)
	if err != nil {
		return nil, err
	}
	return run, nil
}

func (PrimaryEngine) newPrimaryRun(ctx context.Context, conn *sql.Conn, req PrimaryRequest, h PrimaryHooks) (*primaryRun, error) {
	if err := req.Lag.validate(h.LagGuard != nil, h.BeforeBatch != nil, h.BeforeStatement != nil, h.AfterCommit != nil); err != nil {
		return nil, err
	}
	if h.Save == nil {
		return nil, ErrPrimaryCheckpoint
	}
	if ctx == nil || conn == nil {
		return nil, ErrIdentity
	}
	if err := validateBindings(req.MySQLRequest, MySQLPrimary); err != nil {
		return nil, err
	}
	if req.Resume != nil {
		return nil, ErrCursor
	}
	if req.Scan.Span <= 0 || req.Scan.Span > PrimaryMaxSpan || req.Scan.Rows <= 0 || req.Scan.Duration <= 0 ||
		req.EnforceTotalBudget && (req.Remaining.Rows == nil || *req.Remaining.Rows == 0) {
		return nil, ErrBudget
	}
	op, cancel := context.WithTimeout(ctx, req.Remaining.Statement)
	defer cancel()
	if err := checkWriter(op, conn, req.Writer); err != nil {
		return nil, err
	}
	p, err := primaryInspect(op, conn, req.Plan.Spec)
	if err != nil {
		return nil, err
	}
	if !matchesPlan(p, req.Plan) {
		return nil, ErrPlan
	}
	c, err := primaryCheckpoint(p, req)
	if err != nil {
		return nil, err
	}
	req.Plan = p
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
	r := &primaryRun{
		mysqlRun: &mysqlRun{req: req.MySQLRequest, conn: conn, hooks: h.MySQLHooks, lockWait: lw, done: make(chan struct{})},
		scan:     req.Scan, cursor: c, save: h.Save, enforce: req.EnforceTotalBudget, yieldAt: req.YieldAt,
	}
	r.hooks.AfterCommit = func(ctx context.Context, receipt Receipt) error {
		event := r.segment
		event.Phase = PrimaryReceipt
		event.Cursor.Number = receipt.Number
		event.Cursor.Confirmed = receipt.CommittedRows
		event.Cursor.Pending = false
		event.Cursor.After = event.Upper
		event.Cursor.Complete = event.Upper == event.Cursor.High
		if err := h.AfterCommit(context.WithValue(ctx, primaryEventKey{}, event), receipt); err != nil {
			return err
		}
		r.cursor = event.Cursor
		return nil
	}
	return r, nil
}

func (r *primaryRun) Run(ctx context.Context) (Result, error) {
	out, err := r.mysqlRun.run(ctx, r.readPrimary, r.writePrimary)
	// Only the separately persisted PrimaryCursor includes nonmatching keys.
	out.DurableCursor = nil
	if err == errPrimaryYield {
		out.Reason, out.Phase = oak.ControlledBudgetReached, PrimaryYield
		return out, nil
	}
	return out, err
}

func (r *primaryRun) checkpoint(ctx context.Context, event PrimaryEvent) error {
	op, cancel := context.WithTimeout(ctx, r.req.Remaining.Receipt)
	defer cancel()
	if err := r.save(op, event); err != nil {
		return errors.Join(ErrPrimaryCheckpoint, hookFailure{err})
	}
	r.cursor = event.Cursor
	return nil
}

// Each read shares one deadline across its queries. Only the remaining
// scan time and the enclosing run can shorten the one-minute read limit.
// The write fence and DELETE retain their separate Remaining.Statement.
func (r *primaryRun) readContext(ctx context.Context, elapsed time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, min(time.Minute, r.scan.Duration-elapsed))
}

// Optional breaker for callers whose entire remaining pass must fit the
// deletion allowance. Recount before the first write and pin the same high key.
func (r *primaryRun) precheck(ctx context.Context) error {
	op, cancel := r.readContext(ctx, r.cursor.Elapsed)
	defer cancel()
	started := time.Now()
	if r.cursor.High == "" {
		high, err := primaryHigh(op, r.conn, r.req.Plan)
		if err != nil {
			return err
		}
		r.cursor.High = high
		if high == "" {
			r.cursor.Complete = true
			return nil
		}
	}
	allowance := *r.req.Remaining.Rows
	observed, err := primaryCount(op, r.conn, r.req.Plan, allowance, r.cursor, r.pace)
	if err != nil {
		return err
	}
	if observed.Rows > allowance {
		return ErrPrimaryMaxRows
	}
	elapsed := time.Since(started)
	if elapsed >= r.scan.Duration-r.cursor.Elapsed {
		return ErrBudget
	}
	r.cursor.Elapsed += elapsed
	return r.checkTime(op)
}

func (r *primaryRun) readPrimary(ctx context.Context, _ *Cursor, limit int) ([]Cursor, error) {
	for {
		if err := r.checkTime(ctx); err != nil {
			return nil, err
		}
		if r.cursor.Complete {
			return nil, nil
		}
		if r.pace != nil && r.cursor.Scanned < r.scan.Rows && (r.yieldAt.IsZero() || r.pace.next.Before(r.yieldAt)) {
			if err := r.pace.wait(ctx); err != nil {
				return nil, err
			}
		}
		if r.cursor.Scanned >= r.scan.Rows || r.cursor.Elapsed >= r.scan.Duration ||
			!r.yieldAt.IsZero() && (!time.Now().Before(r.yieldAt) || r.pace != nil && !r.pace.next.Before(r.yieldAt)) {
			if r.pace != nil && r.pace.whole && r.cursor.Confirmed > 0 {
				return nil, ErrBudget
			}
			if r.cursor.High != "" {
				if err := r.checkpoint(ctx, PrimaryEvent{Phase: PrimaryYield, Cursor: r.cursor, Batch: r.cursor.Number}); err != nil {
					return nil, err
				}
			}
			return nil, errPrimaryYield
		}
		if r.enforce {
			if err := r.precheck(ctx); err != nil {
				return nil, err
			}
			r.enforce = false
			if r.cursor.Complete {
				return nil, r.checkpoint(ctx, PrimaryEvent{Phase: PrimaryWrap, Cursor: r.cursor})
			}
			if r.pace != nil {
				r.scan.Rows -= r.pace.checked
				continue
			}
		}
		started := time.Now()
		event, page, err := r.readSegment(ctx, r.cursor, limit)
		if err != nil {
			return nil, err
		}
		if event.Lower == "" {
			event.Phase = PrimaryWrap
			event.Cursor.After = event.Cursor.High
			event.Cursor.Complete = true
			return nil, r.checkpoint(ctx, event)
		}
		if r.pace != nil {
			r.pace.charge(started, event.Cursor.Scanned-r.cursor.Scanned)
		}
		r.lastEmpty = len(page) == 0
		if len(page) > 0 {
			r.segment = event
			return page, nil
		}
		event.Phase = PrimaryAdvance
		event.Cursor.After = event.Upper
		event.Cursor.Complete = event.Upper == event.Cursor.High
		if err := r.checkpoint(ctx, event); err != nil {
			return nil, err
		}
	}
}

func (r *primaryRun) writePrimary(ctx context.Context, page []Cursor, b Batch, out *Result) error {
	event := r.segment
	// Preparing an admitted batch may wait on lag. Do not spend the soft
	// checkpoint reserve on another write after that wait. Charge the read,
	// but retain the previous After so no eligible key is skipped.
	if !r.yieldAt.IsZero() && !time.Now().Before(r.yieldAt) {
		if r.pace != nil && r.pace.whole && r.cursor.Confirmed > 0 {
			return ErrBudget
		}
		event.Phase, event.Batch = PrimaryYield, event.Cursor.Number
		if err := r.checkpoint(ctx, event); err != nil {
			return err
		}
		return errPrimaryYield
	}
	event.Phase, event.Cursor.Pending, event.Batch = PrimaryIntent, true, b.Number
	out.Phase = PrimaryIntent
	if err := r.checkpoint(ctx, event); err != nil {
		return err
	}
	r.segment = event
	if err := r.checkTime(ctx); err != nil {
		return r.releaseIntent(ctx, event, err)
	}
	err := r.writeChecked(context.WithValue(ctx, primaryEventKey{}, event), page, b, out, primaryInspect)
	if err != nil && out.Effect != Unknown && !errors.Is(err, ErrRollback) {
		if r.willSettleRegisteredLockWait(ctx, *out, err) {
			// Wait until ReleaseLockWait / ReleaseTerminalLockWait durably closes
			// the BeforeStatement intent before clearing PrimaryIntent Pending=true.
			r.afterLockRelease = func(releaseCtx context.Context) error {
				return r.releaseIntent(releaseCtx, event, nil)
			}
			return err
		}
		relErr := r.releaseIntent(ctx, event, err)
		if errors.Is(relErr, ErrPrimaryCheckpoint) {
			r.lastDirectErr = 0
		}
		return relErr
	}
	return err
}

// An unknown target outcome or a missing receipt intentionally leaves the
// durable intent pending. A failed registration also requires reconciliation
// in the controller before the scan may resume.
func (r *primaryRun) releaseIntent(ctx context.Context, event PrimaryEvent, cause error) error {
	event.Phase, event.Cursor.Pending = PrimaryRollback, false
	if err := r.checkpoint(context.WithoutCancel(ctx), event); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}
