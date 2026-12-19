package periodic

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

type mysqlPartitionRun struct {
	conn    *sql.Conn
	req     MySQLPartitionRequest
	hooks   MySQLHooks
	started atomic.Bool
	mu      sync.Mutex
	stopped bool
	cancel  context.CancelFunc
	done    chan struct{}
}

func validatePartitionRequest(req MySQLPartitionRequest) error {
	base := MySQLRequest{
		Lag:        req.Lag,
		Binding:    req.Binding,
		Plan:       req.Plan.Plan,
		Writer:     req.Writer,
		Window:     req.Window,
		Remaining:  req.Remaining,
		NextNumber: req.NextNumber,
		Confirmed:  req.Confirmed,
	}
	if err := validateBindings(base, MySQLPartition); err != nil {
		return err
	}
	if len(req.Plan.Partitions) == 0 || len(req.Plan.TableIDs) != len(req.Plan.Partitions) {
		return ErrPlan
	}
	if len(req.Resume) == 0 {
		if req.NextNumber != 1 || req.Confirmed != 0 {
			return ErrCursor
		}
		return nil
	}
	maxNumber := 0
	var maxConfirmed int64
	seenNum := map[int]bool{}
	for part, c := range req.Resume {
		if part == "" || c.Partition != part || req.Plan.TableIDs[part] <= 0 ||
			c.Version != req.Plan.Version || c.Digest != req.Plan.Digest || c.RunID != req.Binding.RunID ||
			c.Number < 1 || c.Confirmed < 0 || c.Confirmed > req.Confirmed || seenNum[c.Number] {
			return ErrCursor
		}
		seenNum[c.Number] = true
		if c.Number > maxNumber {
			maxNumber = c.Number
			maxConfirmed = c.Confirmed
		}
	}
	if maxNumber != req.NextNumber-1 || maxConfirmed != req.Confirmed {
		return ErrCursor
	}
	return nil
}

func (MySQLPartitionEngine) NewRun(ctx context.Context, conn *sql.Conn, req MySQLPartitionRequest, h MySQLHooks) (MySQLPartitionRunner, error) {
	if err := req.Lag.validate(h.LagGuard != nil, h.BeforeBatch != nil, h.BeforeStatement != nil, h.AfterCommit != nil); err != nil {
		return nil, err
	}
	if ctx == nil || conn == nil {
		return nil, ErrIdentity
	}
	if err := validatePartitionRequest(req); err != nil {
		return nil, err
	}
	op, cancel := context.WithTimeout(ctx, req.Remaining.Statement)
	defer cancel()
	if err := checkPartitionWriter(op, conn, req.Writer); err != nil {
		return nil, err
	}
	plan, err := inspectPartitionPlan(op, conn, req.Plan.Spec)
	if err != nil {
		return nil, err
	}
	if !matchesPartitionPlan(plan, req.Plan) {
		return nil, ErrPlan
	}
	req.Plan = plan
	if len(req.Resume) > 0 {
		cloned := make(map[string]Cursor, len(req.Resume))
		for part, c := range req.Resume {
			if err := validatePartitionCursor(plan, c); err != nil {
				return nil, err
			}
			cloned[part] = copyCursor(c)
		}
		req.Resume = cloned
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
	return &mysqlPartitionRun{conn: conn, req: req, hooks: h, done: make(chan struct{})}, nil
}

func (r *mysqlPartitionRun) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = true
	if r.cancel != nil {
		r.cancel()
	}
}

func (r *mysqlPartitionRun) Wait(ctx context.Context) error {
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

func (r *mysqlPartitionRun) checkTime(ctx context.Context) error {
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

func (r *mysqlPartitionRun) Run(parent context.Context) (out MySQLPartitionResult, err error) {
	if parent == nil {
		return out, ErrPlan
	}
	if !r.started.CompareAndSwap(false, true) {
		return out, oak.ErrExecutorAlreadyRun
	}
	req := r.req
	cursors := make(map[string]Cursor, len(req.Resume))
	var latest *Cursor
	for part, c := range req.Resume {
		cp := copyCursor(c)
		cursors[part] = cp
		if latest == nil || cp.Number > latest.Number {
			c2 := copyCursor(cp)
			latest = &c2
		}
	}
	out = MySQLPartitionResult{
		Result: Result{
			Effect:        NoWrite,
			Ack:           NotDue,
			CommittedRows: req.Confirmed,
			ConfirmedRows: req.Confirmed,
			DurableCursor: latest,
		},
		Cursors: cursors,
	}
	var deadline time.Time
	if !req.Window.Unlimited {
		deadline = req.Window.End
	}
	if d := req.Remaining.Duration; d != nil {
		end := time.Now().Add(*d)
		if deadline.IsZero() || end.Before(deadline) {
			deadline = end
		}
	}
	var ctx context.Context
	var cancel context.CancelFunc
	if deadline.IsZero() {
		ctx, cancel = context.WithCancel(parent)
	} else {
		ctx, cancel = context.WithDeadline(parent, deadline)
	}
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
		close(r.done)
	}()
	if parent.Err() != nil {
		out.Result, err = failed(out.Result, parent.Err())
		return out, err
	}
	if d := req.Remaining.Duration; d != nil && *d == 0 {
		out.Reason = oak.ControlledBudgetReached
		return out, nil
	}

	for _, part := range req.Plan.Partitions {
		for {
			limit := req.Remaining.BatchSize
			if rows := req.Remaining.Rows; rows != nil {
				left := *rows - (out.CommittedRows - req.Confirmed)
				if left == 0 {
					out.Reason = oak.ControlledBudgetReached
					return out, nil
				}
				limit = min(limit, int(left))
			}
			if err = r.checkTime(ctx); err != nil {
				out.Result, err = failed(out.Result, err)
				return out, err
			}
			started := time.Now()
			out.Last, out.LastReceipt = nil, nil
			out.Effect, out.Ack, out.Phase = NoWrite, NotDue, "select"
			if out.CommittedRows > math.MaxInt64-int64(limit) || out.Batches >= math.MaxInt-req.NextNumber {
				out.Result, err = failed(out.Result, ErrBudget)
				return out, err
			}
			var after *Cursor
			if prev, ok := out.Cursors[part]; ok {
				cp := copyCursor(prev)
				after = &cp
			}
			page, readErr := r.read(ctx, part, after, limit)
			if readErr != nil {
				out.Result, err = failed(out.Result, readErr)
				return out, err
			}
			if err = r.checkTime(ctx); err != nil {
				out.Result, err = failed(out.Result, err)
				return out, err
			}
			if len(page) == 0 {
				break
			}
			if len(page) > limit {
				out.Result, err = failed(out.Result, ErrCandidate)
				return out, err
			}
			batch, batchErr := r.batch(part, page, limit, out.Result)
			if batchErr != nil {
				out.Result, err = failed(out.Result, batchErr)
				return out, err
			}
			out.Last = &batch
			if err = r.prepare(ctx, batch, &out.Result); err != nil {
				out.Result, err = failed(out.Result, err)
				return out, err
			}
			if err = r.write(ctx, part, page, batch, &out.Result); err != nil {
				out.Result, err = failed(out.Result, err)
				return out, err
			}
			if err = r.receipt(ctx, part, &out); err != nil {
				out.Result, err = failed(out.Result, err)
				return out, err
			}
			if rows := req.Remaining.Rows; rows != nil && out.CommittedRows-req.Confirmed == *rows {
				out.Reason = oak.ControlledBudgetReached
				return out, nil
			}
			if err = pace(ctx, started, out.LastReceipt.AffectedRows, req.Remaining.RowsPerSec); err != nil {
				out.Result, err = failed(out.Result, err)
				return out, err
			}
		}
	}
	out.Reason = oak.ControlledExhausted
	return out, nil
}

func (r *mysqlPartitionRun) read(ctx context.Context, part string, after *Cursor, limit int) ([]Cursor, error) {
	op, cancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
	defer cancel()
	page, err := readPartitionPage(op, r.conn, r.req.Plan, part, after, limit)
	if op.Err() != nil {
		return nil, op.Err()
	}
	return page, err
}

func (r *mysqlPartitionRun) batch(part string, page []Cursor, limit int, out Result) (Batch, error) {
	req := r.req
	b := oak.ControlledBatch{Number: req.NextNumber + out.Batches, Limit: limit, CommittedRows: out.CommittedRows}
	next := copyCursor(page[len(page)-1])
	next.Partition = part
	next.Version, next.RunID, next.Digest = req.Plan.Version, req.Binding.RunID, req.Plan.Digest
	next.Number, next.Confirmed = b.Number, b.CommittedRows
	digest, err := planHash(req.Binding, b, page)
	if err != nil {
		return Batch{}, err
	}
	return Batch{ControlledBatch: b, Binding: req.Binding, Writer: req.Writer, CandidateDigest: digest, Next: next}, nil
}

func (r *mysqlPartitionRun) prepare(ctx context.Context, b Batch, out *Result) error {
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

func (r *mysqlPartitionRun) write(ctx context.Context, part string, page []Cursor, b Batch, out *Result) (failure error) {
	op, cancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
	defer cancel()
	out.Phase = "begin"
	tx, err := r.conn.BeginTx(op, nil)
	if err != nil {
		return sessionError(op, ErrWrite)
	}
	defer func() {
		if out.Effect == NoWrite {
			if rb := tx.Rollback(); rb != nil {
				failure = errors.Join(failure, ErrRollback)
			}
		} else if out.Effect == Unknown && failure == nil {
			_ = tx.Rollback()
		}
	}()
	out.Phase = "structure"
	if err = pinPartitionPage(op, tx, r.req.Plan, part); err != nil {
		return err
	}
	out.Phase = "identity"
	if err = checkPartitionWriter(op, tx, r.req.Writer); err != nil {
		return err
	}
	out.Phase = "structure"
	fresh, err := inspectPartitionPlan(op, tx, r.req.Plan.Spec)
	if err != nil {
		return err
	}
	if !matchesPartitionPlan(fresh, r.req.Plan) {
		return ErrStructure
	}
	out.Phase = "lock"
	if err = lockPartitionPage(op, tx, fresh, part, page); err != nil {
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
	n, err := deletePartitionPage(op, tx, fresh, part, page, r.req.Window)
	if err == nil && fresh.Spec.RequireFullBatch && n != int64(len(page)) {
		out.Phase = "rows_affected"
		err = ErrPartialBatch
	}
	if err == nil {
		err = r.checkTime(op)
	}
	if err != nil {
		if tx.Rollback() != nil {
			return errors.Join(ErrCommitUnknown, ErrRollback)
		}
		out.Effect = RolledBack
		return err
	}
	out.Phase = "commit"
	if err = tx.Commit(); err != nil {
		return ErrCommitUnknown
	}
	out.CommittedRows += n
	out.Batches++
	out.Effect, out.Ack = Committed, Unconfirmed
	b.Next.Confirmed = out.CommittedRows
	out.LastReceipt = &Receipt{ControlledReceipt: oak.ControlledReceipt{Number: b.Number, AffectedRows: n, CommittedRows: out.CommittedRows}, Batch: b}
	return nil
}

func (r *mysqlPartitionRun) receipt(ctx context.Context, part string, out *MySQLPartitionResult) error {
	out.Phase = "receipt"
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	receipt := *out.LastReceipt
	receipt.Batch = copyBatch(receipt.Batch)
	if err := r.hooks.AfterCommit(op, receipt); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	c := copyCursor(out.LastReceipt.Batch.Next)
	out.Cursors[part] = copyCursor(c)
	out.DurableCursor = &c
	out.ConfirmedRows = out.CommittedRows
	out.Ack = Durable
	out.Phase = ""
	return nil
}
