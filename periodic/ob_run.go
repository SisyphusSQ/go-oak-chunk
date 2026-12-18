package periodic

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

var _ OBAPI = OBEngine{}

type obRun struct {
	req   OBRequest
	conns []*sql.Conn
	hooks OBHooks
	// Shared local lifecycle only. OB never uses a MySQL advisory lock.
	control mysqlRun
}

func (r *obRun) Stop()                          { r.control.Stop() }
func (r *obRun) Wait(ctx context.Context) error { return r.control.Wait(ctx) }

func obValidate(req OBRequest) error {
	p, b, l, w := req.Plan, req.Binding, req.Remaining, req.Window
	if obSpec(p.Spec) != nil || p.Version != string(p.Spec.Strategy) || p.Digest == "" || p.Digest != b.ApprovedDigest ||
		strings.TrimSpace(b.RunID) == "" || strings.TrimSpace(b.TaskID) == "" || strings.TrimSpace(b.UnitID) == "" || b.Epoch == 0 ||
		p.Spec.Target.TableID == "" || p.Spec.Target.AccountDigest == "" || p.Count.Rows < 0 || p.Count.At.IsZero() || (p.Count.State != "exact" && p.Count.State != "at_least") {
		return ErrPlan
	}
	if w.Unlimited {
		if !w.Start.IsZero() || !w.End.IsZero() {
			return ErrWindow
		}
	} else if !validBound(w.Start) || !validBound(w.End) || !w.Start.Before(w.End) {
		return ErrWindow
	}
	if l.BatchSize < 1 || l.BatchSize > 5000 || l.RowsPerSec < 1 || l.RowsPerSec > 10000 || l.Statement <= 0 || l.Statement > 5*time.Second || l.Receipt <= 0 ||
		l.Rows != nil && (*l.Rows < 0 || *l.Rows > 1_000_000) || l.Duration != nil && (*l.Duration < 0 || *l.Duration > time.Hour) || req.CandidateTimeout < 0 || req.CandidateTimeout > time.Minute {
		return ErrBudget
	}
	if req.NextNumber < 1 || req.NextNumber == math.MaxInt || req.Confirmed < 0 {
		return ErrCursor
	}
	return nil
}

func obMatch(a, b OBPlan) bool {
	return matchesPlan(a.Plan, b.Plan) && a.IndexID == b.IndexID && maps.Equal(a.Tablets, b.Tablets) && slices.Equal(a.Partitions, b.Partitions)
}

func obCatalogRecheck(ctx context.Context, q mysqlQuery, w *Session, p OBPlan) (OBPlan, string, error) {
	got, err := obInspect(ctx, q, w.Target, w.Worker)
	if err != nil {
		var detail *obIdentityFailure
		if errors.As(err, &detail) {
			return OBPlan{}, detail.stage, err
		}
		return OBPlan{}, "ob_batch_identity", err
	}
	if got.Target != w.Target || got.Worker != w.Worker {
		return OBPlan{}, "ob_writer_mismatch", sessionError(ctx, ErrIdentity)
	}
	fresh, err := obCatalog(ctx, q, p.Spec)
	if err != nil {
		var detail *obIdentityFailure
		if errors.As(err, &detail) && detail.stage != "" {
			return OBPlan{}, detail.stage, sessionError(ctx, err)
		}
		return OBPlan{}, "ob_batch_catalog", sessionError(ctx, err)
	}
	if !obMatch(fresh, p) {
		return OBPlan{}, "ob_batch_drift", ErrStructure
	}
	return fresh, "", nil
}

func obRecheck(ctx context.Context, q mysqlQuery, w *Session, p OBPlan) (OBPlan, string, error) {
	got, err := obInspect(ctx, q, w.Target, w.Worker)
	if err != nil {
		var detail *obIdentityFailure
		if errors.As(err, &detail) {
			return OBPlan{}, detail.stage, err
		}
		return OBPlan{}, "ob_batch_identity", err
	}
	route, routeErr := ReadOBRoute(ctx, q)
	if routeErr != nil {
		return OBPlan{}, "ob_route_read", routeErr
	}
	switch {
	case route.Backend != got.ConnectionID:
		return OBPlan{}, "ob_backend_mismatch", sessionError(ctx, ErrIdentity)
	case route.Proxy != w.OBRoute.Proxy:
		return OBPlan{}, "ob_proxy_changed", sessionError(ctx, ErrIdentity)
	case !w.OBRoute.Matches(route):
		return OBPlan{}, "ob_backend_changed", sessionError(ctx, ErrIdentity)
	case got.Target != w.Target || got.Worker != w.Worker:
		return OBPlan{}, "ob_writer_mismatch", sessionError(ctx, ErrIdentity)
	}
	w.ConnectionID, w.OBRoute = got.ConnectionID, route
	fresh, err := obCatalog(ctx, q, p.Spec)
	if err != nil {
		var detail *obIdentityFailure
		if errors.As(err, &detail) && detail.stage != "" {
			return OBPlan{}, detail.stage, sessionError(ctx, err)
		}
		return OBPlan{}, "ob_batch_catalog", sessionError(ctx, err)
	}
	if !obMatch(fresh, p) {
		return OBPlan{}, "ob_batch_drift", ErrStructure
	}
	return fresh, "", nil
}

func obResume(req OBRequest) (map[string]Cursor, error) {
	p := req.Plan
	result := map[string]Cursor{}
	numbers := map[int]bool{}
	var latest Cursor
	for part, c := range req.Resume {
		if c.Partition != part || !slices.Contains(p.Partitions, part) || c.Number <= 0 || numbers[c.Number] || c.Number >= req.NextNumber ||
			c.Version != p.Version || c.RunID != req.Binding.RunID || c.Digest != p.Digest || c.Confirmed < 0 || c.Confirmed > req.Confirmed {
			return nil, ErrCursor
		}
		if _, err := obKeys(p, c); err != nil {
			return nil, err
		}
		numbers[c.Number] = true
		result[part] = copyCursor(c)
		if c.Number > latest.Number {
			latest = c
		}
	}
	if latest.Number != req.NextNumber-1 || latest.Confirmed != req.Confirmed {
		return nil, ErrCursor
	}
	return result, nil
}

func validateOBStart(ctx context.Context, conns []*sql.Conn, req OBRequest, h OBHooks) error {
	if ctx == nil || len(conns) == 0 || len(conns) > 8 || len(conns) != len(req.Writers) || len(conns) > len(req.Plan.Partitions) {
		return ErrIdentity
	}
	switch {
	case h.BeforeBatch == nil:
		return ErrBeforeBatch
	case h.BeforeStatement == nil:
		return ErrBeforeStatement
	case h.AfterCommit == nil:
		return ErrAfterCommit
	}
	return obValidate(req)
}

func (OBEngine) NewRun(ctx context.Context, conns []*sql.Conn, req OBRequest, h OBHooks) (OBRunner, error) {
	if err := validateOBStart(ctx, conns, req, h); err != nil {
		return nil, err
	}
	ids := map[uint64]bool{}
	workers := map[string]bool{}
	proxies := map[uint64]bool{}
	seen := map[*sql.Conn]bool{}
	for i, c := range conns {
		w := req.Writers[i]
		if w.obConn != c || w.ConnectionID != w.OBRoute.Backend || (w.OBRoute.Proxy != 0 && proxies[w.OBRoute.Proxy]) {
			return nil, ErrIdentity
		}
		proxies[w.OBRoute.Proxy] = true
		if c == nil || seen[c] || w.Target != req.Plan.Spec.Target || w.LockName != "" || w.ConnectionID == 0 || ids[w.ConnectionID] || strings.TrimSpace(w.Worker) == "" || workers[w.Worker] {
			return nil, ErrIdentity
		}
		seen[c], ids[w.ConnectionID], workers[w.Worker] = true, true, true
		op, cancel := context.WithTimeout(ctx, req.Remaining.Statement)
		p, stage, err := obRecheck(op, c, &w, req.Plan)
		var detail *obIdentityFailure
		if stage != "" && errors.Is(err, ErrIdentity) && !errors.As(err, &detail) {
			err = &obIdentityFailure{stage: stage, cause: err}
		}
		if err == nil {
			err = op.Err()
		}
		cancel()
		if err != nil {
			return nil, err
		}
		p.Count = req.Plan.Count
		req.Plan = p
	}
	return buildOBRun(conns, req, h)
}

func buildOBRun(conns []*sql.Conn, req OBRequest, h OBHooks) (OBRunner, error) {
	cursors, err := obResume(req)
	if err != nil {
		return nil, err
	}
	req.Resume = cursors
	req.Writers = slices.Clone(req.Writers)
	if req.Remaining.Rows != nil {
		v := *req.Remaining.Rows
		req.Remaining.Rows = &v
	}
	if req.Remaining.Duration != nil {
		v := *req.Remaining.Duration
		req.Remaining.Duration = &v
	}
	if req.CandidateTimeout == 0 {
		req.CandidateTimeout = req.Remaining.Statement
		if req.Plan.Spec.Strategy == OBPartition {
			req.CandidateTimeout = time.Minute
		}
	}
	// Stay below the protocol parameter ceiling, including all filters and window bounds.
	_, args, _ := filterSQL(req.Plan.Spec.Filters, req.Plan.Time.Name)
	req.Remaining.BatchSize = min(1000, req.Remaining.BatchSize, (65535-len(args)-4)/len(req.Plan.PK))
	if req.Plan.Spec.Strategy == OBPrimary && req.Window.Unlimited {
		req.Remaining.BatchSize = min(100, req.Remaining.BatchSize)
	}
	r := &obRun{req: req, conns: slices.Clone(conns), hooks: h}
	r.control.done = make(chan struct{})
	r.control.req.Window = req.Window
	return r, nil
}

type obJob struct {
	waveIDs        map[uint64]bool
	tx             *sql.Tx
	isolation      sql.IsolationLevel
	txID           uint64
	guardEntered   bool
	peerStopped    bool
	structureStage string
	part           string
	conn           *sql.Conn
	writer         Session
	limit          int
	page           []Cursor
	batch          Batch
	n              int64
	effect         Effect
	phase          string
	err            error
}

// Reserve before starting a read. A partition occurs at most once in a wave.
// Unused reservations are released only when the wave has completely drained.
func (r *obRun) obWave(ctx context.Context, queue []string, out *OBResult) ([]obJob, error) {
	l := r.req.Remaining
	credit := int64(len(r.conns) * l.BatchSize)
	if l.Rows != nil {
		credit = min(credit, *l.Rows-(out.CommittedRows-r.req.Confirmed))
	}
	if credit == 0 {
		return nil, nil
	}
	n := min(len(queue), len(r.conns), int(credit))
	if n < 1 || out.NextNumber > math.MaxInt-n || out.CommittedRows > math.MaxInt64-credit {
		return nil, ErrBudget
	}
	jobs := make([]obJob, n)
	var wg sync.WaitGroup
	for i := range jobs {
		limit := min(l.BatchSize, int((credit+int64(n-i)-1)/int64(n-i)))
		credit -= int64(limit)
		j := &jobs[i]
		j.part, j.conn, j.writer, j.limit = queue[i], r.conns[i], r.req.Writers[i], limit
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if recover() != nil {
					j.err = ErrCandidate
				}
			}()
			var after *Cursor
			if c, ok := out.Cursors[j.part]; ok {
				after = &c
			}
			op, cancel := context.WithTimeout(ctx, r.req.CandidateTimeout)
			defer cancel()
			j.page, j.err = obReadPage(op, j.conn, r.req.Plan, j.part, after, j.limit)
			if op.Err() != nil {
				j.err = op.Err()
			}
		}()
	}
	wg.Wait()
	for i := range jobs {
		if jobs[i].err != nil {
			return nil, jobs[i].err
		}
	}
	return jobs, nil
}

func (r *obRun) Run(parent context.Context) (out OBResult, err error) {
	if parent == nil {
		return out, ErrPlan
	}
	if !r.control.started.CompareAndSwap(false, true) {
		return out, oak.ErrExecutorAlreadyRun
	}
	req := r.req
	out = OBResult{Result: Result{Effect: NoWrite, Ack: NotDue, CommittedRows: req.Confirmed, ConfirmedRows: req.Confirmed}, Cursors: req.Resume, NextNumber: req.NextNumber}
	var end time.Time
	if !req.Window.Unlimited {
		end = req.Window.End
	}
	if req.Remaining.Duration != nil {
		d := time.Now().Add(*req.Remaining.Duration)
		if end.IsZero() || d.Before(end) {
			end = d
		}
	}
	var ctx context.Context
	var cancel context.CancelFunc
	if end.IsZero() {
		ctx, cancel = context.WithCancel(parent)
	} else {
		ctx, cancel = context.WithDeadline(parent, end)
	}
	r.control.mu.Lock()
	r.control.cancel = cancel
	if r.control.stopped {
		cancel()
	}
	r.control.mu.Unlock()
	defer func() {
		cancel()
		r.control.mu.Lock()
		r.control.cancel = nil
		r.control.mu.Unlock()
		close(r.control.done)
		if err != nil {
			out.Result, err = failed(out.Result, err)
		}
	}()
	if req.Remaining.Duration != nil && *req.Remaining.Duration == 0 {
		out.Reason = oak.ControlledBudgetReached
		return out, nil
	}
	queue := slices.Clone(req.Plan.Partitions)
	for len(queue) > 0 {
		if err = r.control.checkTime(ctx); err != nil {
			return out, err
		}
		started := time.Now()
		base := out.CommittedRows
		out.Phase, out.Effect, out.Ack = "select", NoWrite, NotDue
		out.Last, out.LastReceipt = nil, nil
		jobs, readErr := r.obWave(ctx, queue, &out)
		if readErr != nil {
			return out, readErr
		}
		if len(jobs) == 0 {
			out.Reason = oak.ControlledBudgetReached
			return out, nil
		}
		queue = queue[len(jobs):]
		if err = r.control.checkTime(ctx); err != nil {
			return out, err
		}
		if err = r.obDispatch(ctx, jobs, &out); err != nil {
			return out, err
		}
		if maxRows := req.Remaining.Rows; maxRows != nil && out.CommittedRows-req.Confirmed >= *maxRows {
			out.Reason = oak.ControlledBudgetReached
			return out, nil
		}
		for i := range jobs {
			if len(jobs[i].page) > 0 {
				queue = append(queue, jobs[i].part)
			}
		}
		if len(queue) > 0 {
			if err = pace(ctx, started, out.CommittedRows-base, req.Remaining.RowsPerSec); err != nil {
				return out, err
			}
		}
	}
	out.Reason = oak.ControlledExhausted
	return out, nil
}

// Callback calls are serialized; transactions on distinct sessions may run
// concurrently. Never let an error discard a peer's known commit or receipt.
func (r *obRun) obDispatch(ctx context.Context, jobs []obJob, out *OBResult) error {
	var blocked atomic.Bool
	var wg sync.WaitGroup
	waveIDs := map[uint64]bool{}
	for i := range jobs {
		j := &jobs[i]
		j.waveIDs = waveIDs
		if blocked.Load() {
			break
		}
		if len(j.page) == 0 {
			continue
		}
		j.effect, j.phase = NoWrite, "prepare"
		next := copyCursor(j.page[len(j.page)-1])
		next.Version, next.RunID, next.Digest = r.req.Plan.Version, r.req.Binding.RunID, r.req.Plan.Digest
		next.Number, next.Confirmed = out.NextNumber, out.CommittedRows
		b := oak.ControlledBatch{Number: out.NextNumber, Limit: len(j.page), CommittedRows: out.CommittedRows}
		digest, err := planHash(r.req.Binding, b, j.page)
		if err != nil {
			j.err = err
			break
		}
		j.batch = Batch{ControlledBatch: b, Binding: r.req.Binding, Writer: j.writer, CandidateDigest: digest, Next: next}
		out.NextNumber++
		var op context.Context
		var cancel context.CancelFunc
		op, cancel, j.err = r.obAdmit(ctx, j, &blocked)
		if j.err != nil {
			if j.tx != nil && j.effect == NoWrite {
				if rb := j.rollback(); rb != nil {
					j.err = errors.Join(j.err, rb)
				}
			}
			if cancel != nil {
				cancel()
			}
			blocked.Store(true)
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer cancel()
			defer func() {
				if recover() != nil {
					j.err = j.panicFailure()
				}
				if j.err != nil {
					blocked.Store(true)
				}
			}()
			j.err = r.obWrite(op, j, &blocked)
			// Never roll back during panic unwinding. A driver can leave
			// database/sql holding the transaction read lock.
			if j.effect == NoWrite {
				if rb := j.rollback(); rb != nil {
					j.err = errors.Join(j.err, rb)
				}
			}
		}()
	}
	wg.Wait()
	return r.obSettle(ctx, jobs, out)
}

// The owner cancels BeginTx on all exits. A panic is not evidence of
// rollback, even when DELETE was never reached. Keep all reservations.
func (j *obJob) panicFailure() error {
	before := j.effect == NoWrite
	j.effect = Unknown
	if before {
		return errors.Join(ErrBeforeStatement, ErrRollback, ErrCommitUnknown)
	}
	return ErrCommitUnknown
}

// A broken driver can panic during an ordinary error's rollback too.
// Never expose the driver's panic value or retry the transaction.
func (j *obJob) rollback() (err error) {
	defer func() {
		if recover() != nil {
			j.effect = Unknown
			err = errors.Join(ErrRollback, ErrCommitUnknown)
		}
	}()
	if j.tx.Rollback() != nil {
		return ErrRollback
	}
	return nil
}

func (r *obRun) obAdmit(parent context.Context, j *obJob, blocked *atomic.Bool) (op context.Context, cancel context.CancelFunc, err error) {
	defer func() {
		if recover() != nil {
			err = j.panicFailure()
		}
	}()
	catalogCtx, catalogCancel := context.WithTimeout(parent, r.req.Remaining.Statement)
	defer catalogCancel()
	if err = r.control.checkTime(catalogCtx); err != nil {
		return nil, nil, err
	}
	if err = r.hooks.BeforeBatch(catalogCtx, copyBatch(j.batch)); err != nil {
		return nil, nil, hookFailure{err}
	}
	if err = r.control.checkTime(catalogCtx); err != nil {
		return nil, nil, err
	}
	if blocked.Load() {
		j.peerStopped = true
		return nil, nil, ErrBeforeStatement
	}
	// Run full catalog recheck before BeginTx so heavy system-view reads neither
	// consume the short write-transaction timeout nor trigger OB autonomous SQL
	// that resets ob_proxy_set_trx_executed mid-transaction.
	if _, stage, recheckErr := obCatalogRecheck(catalogCtx, j.conn, &j.writer, r.req.Plan); recheckErr != nil {
		j.phase, j.structureStage = "structure", stage
		return nil, nil, recheckErr
	}
	if err = r.control.checkTime(catalogCtx); err != nil {
		return nil, nil, err
	}
	catalogCancel()
	op, cancel = context.WithTimeout(parent, r.req.Remaining.Statement)
	if err = r.control.checkTime(op); err != nil {
		return op, cancel, err
	}
	if blocked.Load() {
		j.peerStopped = true
		return op, cancel, ErrBeforeStatement
	}
	var opts *sql.TxOptions
	if j.writer.OBRoute.Proxy != 0 {
		// Refuse an outstanding SET TRANSACTION instead of overwriting it.
		j.isolation, err = obIdleIsolation(op, j.conn)
		if err != nil {
			j.phase, j.structureStage = "structure", "ob_tx_binding"
			return op, cancel, err
		}
		opts = &sql.TxOptions{Isolation: j.isolation}
		if err = r.control.checkTime(op); err != nil {
			return op, cancel, err
		}
		if blocked.Load() {
			j.peerStopped = true
			return op, cancel, ErrBeforeStatement
		}
	}
	j.phase = "begin"
	tx, err := j.conn.BeginTx(op, opts)
	if err != nil {
		return op, cancel, sessionError(op, ErrWrite)
	}
	j.tx = tx
	j.phase = "structure"
	if err = pinPage(op, tx, r.req.Plan.Plan); err != nil {
		j.structureStage = "ob_batch_pin"
		return op, cancel, err
	}
	var pinned uint64
	if opts != nil {
		if pinned, err = j.checkTxBinding(op, 0, "ob_tx_binding"); err != nil {
			j.structureStage = "ob_tx_binding"
			return op, cancel, err
		}
	}
	got, err := obInspectSession(op, tx, r.req.Plan.Spec.Target, j.writer.Worker)
	if err != nil {
		var detail *obIdentityFailure
		if errors.As(err, &detail) && detail.stage != "" {
			j.structureStage = detail.stage
		} else {
			j.structureStage = "ob_batch_identity"
		}
		return op, cancel, err
	}
	if got.Target != j.writer.Target || got.Worker != j.writer.Worker {
		j.structureStage = "ob_writer_mismatch"
		return op, cancel, sessionError(op, ErrIdentity)
	}
	if opts != nil && got.ConnectionID != pinned {
		j.structureStage = "ob_backend_mismatch"
		return op, cancel, sessionError(op, ErrIdentity)
	}
	if _, err = obCheckTableID(op, tx, r.req.Plan.Spec.Target); err != nil {
		var detail *obIdentityFailure
		if errors.As(err, &detail) && detail.stage != "" {
			j.structureStage = detail.stage
		} else {
			j.structureStage = "ob_table_read"
		}
		return op, cancel, err
	}
	if err = obCheckSafety(op, tx, j.writer.Target); err != nil {
		var detail *obIdentityFailure
		if errors.As(err, &detail) && detail.stage != "" {
			j.structureStage = detail.stage
		} else if errors.Is(err, ErrIdentity) {
			j.structureStage = "ob_batch_identity"
		} else {
			j.structureStage = "ob_batch_catalog"
		}
		return op, cancel, sessionError(op, err)
	}
	if opts != nil {
		if _, err = j.checkTxBinding(op, pinned, "ob_tx_binding"); err != nil {
			j.structureStage = "ob_tx_binding"
			return op, cancel, err
		}
	}
	route, routeErr := readOBTxRoute(op, tx, "ob_route_read")
	if routeErr != nil {
		j.structureStage = "ob_route_read"
		return op, cancel, routeErr
	}
	switch {
	case route.Proxy != j.writer.OBRoute.Proxy:
		j.structureStage = "ob_proxy_changed"
		return op, cancel, sessionError(op, ErrIdentity)
	case !j.writer.OBRoute.Matches(route):
		j.structureStage = "ob_backend_changed"
		return op, cancel, sessionError(op, ErrIdentity)
	case route.Backend != got.ConnectionID:
		j.structureStage = "ob_backend_mismatch"
		return op, cancel, sessionError(op, ErrIdentity)
	case opts != nil && route.Backend != pinned:
		j.structureStage = "ob_backend_mismatch"
		return op, cancel, sessionError(op, ErrIdentity)
	}
	j.writer.ConnectionID, j.writer.OBRoute = route.Backend, route
	// Only the serial admission loop accesses waveIDs. Never authorize two
	// slots claiming the same pinned backend, even if their proxy IDs differ.
	if j.waveIDs != nil {
		if j.waveIDs[j.writer.ConnectionID] {
			j.structureStage = "ob_backend_duplicate"
			return op, cancel, ErrIdentity
		}
		j.waveIDs[j.writer.ConnectionID] = true
	}
	j.batch.Writer = j.writer
	if blocked.Load() {
		j.peerStopped = true
		j.structureStage = "ob_batch_peer_stop"
		return op, cancel, ErrBeforeStatement
	}
	j.guardEntered = true
	// Until callback entry there cannot be a reservation for this job.
	j.phase = "guard"
	permit, err := r.hooks.BeforeStatement(op, copyBatch(j.batch))
	if err != nil {
		return op, cancel, hookFailure{err}
	}
	if permit.Batch != j.batch.ControlledBatch || !permit.Registered || !permit.Authorized {
		return op, cancel, ErrBeforeStatement
	}
	return op, cancel, r.control.checkTime(op)
}

func (r *obRun) obWrite(ctx context.Context, j *obJob, blocked *atomic.Bool) (err error) {
	tx := j.tx
	j.phase = "structure"
	body, args, err := obDelete(r.req.Plan, j.part, j.page, r.req.Window)
	if err != nil {
		j.structureStage = "ob_batch_build"
		return err
	}
	if err = r.control.checkTime(ctx); err != nil {
		j.structureStage = "ob_batch_time"
		return err
	}
	if blocked.Load() {
		j.peerStopped = true
		j.structureStage = "ob_batch_peer_stop"
		return ErrBeforeStatement
	}
	// Revalidate after the potentially slow durable registration.
	if j.batch.Writer.OBRoute.Proxy != 0 {
		if _, err = j.checkTxBinding(ctx, j.batch.Writer.OBRoute.Backend, "ob_tx_binding"); err != nil {
			j.structureStage = "ob_tx_binding"
			return err
		}
	}
	route, routeErr := readOBTxRoute(ctx, tx, "ob_tx_route_read")
	if routeErr != nil {
		j.phase, j.structureStage = "structure", "ob_tx_route_read"
		return routeErr
	}
	if route != j.batch.Writer.OBRoute {
		j.phase, j.structureStage = "structure", "ob_tx_route_changed"
		return ErrIdentity
	}
	if err = r.control.checkTime(ctx); err != nil {
		return err
	}
	if blocked.Load() {
		j.peerStopped = true
		return ErrBeforeStatement
	}
	j.phase, j.effect = "execute", Unknown
	res, err := tx.ExecContext(ctx, body, args...)
	if err == nil {
		j.n, err = res.RowsAffected()
		if j.n < 0 || j.n > int64(len(j.page)) {
			err = ErrWrite
		}
		if err == nil && r.req.Plan.Spec.RequireFullBatch && j.n != int64(len(j.page)) {
			err = ErrPartialBatch
		}
	}
	if err != nil && !errors.Is(err, ErrPartialBatch) {
		err = sessionError(ctx, ErrWrite)
	}
	// Even a failed DELETE or RowsAffected call may have changed the
	// backend. A rollback acknowledgement is evidence only for the
	// registered transaction. Keep the original operation deadline.
	if route.Proxy != 0 {
		j.structureStage = "ob_tx_commit_route"
		after, probeErr := readOBTxRoute(ctx, tx, "ob_tx_commit_route")
		if probeErr == nil && after != route {
			probeErr = ErrIdentity
		}
		if probeErr == nil {
			_, probeErr = j.checkTxBinding(ctx, route.Backend, "ob_tx_commit_route")
		}
		if probeErr != nil {
			// Keep Unknown for obSettle, including when another partition
			// failed first. Never let a successful rollback of an unverified
			// transaction release this batch's reservation.
			err = errors.Join(err, probeErr, ErrCommitUnknown)
			if rb := j.rollback(); rb != nil {
				err = errors.Join(err, rb)
			}
			return err
		}
		j.structureStage = ""
	}
	if err == nil {
		err = r.control.checkTime(ctx)
	}
	if err != nil {
		if rb := j.rollback(); rb != nil {
			return errors.Join(err, ErrCommitUnknown, rb)
		}
		j.effect = RolledBack
		return err
	}
	j.phase = "commit"
	if tx.Commit() != nil {
		return ErrCommitUnknown
	}
	j.effect = Committed
	return nil
}

func (r *obRun) obReceipt(ctx context.Context, receipt Receipt) (err error) {
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	defer func() {
		if recover() != nil {
			err = ErrReceipt
		}
	}()
	receipt.Batch = copyBatch(receipt.Batch)
	if err = r.hooks.AfterCommit(op, receipt); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	return nil
}

// Settle known outcomes in issue order. Even a successful later commit
// cannot make an earlier missing receipt disappear from a durable checkpoint.
func (r *obRun) obSettle(ctx context.Context, jobs []obJob, out *OBResult) error {
	var failure error
	peerStopped := false
	for i := range jobs {
		j := &jobs[i]
		if j.effect == "" {
			continue
		}
		ack := NotDue
		var receipt *Receipt
		deferred := failure != nil && j.effect == Committed
		if j.effect == Committed {
			out.Batches++
			out.CommittedRows += j.n
			j.batch.Next.Confirmed = out.CommittedRows
			receipt = &Receipt{ControlledReceipt: oak.ControlledReceipt{Number: j.batch.Number, AffectedRows: j.n, CommittedRows: out.CommittedRows}, Batch: j.batch}
			j.phase, ack = "receipt", Unconfirmed
			if deferred {
				out.Deferred = append(out.Deferred, *receipt)
				audit := *receipt
				audit.Batch.Next = Cursor{Partition: j.part}
				audit.CommittedRows = out.ConfirmedRows
				j.phase = "receipt_deferred"
				j.err = r.obReceipt(context.WithValue(ctx, obDeferredKey{}, true), audit)
			} else {
				j.err = r.obReceipt(ctx, *receipt)
				if j.err == nil {
					j.phase, ack = "", Durable
					out.ConfirmedRows = out.CommittedRows
					out.Cursors[j.part] = copyCursor(j.batch.Next)
				}
			}
		}
		if j.err != nil || deferred {
			if j.batch.Number != 0 {
				out.Pending = append(out.Pending, copyBatch(j.batch))
				if out.Dispositions == nil {
					out.Dispositions = make(map[int]OBDisposition)
				}
				out.Dispositions[j.batch.Number] = OBDisposition{BeforeGuard: !j.guardEntered, Effect: j.effect, Ack: ack, Phase: j.phase}
			}
			if j.effect == Unknown || ack == Unconfirmed || errors.Is(j.err, ErrRollback) {
				out.Frozen = true
			}
		}
		if failure == nil || j.effect == Unknown && out.Effect != Unknown {
			out.Last, out.LastReceipt = &j.batch, receipt
			out.Phase, out.Effect, out.Ack = j.phase, j.effect, ack
			peerStopped = j.peerStopped || j.structureStage == "ob_batch_peer_stop"
			out.StructureStage = j.structureStage
			out.StructureErrorNumber = 0
			if j.structureStage != "" {
				out.StructureBatch = j.batch.Number
				out.StructureErrorNumber = j.identityNumber()
			} else {
				out.StructureBatch = 0
			}
			if failure != nil {
				failure = errors.Join(j.err, failure)
			} else {
				failure = j.err
			}
		} else if j.err != nil {
			failure = errors.Join(failure, j.err)
		}
	}
	// An earlier lost COMMIT or ROLLBACK is still the primary unknown.
	// Expose a later route failure without replacing its disposition.
	if out.Effect == Unknown && out.StructureStage != "ob_tx_commit_route" {
		for i := range jobs {
			j := &jobs[i]
			if j.effect == Unknown && j.structureStage == "ob_tx_commit_route" {
				out.PeerFailureBatch, out.PeerFailureStage = j.batch.Number, j.structureStage
				out.StructureBatch, out.StructureStage, out.StructureErrorNumber = j.batch.Number, j.structureStage, j.identityNumber()
				break
			}
		}
	}
	// Dispatch order need not be failure order. Never replace Last,
	// the joined error or dispositions just to improve diagnostics.
	if peerStopped && out.Effect != Unknown {
		for i := range jobs {
			j := &jobs[i]
			if j.err == nil || j.peerStopped || j.structureStage == "ob_batch_peer_stop" || j.phase == "receipt_deferred" {
				continue
			}
			stage := j.phase
			if j.structureStage != "" {
				stage = j.structureStage
				out.StructureBatch, out.StructureStage = j.batch.Number, stage
				out.StructureErrorNumber = j.identityNumber()
			}
			out.PeerFailureBatch, out.PeerFailureStage = j.batch.Number, stage
			break
		}
	}
	return failure
}

func (j *obJob) identityNumber() uint16 {
	var detail *obIdentityFailure
	if errors.As(j.err, &detail) && detail.number != 0 && (detail.stage == j.structureStage || j.structureStage == "ob_batch_catalog") {
		return detail.number
	}
	return 0
}
