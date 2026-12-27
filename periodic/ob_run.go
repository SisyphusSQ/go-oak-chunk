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
	mysql "github.com/go-sql-driver/mysql"
)

var _ OBAPI = OBEngine{}

type obExplainKey struct {
	part     string
	hasAfter bool
}

type obRun struct {
	grouping        bool
	burstGrouping   bool
	eventReception  bool
	pacing          bool
	pressure        bool
	adaptive        bool
	feedbackTarget  int64
	deleteBudget    bool
	queryLimit      time.Duration
	sqlLoad         obSQLLoad
	settlingDrain   bool // coordinator only, while joining and settling a drain
	shareCatalog    bool
	drainAt         time.Time
	guardOnly       bool
	writeDiagnostic OBWriteDiagnosticV1
	history         obWriteHistory
	diagnostic      OBPartitionDiagnosticV1
	diagnosticV2    OBPartitionDiagnosticV2
	lastCacheClear  string
	req             OBRequest
	conns           []*sql.Conn
	hooks           OBHooks
	// Shared local lifecycle only. OB never uses a MySQL advisory lock.
	control          mysqlRun
	now              func() time.Time
	catalogCheckedAt time.Time
	metaMu           sync.Mutex
	verifiedBackends map[uint64]time.Time
	explainCheckedAt map[obExplainKey]time.Time
	lockWait         obLockWaitBudget
	txLimit          time.Duration
	refreshedWave    bool
	recovery         *obRecovery
	coalesce         bool
	releaseBudget    func(context.Context, Batch, bool) error
}

func (r *obRun) currentTime() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

func (r *obRun) catalogCheckDue() bool {
	if r.req.CatalogRecheckInterval <= 0 || r.catalogCheckedAt.IsZero() {
		return true
	}
	return r.currentTime().Sub(r.catalogCheckedAt) >= r.req.CatalogRecheckInterval
}

func (r *obRun) backendSafetyFresh(backend uint64) bool {
	fresh, _, _ := r.backendSafetyStatus(backend)
	return fresh
}

func (r *obRun) backendSafetyStatus(backend uint64) (bool, string, string) {
	if r.req.CatalogRecheckInterval <= 0 || backend == 0 {
		return false, "disabled", "unknown"
	}
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	last, ok := r.verifiedBackends[backend]
	if !ok {
		return false, "miss", r.lastCacheClear
	}
	if r.currentTime().Sub(last) >= r.req.CatalogRecheckInterval {
		return false, "expired", r.lastCacheClear
	}
	return true, "hit", r.lastCacheClear
}

func (r *obRun) markBackendSafetyVerified(backend uint64) {
	if r.req.CatalogRecheckInterval <= 0 || backend == 0 {
		return
	}
	r.metaMu.Lock()
	if r.verifiedBackends == nil {
		r.verifiedBackends = make(map[uint64]time.Time)
	}
	r.verifiedBackends[backend] = r.currentTime()
	r.metaMu.Unlock()
}

func (r *obRun) explainDue(part string, hasAfter bool) bool {
	if r.req.CatalogRecheckInterval <= 0 {
		return true
	}
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	last, ok := r.explainCheckedAt[obExplainKey{part: part, hasAfter: hasAfter}]
	return !ok || r.currentTime().Sub(last) >= r.req.CatalogRecheckInterval
}

func (r *obRun) markExplainVerified(part string, hasAfter bool) {
	if r.req.CatalogRecheckInterval <= 0 {
		return
	}
	r.metaMu.Lock()
	if r.explainCheckedAt == nil {
		r.explainCheckedAt = make(map[obExplainKey]time.Time)
	}
	r.explainCheckedAt[obExplainKey{part: part, hasAfter: hasAfter}] = r.currentTime()
	r.metaMu.Unlock()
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
	if p.GlobalIndex && (p.Spec.Strategy != OBPartition || p.Spec.ForceIndex == "" || len(p.Partitions) != 1 || p.Partitions[0] != "" || p.Index != p.Spec.ForceIndex) {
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
		l.Rows != nil && (*l.Rows < 0 || *l.Rows > 1_000_000) || l.Duration != nil && (*l.Duration < 0 || *l.Duration > time.Hour) || req.CandidateTimeout < 0 || req.CandidateTimeout > time.Minute || req.CatalogRecheckInterval < 0 || req.CatalogRecheckInterval > time.Minute {
		return ErrBudget
	}
	if req.NextNumber < 1 || req.NextNumber == math.MaxInt || req.Confirmed < 0 {
		return ErrCursor
	}
	return nil
}

func obMatch(a, b OBPlan) bool {
	return matchesPlan(a.Plan, b.Plan) && a.IndexID == b.IndexID && a.Subpartitioned == b.Subpartitioned && a.GlobalIndex == b.GlobalIndex && maps.Equal(a.Tablets, b.Tablets) && slices.Equal(a.Partitions, b.Partitions)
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
	case req.IndependentPartitions && req.Plan.Spec.Strategy != OBPartition:
		return ErrPlan
	case req.IndependentPartitions && h.BeforeStatementWave == nil:
		return ErrBeforeStatement
	case req.IndependentPartitions && h.AfterCommitWave == nil:
		return ErrAfterCommit
	case h.BeforeBatch == nil:
		return ErrBeforeBatch
	case h.BeforeStatement == nil:
		return ErrBeforeStatement
	case h.AfterCommit == nil:
		return ErrAfterCommit
	case h.ReleaseAgedBatch != nil && (h.BeforeStatementWave == nil || h.AfterCommitWave == nil ||
		req.Plan.Spec.Strategy != OBPartition):
		return ErrBeforeStatement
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
	r := &obRun{
		req:              req,
		conns:            slices.Clone(conns),
		hooks:            h,
		now:              time.Now,
		verifiedBackends: make(map[uint64]time.Time),
		explainCheckedAt: make(map[obExplainKey]time.Time),
	}
	r.control.done = make(chan struct{})
	r.control.req.Window = req.Window
	return r, nil
}

type obJob struct {
	receiptOverlap, permitOverlap time.Duration // completed ledger I/O while queued after preparation

	tableLoad          string
	deleteLoad         string
	deleteActive       int
	deleteTable        string
	prepTiming         *obPrepareTiming
	trace              obWriteTrace
	previous, gate     *obDispatchGate
	remaining, reserve time.Duration
	bindingPoint       string
	proof              obBindingProof
	previousBackend    uint64
	budgetAt           time.Time
	waveIDs            map[uint64]bool
	tx                 *sql.Tx
	writeCtx           context.Context
	runCtx             context.Context
	beginRequested     time.Time
	txStarted          time.Time
	txLimit            time.Duration
	routeProbed        bool
	commitAttempted    bool
	routeElapsed       time.Duration
	commitElapsed      time.Duration
	deleteStarted      bool
	deleteDiag         OBDeleteDiagnostic
	commitDiag         OBCommitDiagnostic
	lockWait           bool
	isolation          sql.IsolationLevel
	txID               uint64
	guardEntered       bool
	permitRolledBack   bool
	peerStopped        bool
	structureStage     string
	part               string
	conn               *sql.Conn
	writer             Session
	limit              int
	page               []Cursor
	batch              Batch
	n                  int64
	effect             Effect
	phase              string
	err                error
}

func (r *obRun) readOBJob(ctx context.Context, j *obJob, after *Cursor) {
	defer func() {
		if recover() != nil {
			j.err = ErrCandidate
		}
	}()
	op, cancel := context.WithTimeout(ctx, r.req.CandidateTimeout)
	defer cancel()
	verifyExplain := r.explainDue(j.part, after != nil)
	j.page, j.err = obReadPageWithExplain(op, j.conn, r.req.Plan, j.part, after, j.limit, verifyExplain)
	if op.Err() != nil {
		j.err = op.Err()
	}
	if j.err == nil && verifyExplain {
		r.markExplainVerified(j.part, after != nil)
	}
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
		limit = r.lockWait.limit(queue[i], limit)
		credit -= int64(limit)
		j := &jobs[i]
		j.part, j.conn, j.writer, j.limit = queue[i], r.conns[i], r.req.Writers[i], limit
		var after *Cursor
		if c, ok := out.Cursors[j.part]; ok {
			after = &c
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.readOBJob(ctx, j, after)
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
	ctx, readCtx, cancel := runContexts(parent, req.Window, req.Remaining.Duration)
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
	if req.IndependentPartitions {
		err = r.runIndependent(ctx, readCtx, &out)
		return out, err
	}
	paceCtx, stopPace := r.pacingContext(readCtx)
	defer stopPace()
	queue := slices.Clone(req.Plan.Partitions)
	for len(queue) > 0 {
		if r.drainDue() {
			return out, r.finishDrain(ctx, readCtx, &out)
		}
		if err = r.control.checkTime(ctx); err != nil {
			return out, err
		}
		started := time.Now()
		base := out.CommittedRows
		out.Phase, out.Effect, out.Ack = "select", NoWrite, NotDue
		out.Last, out.LastReceipt = nil, nil
		jobs, readErr := r.obWave(readCtx, queue, &out)
		r.observePhase("candidate", time.Since(started))
		if readErr != nil {
			return out, readStopError(readErr, r.control.checkTime(ctx))
		}
		if len(jobs) == 0 {
			out.Reason = oak.ControlledBudgetReached
			return out, nil
		}
		queue = queue[len(jobs):]
		if err = r.control.checkTime(readCtx); err != nil {
			return out, readStopError(err, r.control.checkTime(ctx))
		}
		if r.drainDue() {
			return out, r.finishDrain(ctx, readCtx, &out)
		}
		if err = r.obDispatch(ctx, jobs, &out); err != nil {
			return out, err
		}
		if err = r.afterLockWait(ctx, jobs); err != nil {
			out.Phase, out.Last, out.LastReceipt = "select", nil, nil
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
			if err = pace(paceCtx, started, out.CommittedRows-base, req.Remaining.RowsPerSec); err != nil {
				if err == context.DeadlineExceeded && r.drainDue() {
					return out, r.finishDrain(ctx, readCtx, &out)
				}
				return out, readStopError(err, r.control.checkTime(ctx))
			}
		}
	}
	out.Reason = oak.ControlledExhausted
	return out, nil
}

// Callback calls are serialized; transactions on distinct sessions may run
// concurrently. Never let an error discard a peer's known commit or receipt.
func (r *obRun) obDispatch(ctx context.Context, jobs []obJob, out *OBResult) error {
	if r.hooks.BeforeStatementWave != nil {
		return r.obDispatchWave(ctx, jobs, out)
	}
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
	r.observeWrites(jobs)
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
	if r.catalogCheckDue() {
		if _, stage, recheckErr := obCatalogRecheck(catalogCtx, j.conn, &j.writer, r.req.Plan); recheckErr != nil {
			j.phase, j.structureStage = "structure", stage
			return nil, nil, recheckErr
		}
		if r.req.CatalogRecheckInterval > 0 {
			r.catalogCheckedAt = r.currentTime()
		}
	}
	if err = r.control.checkTime(catalogCtx); err != nil {
		return nil, nil, err
	}
	catalogCancel()
	op, j.writeCtx, cancel = statementContexts(parent, r.req.Remaining.Statement)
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
		j.isolation, err = j.idleIsolation(op)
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
	j.beginRequested = time.Now()
	txCtx, txCancel := transactionContext(op, r.req.Remaining.Statement)
	stopOp := cancel
	cancel = func() {
		txCancel()
		stopOp()
	}
	tx, err := j.conn.BeginTx(txCtx, opts)
	if err != nil {
		return op, cancel, sessionError(op, ErrWrite)
	}
	j.tx = tx
	j.txStarted = time.Now()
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
	if r.req.CatalogRecheckInterval > 0 && r.backendSafetyFresh(pinned) && opts != nil {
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
		case route.Backend != pinned:
			j.structureStage = "ob_backend_mismatch"
			return op, cancel, sessionError(op, ErrIdentity)
		}
		j.writer.ConnectionID, j.writer.OBRoute = route.Backend, route
	} else {
		got, err := obInspectSessionLimits(op, tx, r.req.Plan.Spec.Target, j.writer.Worker, &j.txLimit, r)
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
		r.rememberLimit(j.txLimit)
		r.markBackendSafetyVerified(route.Backend)
	}
	j.txLimit = r.transactionLimit()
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
	if err = r.control.checkTime(op); err != nil {
		return op, cancel, err
	}
	r.observePhase("prepare", time.Since(j.beginRequested))
	defer r.phaseTimer("permit")()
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

func (r *obRun) prepareCatalog(parent context.Context, j *obJob) error {
	j.prepTiming.enter(prepCatalog)
	ctx, cancel := context.WithTimeout(parent, r.req.Remaining.Statement)
	defer cancel()
	if err := r.control.checkTime(ctx); err != nil {
		return err
	}
	if _, stage, err := obCatalogRecheck(ctx, j.conn, &j.writer, r.req.Plan); err != nil {
		j.phase, j.structureStage = "structure", stage
		return err
	}
	return r.control.checkTime(ctx)
}

func (r *obRun) obPrepareTx(parent context.Context, j *obJob, runCatalog bool) (op context.Context, cancel context.CancelFunc, err error) {
	defer func() {
		if recover() != nil {
			err = j.panicFailure()
		}
	}()
	if runCatalog {
		if err = r.prepareCatalog(parent, j); err != nil {
			return nil, nil, err
		}
	}
	j.runCtx = parent
	op, j.writeCtx, cancel = statementContexts(parent, r.req.Remaining.Statement)
	if err = r.control.checkTime(op); err != nil {
		return op, cancel, err
	}
	var opts *sql.TxOptions
	if j.writer.OBRoute.Proxy != 0 {
		j.prepTiming.enter(prepIsolation)
		j.isolation, err = j.idleIsolation(op)
		if err != nil {
			j.phase, j.structureStage = "structure", "ob_tx_binding"
			return op, cancel, err
		}
		opts = &sql.TxOptions{Isolation: j.isolation}
		if err = r.control.checkTime(op); err != nil {
			return op, cancel, err
		}
	}
	j.prepTiming.enter(prepBegin)
	j.phase = "begin"
	j.beginRequested = time.Now()
	txCtx, txCancel := transactionContext(op, r.req.Remaining.Statement)
	stopOp := cancel
	cancel = func() {
		txCancel()
		stopOp()
	}
	tx, err := j.conn.BeginTx(txCtx, opts)
	if err != nil {
		return op, cancel, sessionError(op, ErrWrite)
	}
	j.tx = tx
	j.txStarted = time.Now()
	j.phase = "structure"
	j.prepTiming.enter(prepPin)
	if err = pinPage(op, tx, r.req.Plan.Plan); err != nil {
		j.structureStage = "ob_batch_pin"
		return op, cancel, err
	}
	j.prepTiming.enter(prepBinding)
	var pinned uint64
	if opts != nil {
		if pinned, err = j.checkTxBinding(op, 0, "ob_tx_binding"); err != nil {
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
	case opts != nil && route.Backend != pinned:
		j.structureStage = "ob_backend_mismatch"
		return op, cancel, sessionError(op, ErrIdentity)
	}
	fresh, cache, clearReason := r.backendSafetyStatus(route.Backend)
	j.proof.cache, j.proof.clear = cache, clearReason
	j.proof.previous = compareOB(j.previousBackend != 0, route.Backend == j.previousBackend)
	if !fresh {
		j.prepTiming.enter(prepSession)
		got, err := obInspectSessionLimits(op, tx, r.req.Plan.Spec.Target, j.writer.Worker, &j.txLimit, r)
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
		if got.ConnectionID != route.Backend {
			j.structureStage = "ob_backend_mismatch"
			return op, cancel, sessionError(op, ErrIdentity)
		}
		j.prepTiming.enter(prepTable)
		tableCtx := op
		if r.req.IndependentPartitions && r.req.OnPhaseTiming != nil {
			tableCtx = context.WithValue(op, obStatementKey{}, "table")
		}
		if err = func() error {
			if r.pacing && r.req.OnPhaseTiming != nil {
				defer r.sqlLoad.trackTable(j)()
			}
			_, checkErr := obCheckTableID(tableCtx, tx, r.req.Plan.Spec.Target)
			return checkErr
		}(); err != nil {
			var detail *obIdentityFailure
			if errors.As(err, &detail) && detail.stage != "" {
				j.structureStage = detail.stage
			} else {
				j.structureStage = "ob_table_read"
			}
			return op, cancel, err
		}
		j.prepTiming.enter(prepSafety)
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
			j.prepTiming.enter(prepRecheck)
			if _, err = j.checkTxBinding(op, pinned, "ob_tx_binding"); err != nil {
				j.structureStage = "ob_tx_binding"
				return op, cancel, err
			}
			afterRoute, afterErr := readOBTxRoute(op, tx, "ob_route_read")
			if afterErr != nil {
				j.structureStage = "ob_route_read"
				return op, cancel, afterErr
			}
			if afterRoute != route {
				j.structureStage = "ob_backend_changed"
				return op, cancel, sessionError(op, ErrIdentity)
			}
		}
		r.rememberLimit(j.txLimit)
		r.markBackendSafetyVerified(route.Backend)
	}
	j.txLimit = r.transactionLimit()
	j.writer.ConnectionID, j.writer.OBRoute = route.Backend, route
	j.batch.Writer = j.writer
	return op, cancel, r.control.checkTime(op)
}

func (r *obRun) issueOBJob(ctx context.Context, j *obJob, out *OBResult) (retErr error) {
	defer func() {
		if recover() != nil {
			retErr = ErrBeforeBatch
		}
	}()
	next := copyCursor(j.page[len(j.page)-1])
	next.Version, next.RunID, next.Digest = r.req.Plan.Version, r.req.Binding.RunID, r.req.Plan.Digest
	next.Number, next.Confirmed = out.NextNumber, out.CommittedRows
	b := oak.ControlledBatch{Number: out.NextNumber, Limit: len(j.page), CommittedRows: out.CommittedRows}
	digest, err := planHash(r.req.Binding, b, j.page)
	if err != nil {
		return err
	}
	j.batch = Batch{ControlledBatch: b, Binding: r.req.Binding, Writer: j.writer, CandidateDigest: digest, Next: next}
	out.NextNumber++
	if err = r.control.checkTime(ctx); err != nil {
		return err
	}
	if err = r.hooks.BeforeBatch(ctx, copyBatch(j.batch)); err != nil {
		return hookFailure{err}
	}
	return nil
}

func (r *obRun) obDispatchWave(ctx context.Context, jobs []obJob, out *OBResult) error {
	active := make([]*obJob, 0, len(jobs))
	for i := range jobs {
		if len(jobs[i].page) > 0 {
			active = append(active, &jobs[i])
		}
	}
	if len(active) == 0 {
		return nil
	}
	// Run full catalog recheck at most once per wave when CatalogRecheckInterval > 0.
	if r.req.CatalogRecheckInterval > 0 && r.catalogCheckDue() {
		catalogCtx, catalogCancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
		if err := r.control.checkTime(catalogCtx); err != nil {
			catalogCancel()
			j := active[0]
			j.effect, j.phase, j.err = NoWrite, "prepare", err
			j.batch = Batch{ControlledBatch: oak.ControlledBatch{Number: out.NextNumber, Limit: len(j.page), CommittedRows: out.CommittedRows}, Binding: r.req.Binding, Writer: j.writer}
			out.NextNumber++
			return r.obSettle(ctx, jobs, out)
		}
		if _, stage, recheckErr := obCatalogRecheck(catalogCtx, active[0].conn, &active[0].writer, r.req.Plan); recheckErr != nil {
			catalogCancel()
			j := active[0]
			j.effect, j.phase, j.structureStage, j.err = NoWrite, "structure", stage, recheckErr
			j.batch = Batch{ControlledBatch: oak.ControlledBatch{Number: out.NextNumber, Limit: len(j.page), CommittedRows: out.CommittedRows}, Binding: r.req.Binding, Writer: j.writer}
			out.NextNumber++
			return r.obSettle(ctx, jobs, out)
		}
		catalogCancel()
		r.catalogCheckedAt = r.currentTime()
	}

	// Step 1: Allocate deterministic batch numbers and run BeforeBatch serially in issue order.
	for idx, j := range active {
		j.effect, j.phase = NoWrite, "prepare"
		if err := r.issueOBJob(ctx, j, out); err != nil {
			j.err = err
			for _, prev := range active[:idx] {
				prev.peerStopped = true
				prev.err = ErrBeforeStatement
			}
			return r.obSettle(ctx, jobs, out)
		}
	}

	// Step 2: Open and pin OB transactions in parallel across all active writers.
	ops := make([]context.Context, len(active))
	cancels := make([]context.CancelFunc, len(active))
	runPerWriterCatalog := r.req.CatalogRecheckInterval <= 0
	prepareStarted := time.Now()
	var prepWG sync.WaitGroup
	for idx, j := range active {
		prepWG.Add(1)
		go func(i int, job *obJob) {
			defer prepWG.Done()
			ops[i], cancels[i], job.err = r.obPrepareTx(ctx, job, runPerWriterCatalog)
		}(idx, j)
	}
	prepWG.Wait()
	r.observePhase("prepare", time.Since(prepareStarted))

	// Step 3: Validate prepare outcomes and backend uniqueness serially before any registration.
	waveIDs := make(map[uint64]bool, len(active))
	prepFailed := false
	for _, j := range active {
		if j.err != nil {
			prepFailed = true
			continue
		}
		if waveIDs[j.writer.ConnectionID] {
			j.phase, j.structureStage, j.err = "structure", "ob_backend_duplicate", ErrIdentity
			prepFailed = true
			continue
		}
		waveIDs[j.writer.ConnectionID] = true
	}
	if !prepFailed {
		if timeErr := r.control.checkTime(ctx); timeErr != nil {
			active[0].err = timeErr
			prepFailed = true
		}
	}
	if prepFailed {
		for idx, j := range active {
			if j.err == nil {
				j.peerStopped = true
				j.structureStage = "ob_batch_peer_stop"
				j.err = ErrBeforeStatement
			}
			if j.tx != nil && j.effect == NoWrite {
				if rb := j.rollback(); rb != nil {
					j.err = errors.Join(j.err, rb)
				}
			}
			if cancels[idx] != nil {
				cancels[idx]()
			}
		}
		return r.obSettle(ctx, jobs, out)
	}

	earliestDeadline := obEarliestDeadline(ops)
	if waveGuardFailure := r.registerOBWave(ctx, active, earliestDeadline); waveGuardFailure != nil {
		active[0].err = waveGuardFailure
		for idx := 1; idx < len(active); idx++ {
			active[idx].peerStopped = true
			active[idx].err = ErrBeforeStatement
		}
		for idx, j := range active {
			if j.tx != nil && j.effect == NoWrite {
				if rb := j.rollback(); rb != nil {
					j.err = errors.Join(j.err, rb)
				}
			}
			if cancels[idx] != nil {
				cancels[idx]()
			}
		}
		return r.obSettle(ctx, jobs, out)
	}

	// Only a complete, authorized wave can release its own reservations.
	// This check runs after registration and before any writer is dispatched.
	if r.hooks.ReleaseAgedBatch != nil {
		if age, stale := r.agedWave(active, earliestDeadline); stale {
			return r.releaseAgedWave(ctx, jobs, active, cancels, age, out)
		}
	}

	// Step 5: Execute DELETE + OBProxy route guard + COMMIT in parallel across all active writers.
	var blocked atomic.Bool
	var writeWG sync.WaitGroup
	var prev *obDispatchGate
	for idx, j := range active {
		if r.hooks.ReleaseAgedBatch != nil {
			prev = j.sequence(prev)
		}
		writeWG.Add(1)
		go func(op context.Context, cancel context.CancelFunc, job *obJob) {
			defer writeWG.Done()
			defer cancel()
			defer func() {
				if recover() != nil {
					job.err = job.panicFailure()
				}
				if job.err != nil && job.err != ErrOBCommitBudget && job.err != errOBDispatchBudget {
					blocked.Store(true)
				}
			}()
			job.err = r.obWrite(op, job, &blocked)
			if job.effect == NoWrite {
				if rb := job.rollback(); rb != nil {
					job.err = errors.Join(job.err, rb)
				}
			}
		}(ops[idx], cancels[idx], j)
	}
	writeWG.Wait()
	r.observeWrites(jobs)
	if prefix, aged, age := splitOBDispatch(jobs); len(aged) > 0 {
		round := obBudgetRound{alreadyRefreshed: r.refreshedWave, forbidLockRetry: true}
		err := r.obSettleAfter(ctx, prefix, out, nil, &round)
		if out.Frozen || err != nil && out.Ack != Durable {
			out.freezeAged(aged)
			return errors.Join(err, ErrReceipt)
		}
		if err = r.ackAgedWave(ctx, aged, age, out, &round, err); err != nil {
			return err
		}
		return r.finishBudget(ctx, round)
	}
	return r.obSettle(ctx, jobs, out)
}

func obEarliestDeadline(ops []context.Context) time.Time {
	var earliest time.Time
	for _, op := range ops {
		if d, ok := op.Deadline(); ok && (earliest.IsZero() || d.Before(earliest)) {
			earliest = d
		}
	}
	return earliest
}

func (r *obRun) registerOBWave(ctx context.Context, active []*obJob, earliestDeadline time.Time) (retErr error) {
	defer func() {
		if recover() != nil {
			retErr = ErrBeforeStatement
		}
	}()
	if r.req.OnPhaseTiming != nil {
		defer r.phaseTimer("permit")()
	}
	waveBatches := make([]Batch, len(active))
	for idx, j := range active {
		waveBatches[idx] = copyBatch(j.batch)
	}
	guardCtx, guardCancel := context.WithTimeout(ctx, r.req.Remaining.Statement)
	defer guardCancel()
	if !earliestDeadline.IsZero() {
		var deadlineCancel context.CancelFunc
		guardCtx, deadlineCancel = context.WithDeadline(guardCtx, earliestDeadline)
		defer deadlineCancel()
	}
	if err := r.control.checkTime(guardCtx); err != nil {
		return err
	}
	// BeforeGuard is evidence of non-entry, never a guess about whether
	// a controller that returned an error persisted a reservation.
	for _, j := range active {
		j.guardEntered = true
		j.phase = "guard"
	}
	permits, guardErr := r.hooks.BeforeStatementWave(guardCtx, waveBatches)
	var waveGuardFailure error
	if guardErr != nil {
		waveGuardFailure = hookFailure{guardErr}
	} else if len(permits) != len(active) {
		waveGuardFailure = ErrBeforeStatement
	} else {
		for idx, j := range active {
			p := permits[idx]
			if p.Batch != j.batch.ControlledBatch || !p.Registered || !p.Authorized {
				waveGuardFailure = ErrBeforeStatement
				break
			}
		}
	}
	if waveGuardFailure == nil {
		waveGuardFailure = r.control.checkTime(ctx)
	}

	return waveGuardFailure
}

func (r *obRun) obWrite(ctx context.Context, j *obJob, blocked *atomic.Bool) (err error) {
	defer j.finishDecision()
	j.trace.point = "precheck"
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
		j.trace.reason = "route_changed"
		j.phase, j.structureStage = "structure", "ob_tx_route_changed"
		return ErrIdentity
	}
	j.trace.checked = time.Now()
	if err = r.dispatchBudget(ctx, j); err != nil {
		return err
	}
	if err = r.control.checkTime(ctx); err != nil {
		return err
	}
	if blocked.Load() {
		j.peerStopped = true
		return ErrBeforeStatement
	}
	deleteCtx := j.writeCtx
	if r.deleteBudget {
		var cancel context.CancelFunc
		body, deleteCtx, cancel = r.boundedDelete(j, body)
		if cancel == nil {
			return j.rejectDispatchBudget()
		}
		defer cancel()
	}
	if j.gate != nil {
		j.gate.allowed = true
		close(j.gate.done)
	}
	j.phase, j.effect = "execute", Unknown
	if r.req.IndependentPartitions && r.req.OnPhaseTiming != nil {
		deleteCtx = context.WithValue(deleteCtx, obStatementKey{}, "delete")
	}
	start := time.Now()
	res, err := func() (sql.Result, error) {
		if r.feedbackTarget > 0 || r.pacing && r.req.OnPhaseTiming != nil {
			defer r.sqlLoad.trackDelete(j)()
		}
		j.deleteStarted = true
		return tx.ExecContext(deleteCtx, body, args...)
	}()
	j.deleteDiag = OBDeleteDiagnostic{Before: start.Sub(j.txStarted), Elapsed: time.Since(start)}
	// Only our own expired child deadline can cause a budget rollback.
	// Never convert wrapped errors, cancellation or an early driver timeout.
	childEnd, bounded := deleteCtx.Deadline()
	overran := r.deleteBudget && bounded && !time.Now().Before(childEnd)
	childTimeout := overran && route.Proxy != 0 && err == context.DeadlineExceeded && deleteCtx.Err() == context.DeadlineExceeded
	if err != nil {
		var server *mysql.MySQLError
		// A wrapped or joined error can carry cancellation or another cause.
		// Only a direct server reply is actionable. Diagnostics are broader.
		direct, ok := err.(*mysql.MySQLError)
		j.lockWait = ok && direct != nil && r.recoverableDeleteNumber(direct.Number) && ctx.Err() == nil
		switch {
		case errors.As(err, &server) && server != nil && server.Number != 0:
			j.deleteDiag.Kind, j.deleteDiag.ErrorNumber = "server", server.Number
		case errors.Is(err, context.DeadlineExceeded), errors.Is(ctx.Err(), context.DeadlineExceeded):
			j.deleteDiag.Kind = "deadline"
		case errors.Is(err, context.Canceled), errors.Is(ctx.Err(), context.Canceled):
			j.deleteDiag.Kind = "canceled"
		default:
			j.deleteDiag.Kind = "execute"
		}
	} else {
		j.n, err = res.RowsAffected()
		if j.n < 0 || j.n > int64(len(j.page)) {
			err = ErrWrite
		}
		if err != nil {
			j.deleteDiag.Kind = "rows_affected"
		} else if r.req.Plan.Spec.RequireFullBatch && j.n != int64(len(j.page)) {
			j.deleteDiag.Kind = "partial_batch"
			err = ErrPartialBatch
		}
	}
	lostConnection := err != nil && obConnectionLost(err)
	if err != nil && err != ErrPartialBatch {
		err = sessionError(ctx, ErrWrite)
	}
	// Even a failed DELETE or RowsAffected call may have changed the
	// backend. A rollback acknowledgement is evidence only for the
	// registered transaction. Establish a single proof deadline before
	// issuing any probe. Only a verified rollback may use the extra time.
	proofCtx, stopProof := r.rollbackProofContext(j)
	if stopProof != nil {
		defer stopProof()
	}
	proofStart := time.Now()
	j.structureStage = "ob_tx_commit_route"
	j.routeProbed = true
	after, probeErr := observeOBTxRoute(proofCtx, tx, "ob_tx_commit_route", &j.trace)
	if probeErr == nil && after != route {
		j.trace.point = "route_compare"
		switch {
		case after.Backend != route.Backend && after.Proxy != route.Proxy:
			j.trace.reason = "route_changed"
		case after.Proxy != route.Proxy:
			j.trace.reason = "proxy_changed"
		default:
			j.trace.reason = "backend_changed"
		}
		probeErr = ErrIdentity
	}
	if probeErr == nil && route.Proxy != 0 {
		j.trace.point = "binding"
		bindingStart := time.Now()
		_, probeErr = j.checkTxBinding(proofCtx, route.Backend, "ob_tx_commit_route")
		j.trace.binding = time.Since(bindingStart)
	}
	// A driver may return valid-looking evidence after the last query's
	// deadline. A soft stop still permits timely proof of rollback,
	// including after a failed DELETE.
	if probeErr == nil {
		j.trace.point = "proof_fence"
		if cause := obProofContextErr(proofCtx); cause != nil {
			probeErr = obIdentityError(proofCtx, "ob_tx_commit_route", cause)
		}
	}
	proofEnd := time.Now()
	j.routeElapsed = proofEnd.Sub(proofStart)
	j.trace.afterProof = j.timeLeft(ctx, proofEnd, j.txLimit)
	if end, ok := j.writeCtx.Deadline(); ok {
		j.trace.hardLeft = end.Sub(proofEnd)
	}
	if probeErr != nil && j.trace.reason == "" {
		j.trace.failure(probeErr)
	}
	if probeErr == nil {
		j.trace.point = "before_commit"
	}
	if probeErr == nil {
		j.structureStage = ""
	}
	if lostConnection || probeErr != nil {
		// A rollback on an unverified connection cannot release a reservation.
		if lostConnection {
			err = errors.Join(err, sql.ErrConnDone)
		}
		return errors.Join(err, probeErr, ErrCommitUnknown, j.rollback())
	}

	// The original statement timer can expire during either the proof
	// or ROLLBACK itself. It must still prevent COMMIT. A run deadline,
	// window closure or cancellation must also prevent a restart.
	statementExpired := func() bool {
		return stopProof != nil && obProofContextErr(j.writeCtx) == context.DeadlineExceeded && r.control.checkTime(j.runCtx) == nil
	}
	if err == nil || childTimeout {
		now := time.Now()
		stop := r.control.checkTime(ctx)
		if stop != nil && !(stop == context.DeadlineExceeded && statementExpired()) {
			err = stop
		} else if stop != nil || overran || !j.canCommit(ctx, now) {
			j.budgetAt = now
			err = ErrOBCommitBudget
		}
	}
	if err != nil {
		if rb := j.rollback(); rb != nil {
			return errors.Join(err, ErrCommitUnknown, rb)
		}
		if stopProof != nil && !time.Now().Before(j.beginRequested.Add(obGuardedTransactionLimit)) {
			return errors.Join(err, ErrCommitUnknown, ErrRollback)
		}
		j.effect = RolledBack
		j.lockWait = j.lockWait && (ctx.Err() == nil || statementExpired())
		return err
	}
	j.phase = "commit"
	commitStart := time.Now()
	j.commitAttempted = true
	cause := tx.Commit()
	j.commitElapsed = time.Since(commitStart)
	if cause != nil {
		j.commitDiag = obCommitDiagnostic(cause, commitStart.Sub(j.txStarted), j.commitElapsed)
		return ErrCommitUnknown
	}
	j.effect = Committed
	return nil
}

func (r *obRun) obReceipt(ctx context.Context, receipt Receipt) (err error) {
	if r.req.OnPhaseTiming != nil {
		defer r.receiptTimer()()
	}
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

func (r *obRun) obReceiptWave(ctx context.Context, receipts []Receipt) (err error) {
	if r.req.OnPhaseTiming != nil {
		defer r.receiptTimer()()
	}
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.req.Remaining.Receipt)
	defer cancel()
	defer func() {
		if recover() != nil {
			err = ErrReceipt
		}
	}()
	cloned := make([]Receipt, len(receipts))
	for i := range receipts {
		cloned[i] = receipts[i]
		cloned[i].Batch = copyBatch(receipts[i].Batch)
	}
	if err = r.hooks.AfterCommitWave(op, cloned); err != nil {
		return errors.Join(ErrReceipt, hookFailure{err})
	}
	return nil
}

// Settle known outcomes in issue order. Even a successful later commit
// cannot make an earlier missing receipt disappear from a durable checkpoint.
func (r *obRun) obSettle(ctx context.Context, jobs []obJob, out *OBResult) error {
	round := obBudgetRound{alreadyRefreshed: r.refreshedWave}
	if err := r.obSettleAfter(ctx, jobs, out, nil, &round); err != nil {
		return err
	}
	return r.finishBudget(ctx, round)
}

// A previous receipt failure is a durable gap even if later in-flight
// transactions succeeded. Their callbacks may only record deferred evidence.
func (r *obRun) obSettleAfter(ctx context.Context, jobs []obJob, out *OBResult, failure error, round *obBudgetRound) error {
	if failure == nil && r.hooks.AfterCommitWave != nil {
		committed := make([]*obJob, 0, len(jobs))
		allClean := true
		for i := range jobs {
			j := &jobs[i]
			if j.effect == "" {
				continue
			}
			if j.effect != Committed || j.err != nil {
				allClean = false
				break
			}
			committed = append(committed, j)
		}
		if allClean && len(committed) > 0 {
			receipts := make([]Receipt, len(committed))
			for idx, j := range committed {
				out.Batches++
				out.CommittedRows += j.n
				j.batch.Next.Confirmed = out.CommittedRows
				j.phase = "receipt"
				receipts[idx] = Receipt{
					ControlledReceipt: oak.ControlledReceipt{Number: j.batch.Number, AffectedRows: j.n, CommittedRows: out.CommittedRows},
					Batch:             j.batch,
				}
			}
			if waveErr := r.obReceiptWave(ctx, receipts); waveErr != nil {
				if out.Dispositions == nil {
					out.Dispositions = make(map[int]OBDisposition, len(committed))
				}
				for _, j := range committed {
					out.Pending = append(out.Pending, copyBatch(j.batch))
					out.Dispositions[j.batch.Number] = OBDisposition{BeforeGuard: false, Effect: Committed, Ack: Unconfirmed, Phase: "receipt"}
				}
				out.Frozen = true
				out.Last, out.LastReceipt = &committed[0].batch, &receipts[0]
				out.Phase, out.Effect, out.Ack = "receipt", Committed, Unconfirmed
				return waveErr
			}
			for _, j := range committed {
				j.phase = ""
				out.Cursors[j.part] = copyCursor(j.batch.Next)
			}
			out.ConfirmedRows = out.CommittedRows
			out.Phase, out.Effect, out.Ack = "", Committed, Durable
			return nil
		}
	}
	peerStopped := false
	release, terminal := r.lockWaitCandidate(jobs, round.rollbackMixed)
	terminal = terminal || round.terminalMixed
	if round.forbidLockRetry {
		release, terminal = nil, false
	}
	// A classified recovery must settle the complete set in order even
	// if the caller stops during an acknowledgement. Cancellation gates
	// the restart, not the durable recording of confirmed rollbacks.
	settleWaits := release != nil && (terminal || r.pressure)
	budget := r.budgetCandidate(jobs)
	terminalBudgetStop := round.alreadyRefreshed && budget != nil
	// A known stop permits prefix settlement. An unverified route, lost
	// commit or failed rollback must fence the entire joined writer set.
	uncertainPeer := slices.ContainsFunc(jobs, func(j obJob) bool {
		return j.effect == Unknown || errors.Is(j.err, ErrRollback) || errors.Is(j.err, ErrCommitUnknown)
	})
	for i := range jobs {
		j := &jobs[i]
		if j.effect == "" {
			continue
		}
		ack := NotDue
		if failure == nil && !out.Frozen && !uncertainPeer && r.canReleaseBudgetJob(j) {
			if releaseErr := r.ackBudgetRollback(ctx, j, terminalBudgetStop); releaseErr != nil {
				j.err = errors.Join(j.err, releaseErr)
				ack = Unconfirmed
			} else {
				continue
			}
		} else if failure == nil && (settleWaits && j.effect == RolledBack || j == release && r.control.checkTime(ctx) == nil) {
			// Acknowledge in issue order. Later peers may only advance their
			// watermarks when all preceding receipts, including this one, exist.
			releaseErr := r.releaseLockWait(ctx, j, terminal)
			if releaseErr == nil {
				continue
			}
			j.err = errors.Join(j.err, releaseErr)
			ack = Unconfirmed
		}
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
				out.Dispositions[j.batch.Number] = OBDisposition{BeforeGuard: !j.guardEntered, Effect: j.effect, Ack: ack, Phase: j.phase, Delete: j.deleteDiag, Commit: j.commitDiag}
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
	if (budget != nil || round.rollbackMixed && !terminal) && failure == nil {
		out.Effect, out.Ack = RolledBack, Durable
		if terminalBudgetStop {
			out.Phase, out.Last, out.LastReceipt = "execute", &budget.batch, nil
			return ErrOBCommitBudget
		}
		// The first rollback is fully settled. A stop during acknowledgement
		// or before the next admission must not look like a failed DELETE.
		out.Phase, out.Last, out.LastReceipt = "", nil, nil
		round.refresh = true
		return nil
	}
	if terminal && failure == nil {
		// The known DELETE failure is not a receipt gap. Only report the
		// terminal acknowledgement after every sibling has settled in order.
		out.Last, out.LastReceipt = &release.batch, nil
		out.Phase, out.Effect, out.Ack = release.phase, RolledBack, Durable
		return ErrWrite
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
