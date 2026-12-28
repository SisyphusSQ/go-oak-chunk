package periodic

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync/atomic"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

// obPipeline has one coordinator. Only it issues numbers, invokes hooks,
// changes the budget and promotes durable cursors. A slot owns its partition
// and connection from selection through acknowledgement. The channel transfers
// exclusive access to the job, including the pinned transaction.
type obPipeline struct {
	startup        bool
	lastGate       *obDispatchGate
	width          int
	clean          int
	feedback       obFeedback
	logSequence    uint64
	feedbackLogger *obFeedbackLogger
	groupRecovery  bool
	*obRun
	out                 *OBResult
	parts               []string
	free                []int
	lastPreparedBackend []uint64
	ready, issued       []*obTurn
	beforeBegin         []*obTurn
	refreshing          *obCatalogRefresh // guarded by metaMu
	receiptThrough      time.Time
	reducedThrough      time.Time
	lastPermit          obIOInterval
	join                obIOInterval
	lastReceipts        [2]obIOInterval
	tentative           []*obTurn
	aged                []*obJob
	agedByBudget        bool
	age                 time.Duration
	events              chan *obTurn
	running, preparing  int
	cold                int
	reserved            int64
	rate                obRate
	halt, blocked       atomic.Bool
	readCtx             context.Context
	stopReads           context.CancelFunc
	rateCtx             context.Context
	stopRate            context.CancelFunc
}

type obTurn struct {
	receiptOrder, receiptCoordinator, settlement time.Duration
	firstPage                                    bool
	gapReadIssued                                bool // coordinator only, one speculative page per blocking head
	gapRead                                      bool
	sample                                       *obFeedbackWindow
	permitFirst                                  int
	obJob
	slot                                         int
	cold, readObserved, preparedOK               bool
	preparedAt, receivedAt, beginReady           time.Time
	beginWait, receiveWait, readyWait, issueWait time.Duration
	queued, permit                               time.Duration
	op                                           context.Context
	cancel                                       context.CancelFunc
	writing                                      bool
	finished, wroteAt, arrivedAt                 time.Time
	candidate, throttle, prepare                 time.Duration
	catalog                                      time.Time
	refresh                                      *obCatalogRefresh
	catalogWait                                  time.Duration
}

func (r *obRun) runIndependent(ctx, readCtx context.Context, out *OBResult) error {
	n := len(r.conns)
	p := &obPipeline{obRun: r, out: out, parts: slices.Clone(r.req.Plan.Partitions),
		events: make(chan *obTurn, n), free: make([]int, n), lastPreparedBackend: make([]uint64, n)}
	p.readCtx, p.stopReads = context.WithCancel(readCtx)
	defer p.stopReads()
	for i := range p.free {
		p.free[i] = i
	}
	p.width = p.initialWidth()
	p.startup = r.feedbackTarget > 0 && r.req.NextNumber == 1 && r.req.Confirmed == 0 && len(out.Cursors) == 0
	if r.feedbackTarget > 0 {
		defer func() {
			p.reportFeedback(p.feedback.window, time.Now(), obFeedbackEvent{next: p.width, reason: "run_end"})
		}()
	}
	p.rate.init(n*r.req.Remaining.BatchSize, r.req.Remaining.RowsPerSec)
	p.rateCtx, p.stopRate = r.pacingContext(readCtx)
	defer func() { p.stopRate() }()
	for {
		if err := r.control.checkTime(ctx); err != nil {
			return p.drain(ctx, err)
		}
		// A controller read drain closes admission but lets issued writers finish.
		if readCtx.Err() != nil {
			if err := p.drain(ctx, nil); err != nil {
				return err
			}
			if err := r.control.checkTime(ctx); err != nil {
				return err
			}
			return readCtx.Err()
		}
		if r.drainDue() {
			if err := p.drain(ctx, nil); err != nil {
				return err
			}
			return r.finishDrain(ctx, readCtx, out)
		}
		if err := p.fill(ctx); err != nil {
			return p.drain(ctx, err)
		}
		if p.running == 0 && len(p.issued) == 0 && len(p.ready) == 0 && len(p.beforeBegin) == 0 {
			if r.req.Remaining.Rows != nil && out.CommittedRows-r.req.Confirmed >= *r.req.Remaining.Rows {
				out.Reason = oak.ControlledBudgetReached
			} else {
				out.Reason = oak.ControlledExhausted
			}
			return nil
		}
		// Take the ready events before bounded grouping. Never wait for all readers,
		// pinned transactions or an unrelated later receipt to line up.
		if !p.flushable() && len(p.ready) == 0 && !p.canPrepare() && !p.halt.Load() {
			if p.running == 0 {
				p.out.Frozen = true
				return p.drain(ctx, ErrReceipt)
			}
			p.receive()
		}
		p.receiveReady()
		p.groupPeers(ctx, true)
		didFlush := p.flushable()
		if !p.halt.Load() {
			if err := p.flush(ctx); err != nil {
				return p.drain(ctx, err)
			}
		}
		if p.coalesce && didFlush {
			p.receiveReady()
			// Reuse free slots only after settling the prefix. Overlap the
			// next speculative read with registration, never BEGIN or a
			// provisional hold. fill still charges the full row/rate budget.
			align := len(p.beforeBegin) > 0 && len(p.beforeBegin) <= 2 && p.preparing == 0 &&
				!p.flushable() && !p.receiptGap() && p.alignBeforeBegin()
			if p.eventReception && (p.overlapPermitRead() || align) && !p.preparationStopped(ctx) {
				if err := p.fill(ctx); err != nil {
					return p.drain(ctx, err)
				}
			}
		}
		p.groupPeers(ctx, false)
		if !p.halt.Load() && ctx.Err() == nil && readCtx.Err() == nil && !r.drainDue() {
			p.admit(ctx)
		}
		// A peer can finish preparing during registration, or a receipt may
		// already have been collected after the last flush. Process both
		// before opening more transactions. Never wait for a busy writer
		// or for a gap in the receipt prefix to close.
		if p.feedbackTarget > 0 {
			p.groupBeforeBegin(ctx)
		}
		if len(p.beforeBegin) > 0 && !p.halt.Load() && ctx.Err() == nil && readCtx.Err() == nil &&
			!r.drainDue() && len(p.events) == 0 && len(p.ready) == 0 && !p.flushable() {
			p.startPreparations(ctx)
		}
		if p.halt.Load() {
			if err := p.drain(ctx, nil); err != nil {
				return err
			}
			// Only acknowledged lock waits or expired permits may restart.
			p.rateCtx, p.stopRate = r.pacingContext(readCtx)
			p.halt.Store(false)
			p.blocked.Store(false)
		}
	}
}

func (p *obPipeline) flushable() bool {
	return len(p.issued) > 0 && !p.issued[0].finished.IsZero() && p.issued[0].err == nil
}
func (p *obPipeline) receiveReady() {
	for n := len(p.events); n > 0; n-- {
		p.receive()
	}
}
func (p *obPipeline) fill(ctx context.Context) error {
	l := p.req.Remaining
	n := min(len(p.parts), len(p.free), p.width-(len(p.conns)-len(p.free)))
	// Outstanding turns can exceed a newly reduced limit. Keep the row
	// reservation invariant checked even when no new reader can start.
	n = max(0, n)
	gap := p.receiptGap()
	if gap {
		n = min(n, 1)
		if !p.allowGapRead(ctx) {
			n = 0
		}
	}
	credit := int64(n * l.BatchSize)
	if l.Rows != nil {
		credit = min(credit, *l.Rows-(p.out.CommittedRows-p.req.Confirmed)-p.reserved)
	}
	if credit < 0 || credit > math.MaxInt64-p.reserved-p.out.CommittedRows {
		return ErrBudget
	}
	if p.deferRefill() {
		return nil
	}
	n = min(n, int(credit))
	for ; n > 0 && !p.halt.Load(); n-- {
		part, slot := p.parts[0], p.free[0]
		p.parts, p.free = p.parts[1:], p.free[1:]
		limit := p.lockWait.limit(part, min(l.BatchSize, int((credit+int64(n)-1)/int64(n))))
		p.reserved += int64(limit)
		credit -= int64(limit)
		if p.feedbackTarget > 0 && p.feedback.window == nil {
			p.feedback.window = &obFeedbackWindow{}
		}
		if gap {
			p.issued[0].gapReadIssued = true
		}
		t := &obTurn{slot: slot, gapRead: gap, sample: p.feedback.window, obJob: obJob{
			part: part, conn: p.conns[slot], writer: p.req.Writers[slot], previousBackend: p.lastPreparedBackend[slot],
			limit: limit, phase: "select", effect: NoWrite,
		}}
		var after *Cursor
		if c, ok := p.out.Cursors[part]; ok {
			after = &c
		} else {
			t.firstPage = true
		}
		p.running++
		go p.start(ctx, t, after)
	}
	return nil
}

func (p *obPipeline) start(ctx context.Context, t *obTurn, after *Cursor) {
	defer p.publish(t)
	started := time.Now()
	p.readOBJob(p.readCtx, &t.obJob, after)
	t.candidate = time.Since(started)
	// A purely local cancellation of a speculative read is not a second
	// transaction failure. Preserve caller cancellation and real read errors.
	if t.err == context.Canceled && p.readCtx.Err() == context.Canceled && ctx.Err() == nil {
		t.page = nil
		t.err = nil
	}
	if t.err != nil {
		t.err = readStopError(t.err, p.control.checkTime(ctx))
		return
	}
	if len(t.page) == 0 || p.halt.Load() {
		return
	}
	// Reserve rate before opening a target transaction. A slow reader
	// must not hold a permit or an idle transaction on another connection.
	t.throttle, t.err = p.rate.reserve(p.rateCtx, len(t.page))
	if t.err != nil {
		if p.rateCtx.Err() != nil && ctx.Err() == nil {
			// A drain can restart after a verified lock wait or an expired
			// permit. Keep the nonempty page so receive doesn't retire this
			// partition as exhausted. Drain requeues it for a fresh read
			// from the last acknowledged cursor.
			t.err = nil
		} else {
			t.err = readStopError(t.err, p.control.checkTime(ctx))
		}
		return
	}
	if p.halt.Load() || p.readCtx.Err() != nil || p.drainDue() {
		return
	}
	if p.recovery != nil {
		// Keep the original row and rate reservations, but no transaction,
		// batch number or permit while the coordinator is occupied.
		t.beginReady = time.Now()
		t.phase = "await_begin"
		return
	}
	p.prepare(ctx, t)
}

func (p *obPipeline) preparationStopped(ctx context.Context) bool {
	return p.halt.Load() || ctx.Err() != nil || p.readCtx.Err() != nil || p.drainDue()
}

func (p *obPipeline) startPreparations(ctx context.Context) {
	parked := p.beforeBegin[:0]
	for _, t := range p.beforeBegin {
		if p.prepareFull() || p.parkGapRead(t) {
			parked = append(parked, t)
			continue
		}
		if p.predictCold(t) {
			if p.cold >= obColdWidth {
				parked = append(parked, t)
				continue
			}
			p.cold++
			t.cold = true
		}
		p.preparing++
		p.running++
		go func(t *obTurn) {
			defer p.publish(t)
			if p.preparationStopped(ctx) {
				return
			}
			t.beginWait += time.Since(t.beginReady)
			p.prepare(ctx, t)
		}(t)
	}
	clear(p.beforeBegin[len(parked):])
	p.beforeBegin = parked
}

func (p *obPipeline) prepare(ctx context.Context, t *obTurn) {
	t.phase = "prepare"
	started := time.Now()
	first := t.catalog.IsZero()
	if first {
		check, admitted := p.claimCatalog(ctx, t)
		if !admitted {
			t.phase = "await_begin"
			return
		}
		if check != nil {
			// No transaction, statement timer or issued number. Re-enter the
			// coordinator before BEGIN and check freshness again on the next grant.
			select {
			case <-check.done:
				// A close publishes the original start, never the completion time.
				// As for the leader, a stale second grant must check inline.
				t.catalog = check.verified
			case <-ctx.Done():
			case <-p.readCtx.Done():
			}
			t.preparedAt = time.Now()
			t.catalogWait = t.preparedAt.Sub(started)
			t.beginWait += t.catalogWait
			t.beginReady = t.preparedAt
			t.phase = "await_begin"
			return
		}
	}
	defer func() {
		t.preparedAt = time.Now()
		t.prepare += t.preparedAt.Sub(started)
		if t.phase == "await_begin" {
			t.beginReady = t.preparedAt
		}
		if t.prepTiming != nil {
			t.prepTiming.finish(t.preparedAt)
		}
	}()
	if p.req.OnPhaseTiming != nil && t.prepTiming == nil {
		t.prepTiming = &obPrepareTiming{}
	}
	// A slow catalog query can finish inside another writer's permit or
	// receipt. Hand the slot back without a transaction or statement timer.
	// Count the query in prepare, never the second wait for admission.
	recheck := false
	if first {
		recheck = !t.catalog.IsZero()
		if recheck && p.grouping && p.req.CatalogRecheckInterval > 0 {
			t.err = p.prepareCatalog(ctx, &t.obJob)
			if t.err == nil {
				t.phase = "await_begin"
			}
			return
		}
	} else if p.currentTime().Sub(t.catalog) >= p.req.CatalogRecheckInterval {
		// Do not reuse a stale check, even if another writer refreshed meanwhile.
		// Fall back to the original inline check once to avoid a requeue loop.
		t.catalog = p.currentTime()
		recheck = true
	}
	t.op, t.cancel, t.err = p.obPrepareTx(ctx, &t.obJob, recheck)
	t.preparedOK = t.err == nil
}

func (p *obPipeline) write(t *obTurn) {
	defer p.publish(t)
	defer t.cancel()
	defer func() { t.wroteAt = time.Now() }()
	t.err = p.obWrite(t.op, &t.obJob, &p.blocked)
	if t.effect == NoWrite {
		if rb := t.rollback(); rb != nil {
			t.err = errors.Join(t.err, rb)
		}
	}
}

func (p *obPipeline) publish(t *obTurn) {
	if recover() != nil {
		t.err = t.panicFailure()
	}
	if t.err != nil {
		p.halt.Store(true)
		if t.err != errOBDispatchBudget && ((!t.lockWait && t.err != ErrOBCommitBudget) || t.effect != RolledBack) {
			p.blocked.Store(true)
		}
	}
	p.events <- t
}

func (p *obPipeline) receive() {
	p.accept(<-p.events)
}

func (p *obPipeline) accept(t *obTurn) {
	p.routeEvent(t)
	p.observeEvent(t)
}

// No callbacks here. In particular a catalog leader can release its peers
// while the coordinator is in a hook. A follower still parks before BEGIN.
func (p *obPipeline) routeEvent(t *obTurn) {
	p.running--
	if t.writing {
		t.finished = t.wroteAt
		t.arrivedAt = time.Now()
		return
	}
	if t.readObserved {
		p.preparing--
		if t.cold {
			p.cold--
			t.cold = false
		}
	}
	if t.preparedOK {
		t.receivedAt = time.Now()
		p.lastPreparedBackend[t.slot] = t.writer.OBRoute.Backend
	}
	if !t.catalog.IsZero() || t.refresh != nil {
		p.finishCatalog(t)
	}
	switch {
	case t.phase == "await_begin" && t.err == nil:
		p.beforeBegin = append(p.beforeBegin, t)
	case len(t.page) == 0 && t.err == nil:
		p.retire(t, false)
	default:
		p.ready = append(p.ready, t)
	}
}

func (p *obPipeline) observeEvent(t *obTurn) {
	if t.writing {
		p.observeWrite(&t.obJob)
		return
	}
	if !t.readObserved {
		t.readObserved = true
		p.observePhase("candidate", t.candidate)
		if t.throttle > 0 {
			p.observePhase("throttle", t.throttle)
		}
	}
	if t.phase != "await_begin" || t.err != nil {
		p.reportPrepared(t)
	}
}

func (p *obPipeline) reportPrepared(t *obTurn) {
	if !t.beginReady.IsZero() && !t.preparedAt.IsZero() {
		p.observePhase("begin_wait", t.beginWait)
		if t.catalogWait > 0 {
			p.observePhase("catalog_wait", t.catalogWait)
		}
	}
	if t.prepTiming != nil {
		p.reportPreparation(t.prepTiming)
		if t.prepTiming.seen[prepTable] {
			if t.tableLoad != "" {
				p.observePhase(t.tableLoad, t.prepTiming.elapsed[prepTable])
			}
			switch t.proof.cache {
			case "miss", "expired", "disabled":
				p.observePhase("prepare_table_"+t.proof.cache, t.prepTiming.elapsed[prepTable])
			}
		}
		t.prepTiming = nil
	}
	if t.prepare > 0 {
		p.observePhase("prepare", t.prepare)
	}
}

func (p *obPipeline) retire(t *obTurn, again bool) {
	p.reserved -= int64(t.limit)
	p.free = append(p.free, t.slot)
	if again {
		p.parts = append(p.parts, t.part)
	}
}

// A partial page often finishes before its full-sized peers. Within a
// single ready set, put smaller tails first so they need not wait for a
// larger DELETE to close the receipt prefix. No number or hold exists yet.
// Never move an issued turn or infer exhaustion from a short page.
func (p *obPipeline) orderTail(now time.Time) {
	if p.feedbackTarget == 0 || len(p.ready) < 2 || p.groupRecovery || p.feedback.cooldown != 0 || p.feedback.pressure != obNoPressure {
		return
	}
	size := p.req.Remaining.BatchSize
	partial := false
	for _, t := range p.ready {
		if t.limit != size || t.batch.Number != 0 || len(t.page) == 0 {
			return
		}
		partial = partial || len(t.page) < size
	}
	cost := p.lastPermit.end.Sub(p.lastPermit.start)
	if !partial || cost <= 0 || !p.groupHasBudget(now, cost, 0) {
		return
	}
	slices.SortStableFunc(p.ready, func(a, b *obTurn) int { return len(a.page) - len(b.page) })
}

// Only the coordinator assigns numbers, after the expensive parallel work.
// A rotating proxy must not share a backend with any outstanding writer.
func (p *obPipeline) admit(ctx context.Context) {
	if len(p.ready) == 0 {
		return
	}
	admission := time.Now()
	used := make(map[uint64]bool, len(p.conns))
	for _, t := range p.issued {
		used[t.writer.ConnectionID] = true
	}
	for _, t := range p.ready {
		if used[t.writer.ConnectionID] {
			t.phase, t.structureStage, t.err = "structure", "ob_backend_duplicate", ErrIdentity
		} else {
			t.err = p.control.checkTime(t.op)
		}
		if t.err != nil {
			p.halt.Store(true)
			return
		}
		used[t.writer.ConnectionID] = true
	}
	p.orderTail(admission)
	jobs := make([]*obJob, len(p.ready))
	ops := make([]context.Context, len(p.ready))
	// BeforeBatch may acquire a local hold, but only the wave hook can register.
	issue := p.out
	if p.recovery != nil {
		tmp := *p.out
		issue = &tmp
	}
	for i, t := range p.ready {
		if p.halt.Load() {
			return
		}
		t.phase = "prepare"
		if issue.NextNumber == math.MaxInt {
			t.err = ErrBudget
		} else {
			t.err = p.issueOBJob(ctx, &t.obJob, issue)
		}
		if t.err != nil {
			p.out.NextNumber = issue.NextNumber
			p.tentative = nil
			p.halt.Store(true)
			return
		}
		if p.recovery != nil {
			p.tentative = append(p.tentative, t)
		}
		jobs[i], ops[i] = &t.obJob, t.op
	}
	if p.halt.Load() {
		return
	}
	p.tentative = nil
	p.out.NextNumber = issue.NextNumber
	deadline := obEarliestDeadline(ops)
	start := time.Now()
	// Freeze the registered prefix. Events received during the callback
	// append to ready, but only this prefix owns permits and batch numbers.
	wave := p.ready
	var registered time.Time
	if err := p.duringIO(func() error {
		err := p.registerOBWave(ctx, jobs, deadline)
		registered = time.Now()
		return err
	}); err != nil {
		wave[0].err = err
		p.halt.Store(true)
		return
	}

	limit := p.transactionLimit()
	reserve := p.writeReserve(limit)
	for _, t := range wave {
		t.permitFirst = wave[0].batch.Number
		t.trace.registered = registered
		t.trace.permitLeft = t.timeLeft(t.op, registered, min(limit, t.txLimit))
		t.remaining = t.trace.permitLeft
		t.reserve = reserve
		t.queued = start.Sub(t.preparedAt)
		t.receiveWait = t.receivedAt.Sub(t.preparedAt)
		t.readyWait = admission.Sub(t.receivedAt)
		t.issueWait = start.Sub(admission)
		// Every cycle collects all pending events before flushing. A
		// preparation can overlap the previous and the current flush, but
		// only one previous permit. Neither interval includes this permit.
		t.permitOverlap = p.lastPermit.since(t.preparedAt)
		for _, receipt := range p.lastReceipts {
			t.receiptOverlap += receipt.since(t.preparedAt)
		}
		t.permit = registered.Sub(start)
	}
	p.lastPermit = obIOInterval{start, registered}
	// All reservations in this subset were registered together. Keep them
	// behind earlier in-flight receipts even if their writes never start.
	if p.hooks.ReleaseAgedBatch != nil || p.guardOnly {
		age, stale := p.agedWave(jobs, deadline)
		if stale || p.halt.Load() {
			for _, t := range wave {
				t.trace.point, t.trace.reason = "after_permit", "peer_stop"
				if stale {
					t.trace.reason = "peer_budget"
					if t.remaining <= t.reserve {
						t.trace.reason = "budget"
					}
				}
				if p.hooks.ReleaseAgedBatch == nil {
					t.err = ErrBeforeStatement
				}
			}
			if stale {
				p.reportAge(wave, deadline)
			}
			if p.hooks.ReleaseAgedBatch != nil {
				p.age, p.aged, p.agedByBudget = max(age, time.Nanosecond), jobs, stale
			}
			p.halt.Store(true)
			return
		}
	}
	for _, t := range wave {
		if p.hooks.ReleaseAgedBatch != nil {
			p.lastGate = t.sequence(p.lastGate)
		}
		p.rate.spend(len(t.page))
		t.writing = true
		p.issued = append(p.issued, t)
		p.running++
		go p.write(t)
	}
	if len(p.ready) == len(wave) {
		p.ready = nil
	} else {
		p.ready = p.ready[len(wave):]
	}
}

// A later writer may finish first, but a missing earlier receipt must never
// turn into a resumable checkpoint. Retire just the completed prefix.
func (p *obPipeline) flush(ctx context.Context) error {
	n := 0
	for n < len(p.issued) && !p.issued[n].finished.IsZero() && p.issued[n].err == nil {
		n++
	}
	if n == 0 {
		return nil
	}
	// A soft stop may have arrived while receive was waiting for a
	// writer. Settle this prefix as before, but do not call it steady state.
	if p.eventReception && p.preparationStopped(ctx) {
		p.settlingDrain = true
		p.join = obIOInterval{}
		defer func() { p.settlingDrain = false }()
	}
	prefix := p.issued[:n]
	p.issued = p.issued[n:]
	previousThrough := p.receiptThrough
	jobs := p.collect(prefix)
	started := time.Now()
	var settled time.Time
	if err := p.duringIO(func() error {
		err := p.obSettle(ctx, jobs, p.out)
		settled = time.Now()
		return err
	}); err != nil {
		return err
	}
	if p.recovery != nil {
		p.recovery.streak = 0
	}
	p.lastReceipts[0], p.lastReceipts[1] = p.lastReceipts[1], obIOInterval{started, settled}
	if p.feedbackTarget > 0 {
		for _, t := range prefix {
			t.settlement = settled.Sub(started)
		}
	}
	p.tuneWidth(prefix, previousThrough)
	for _, t := range prefix {
		p.retire(t, true)
	}
	return p.afterLockWait(ctx, jobs)
}

func (p *obPipeline) reduceWidth() {
	p.reduceFor("budget_refresh", 0)
}

func (p *obPipeline) reduceFor(reason string, trigger time.Duration) {
	p.resetWidth(min(len(p.conns), max(2, p.width/2)), reason, trigger)
}

func (p *obPipeline) resetWidth(next int, reason string, trigger time.Duration) {
	if p.feedbackTarget > 0 {
		p.startup = false
		p.groupRecovery = true
		p.reportFeedback(p.feedback.window, time.Now(), obFeedbackEvent{next: next, reason: reason, trigger: trigger})
	}
	p.feedback = obFeedback{}
	p.width = next
	p.clean = 0
}

func (p *obPipeline) recoverWidth(n int) {
	if p.width < p.widthLimit() && !p.halt.Load() && !p.settlingDrain {
		p.clean += n
		if p.clean >= 8*p.width {
			p.width++
			p.clean = 0
		}
	}
}

func (p *obPipeline) collect(turns []*obTurn) []obJob {
	jobs := make([]obJob, 0, len(turns))
	for _, t := range turns {
		p.reportWrite(t)
		// The prefix becomes complete at the latest writer finish in
		// issue order, even if a previous group was collected separately.
		now := time.Now()
		if t.finished.After(p.receiptThrough) {
			p.receiptThrough = t.finished
		}
		ready := p.receiptThrough
		t.receiptOrder, t.receiptCoordinator = ready.Sub(t.finished), now.Sub(ready)
		p.observeReceipt(t, ready, now)
		jobs = append(jobs, t.obJob)
	}
	return jobs
}

// Stop admission, join every connection and account for each registered
// batch exactly once. Unnumbered speculative reads never advance a cursor.
func (p *obPipeline) drain(ctx context.Context, prior error) error {
	p.halt.Store(true)
	p.settlingDrain = true
	defer func() { p.settlingDrain = false }()
	joinStart := time.Now()
	if prior != nil {
		p.blocked.Store(true)
	}
	p.stopRate()
	// Close prepared but unregistered transactions immediately. In
	// particular a duplicate backend must not wait on the writer it blocks.
	closed := 0
	for {
		for _, t := range p.ready[closed:] {
			if t.tx != nil && t.effect == NoWrite {
				if rb := t.rollback(); rb != nil {
					t.err = errors.Join(t.err, rb)
				} else if t.guardEntered && t.phase == "guard" && !t.deleteStarted && !t.commitAttempted {
					// Independent evidence for a permit that returned while
					// an earlier writer was publishing a recoverable timeout.
					t.permitRolledBack = true
				}
			}
			if t.cancel != nil {
				t.cancel()
			}
			if t.batch.Number != 0 && t.err == nil && len(p.aged) == 0 && len(p.tentative) == 0 {
				t.peerStopped, t.err = true, ErrBeforeStatement
			}
			if t.err != nil {
				p.blocked.Store(true)
			}
		}
		closed = len(p.ready)
		if p.running == 0 {
			break
		}
		if p.blocked.Load() {
			p.stopReads()
		}
		p.receive()
	}
	p.join = obIOInterval{joinStart, time.Now()}
	// Unopened turns have no holds or receipts. A verified recovery
	// rereads them from the durable cursor, just like unissued reads.
	for _, t := range p.beforeBegin {
		p.reportPrepared(t)
		p.retire(t, true)
	}
	p.beforeBegin = nil
	if len(p.tentative) > 0 {
		// A failed sibling blocks retries, but cannot turn a clean provisional
		// rollback into a registration. Undo depends only on these local holds.
		if slices.ContainsFunc(p.tentative, func(t *obTurn) bool { return t.err != nil || t.effect != NoWrite }) {
			p.out.Frozen = true
			p.out.Ack = Unconfirmed
			prior = errors.Join(prior, ErrOBRecoveryUnconfirmed)
		} else if err := p.undoTentative(ctx); err != nil {
			prior = errors.Join(prior, err)
			p.blocked.Store(true)
		}
	}
	// Never issue no-write receipts after a failed rollback or an
	// unverified peer. Preserve every registration for reconciliation.
	if len(p.aged) != 0 && p.blocked.Load() {
		for _, j := range p.aged {
			if j.err == nil {
				j.peerStopped, j.err = true, ErrBeforeStatement
			}
		}
		p.aged = nil
	}
	jobs := p.collect(p.issued)
	for _, t := range p.ready {
		p.reportWrite(t)
		if t.err != nil {
			// Preserve pre-registration rejection evidence for the controller.
			// No permit or cursor exists for this failed candidate.
			if t.phase == "structure" && t.batch.Number == 0 && len(t.page) > 0 && p.out.NextNumber < math.MaxInt {
				t.batch = Batch{ControlledBatch: oak.ControlledBatch{Number: p.out.NextNumber, Limit: len(t.page), CommittedRows: p.out.CommittedRows}, Binding: p.req.Binding, Writer: t.writer}
				p.out.NextNumber++
			}
			jobs = append(jobs, t.obJob)
		}
	}
	p.reportFailures(jobs)
	if !p.blocked.Load() && !p.out.Frozen && prior == nil {
		if prefix, tail, age := splitOBDispatch(jobs); len(tail) > 0 {
			jobs = prefix
			p.aged = append(tail, p.aged...)
			p.age = max(age, p.age)
		}
	}
	// Cancellation stops new work, not receipts for transactions that
	// already committed. Only an actual earlier receipt gap defers them.
	var gap error
	if p.out.Frozen {
		gap = prior
	}
	round := obBudgetRound{alreadyRefreshed: p.refreshedWave}
	limit := ""
	pure, mixed := false, false
	var confirm OBConfirmRecovery
	if p.recovery != nil {
		confirm = p.recovery.confirm
		eligible := prior == nil && p.readCtx.Err() == nil && p.control.checkTime(ctx) == nil && !p.blocked.Load() && !p.out.Frozen
		pure = eligible && (p.budgetCandidate(jobs) != nil ||
			len(p.aged) > 0 && !slices.ContainsFunc(jobs, func(j obJob) bool { return j.effect != Committed || j.err != nil || !j.registeredBudgetJob() }))
		if eligible && !pure {
			if prefix, tail, age, ok := p.mixedDrain(jobs, &round); ok {
				jobs, p.aged, p.age = prefix, tail, age
				mixed, confirm = true, p.recovery.mixed
				if round.rollbackMixed {
					confirm = p.recovery.rollbackMixed
					if round.terminalMixed {
						limit = "terminal"
					}
				}
			}
		}
		if pure && !slices.ContainsFunc(jobs, func(j obJob) bool { return j.effect == Committed && j.err == nil }) {
			limit = p.recovery.limit()
		}
		round.alreadyRefreshed = pure && limit != ""
		round.forbidLockRetry = len(p.aged) > 0 && !mixed
	}
	aged := p.aged
	err := p.obSettleAfter(ctx, jobs, p.out, gap, &round)
	if err == nil && !p.out.Frozen && p.recovery != nil && slices.ContainsFunc(jobs, func(j obJob) bool { return j.effect == Committed && j.err == nil }) {
		p.recovery.streak = 0
	}
	if len(p.aged) != 0 {
		if p.out.Frozen || p.blocked.Load() || err != nil && p.out.Ack != Durable {
			p.out.freezeAged(p.aged)
			if err == nil {
				return ErrReceipt
			}
			return err
		}
		err = p.ackAgedWave(ctx, p.aged, p.age, p.out, &round, err)
		p.aged = nil
	}
	if (pure || mixed) && (err == nil || err == ErrOBCommitBudget || err == ErrOBTransactionBudget || round.terminalMixed && err == ErrWrite) {
		if confirmErr := p.confirmDrain(ctx, jobs, aged, limit, confirm); confirmErr != nil {
			return confirmErr
		}
	}
	if err != nil {
		return err
	}
	if p.recovery == nil {
		if err = p.finishBudget(ctx, round); err != nil {
			return err
		}
	} else if round.refresh && !pure && !mixed {
		if stop := p.control.checkTime(ctx); stop != nil {
			return stop
		}
		if stop := p.readCtx.Err(); stop != nil {
			return stop
		}
		return ErrBeforeStatement
	}
	if prior != nil {
		return prior
	}
	// Classify only after durable release and controller confirmation,
	// while the coordinator still owns the joined turns and their timings.
	var permitDelay time.Duration
	if round.refresh && pure {
		permitDelay = p.permitBudgetDelay(jobs, aged)
	}
	// A later dispatch drain must report only its own transaction age.
	p.age, p.agedByBudget = 0, false
	for _, t := range p.issued {
		p.retire(t, true)
	}
	for _, t := range p.ready {
		p.retire(t, true)
	}
	p.ready, p.issued = nil, nil
	p.rate.discard()
	p.lastGate = nil
	if round.refresh {
		if mixed {
			_, elapsed := p.lockPressure(jobs)
			p.reduceFor("mixed_budget_lock_wait", elapsed)
			// Charge both policies, invalidate caches and back off only once.
			return p.resumeBudget(ctx, p.recordLockWait(jobs))
		}
		if permitDelay > 0 {
			reason := "permit_budget"
			if permitDelay > p.lastPermit.end.Sub(p.lastPermit.start) {
				reason = "ledger_budget"
			}
			p.resetWidth(p.width-1, reason, permitDelay)
		} else {
			p.reduceWidth()
		}
		if pure {
			p.recordLockWaitCommits(jobs)
			return p.resumeBudget(ctx, 0)
		}
		// The single-refresh protocol has no recovery controller.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.readCtx.Done():
			return p.readCtx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	// Only a successfully settled drain reaches this point. Back off once
	// per group, even if several partitions timed out together.
	if p.pressure {
		if reason, elapsed := p.lockPressure(jobs); reason != "" {
			p.reduceFor(reason, elapsed)
		}
	}
	return p.afterLockWait(ctx, jobs)
}

// Choose the longest eligible statement, including a zero-duration timeout.
func (p *obPipeline) lockPressure(jobs []obJob) (string, time.Duration) {
	var reason string
	var worst time.Duration
	for i := range jobs {
		j := &jobs[i]
		if !j.lockWait || j.deleteDiag.Elapsed < worst {
			continue
		}
		switch {
		case j.deleteDiag.ErrorNumber == 4012:
			reason = "delete_timeout_4012"
		case p.adaptive && j.deleteDiag.ErrorNumber == 1205:
			reason = "lock_wait_1205"
		default:
			continue
		}
		worst = j.deleteDiag.Elapsed
	}
	return reason, worst
}
