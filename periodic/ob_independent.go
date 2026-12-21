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
	*obRun
	out           *OBResult
	parts         []string
	free          []int
	ready, issued []*obTurn
	aged          []*obJob
	age           time.Duration
	events        chan *obTurn
	running       int
	reserved      int64
	rate          obRate
	halt, blocked atomic.Bool
	readCtx       context.Context
	stopReads     context.CancelFunc
	rateCtx       context.Context
	stopRate      context.CancelFunc
}

type obTurn struct {
	obJob
	slot                         int
	op                           context.Context
	cancel                       context.CancelFunc
	writing                      bool
	finished, wroteAt            time.Time
	candidate, throttle, prepare time.Duration
	catalog                      time.Time
}

func (r *obRun) runIndependent(ctx, readCtx context.Context, out *OBResult) error {
	n := len(r.conns)
	p := &obPipeline{obRun: r, out: out, parts: slices.Clone(r.req.Plan.Partitions),
		events: make(chan *obTurn, n), free: make([]int, n)}
	p.readCtx, p.stopReads = context.WithCancel(readCtx)
	defer p.stopReads()
	for i := range p.free {
		p.free[i] = i
	}
	p.rate.init(n*r.req.Remaining.BatchSize, r.req.Remaining.RowsPerSec)
	p.rateCtx, p.stopRate = context.WithCancel(readCtx)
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
		if err := p.fill(ctx); err != nil {
			return p.drain(ctx, err)
		}
		if p.running == 0 {
			if r.req.Remaining.Rows != nil && out.CommittedRows-r.req.Confirmed >= *r.req.Remaining.Rows {
				out.Reason = oak.ControlledBudgetReached
			} else {
				out.Reason = oak.ControlledExhausted
			}
			return nil
		}
		// Coalesce only work already ready. Never wait for all readers, all
		// pinned transactions or an unrelated later receipt to line up.
		p.receive()
		for len(p.events) > 0 {
			p.receive()
		}
		if !p.halt.Load() {
			if err := p.flush(ctx); err != nil {
				return p.drain(ctx, err)
			}
		}
		if !p.halt.Load() && readCtx.Err() == nil {
			p.admit(ctx)
		}
		if p.halt.Load() {
			if err := p.drain(ctx, nil); err != nil {
				return err
			}
			// Only acknowledged lock waits or expired permits may restart.
			p.rateCtx, p.stopRate = context.WithCancel(readCtx)
			p.halt.Store(false)
			p.blocked.Store(false)
		}
	}
}

func (p *obPipeline) fill(ctx context.Context) error {
	l := p.req.Remaining
	n := min(len(p.parts), len(p.free))
	credit := int64(n * l.BatchSize)
	if l.Rows != nil {
		credit = min(credit, *l.Rows-(p.out.CommittedRows-p.req.Confirmed)-p.reserved)
	}
	if credit < 0 || credit > math.MaxInt64-p.reserved-p.out.CommittedRows {
		return ErrBudget
	}
	n = min(n, int(credit))
	for ; n > 0 && !p.halt.Load(); n-- {
		part, slot := p.parts[0], p.free[0]
		p.parts, p.free = p.parts[1:], p.free[1:]
		limit := p.lockWait.limit(part, min(l.BatchSize, int((credit+int64(n)-1)/int64(n))))
		p.reserved += int64(limit)
		credit -= int64(limit)
		t := &obTurn{slot: slot, obJob: obJob{
			part: part, conn: p.conns[slot], writer: p.req.Writers[slot],
			limit: limit, phase: "select", effect: NoWrite,
		}}
		var after *Cursor
		if c, ok := p.out.Cursors[part]; ok {
			after = &c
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
	if p.halt.Load() || p.readCtx.Err() != nil {
		return
	}
	t.phase = "prepare"
	started = time.Now()
	// Recheck on this writer when due. A concurrent refresh never lets
	// another writer skip validation based on a still-pending result.
	t.catalog = p.catalogStart()
	t.op, t.cancel, t.err = p.obPrepareTx(ctx, &t.obJob, !t.catalog.IsZero())
	t.prepare = time.Since(started)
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
		if (!t.lockWait && t.err != ErrOBCommitBudget) || t.effect != RolledBack {
			p.blocked.Store(true)
		}
	}
	p.events <- t
}

func (p *obPipeline) receive() {
	t := <-p.events
	p.running--
	if t.writing {
		t.finished = t.wroteAt
		p.observeWrite(&t.obJob)
		return
	}
	p.observePhase("candidate", t.candidate)
	if t.throttle > 0 {
		p.observePhase("throttle", t.throttle)
	}
	if t.prepare > 0 {
		p.observePhase("prepare", t.prepare)
	}
	if t.err == nil && !t.catalog.IsZero() {
		p.catalogComplete(t.catalog)
	}
	if len(t.page) == 0 && t.err == nil {
		p.retire(t, false)
		return
	}
	p.ready = append(p.ready, t)
}

func (p *obPipeline) retire(t *obTurn, again bool) {
	p.reserved -= int64(t.limit)
	p.free = append(p.free, t.slot)
	if again {
		p.parts = append(p.parts, t.part)
	}
}

// Only the coordinator assigns numbers, after the expensive parallel work.
// A rotating proxy must not share a backend with any outstanding writer.
func (p *obPipeline) admit(ctx context.Context) {
	if len(p.ready) == 0 {
		return
	}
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
	jobs := make([]*obJob, len(p.ready))
	ops := make([]context.Context, len(p.ready))
	for i, t := range p.ready {
		if p.halt.Load() {
			return
		}
		t.phase = "prepare"
		if p.out.NextNumber == math.MaxInt {
			t.err = ErrBudget
		} else {
			t.err = p.issueOBJob(ctx, &t.obJob, p.out)
		}
		if t.err != nil {
			p.halt.Store(true)
			return
		}
		jobs[i], ops[i] = &t.obJob, t.op
	}
	if p.halt.Load() {
		return
	}
	deadline := obEarliestDeadline(ops)
	if err := p.registerOBWave(ctx, jobs, deadline); err != nil {
		p.ready[0].err = err
		p.halt.Store(true)
		return
	}
	// All reservations in this subset were registered together. Keep them
	// behind earlier in-flight receipts even if their writes never start.
	if p.hooks.ReleaseAgedBatch != nil {
		if age, stale := p.agedWave(jobs, deadline); stale {
			p.age, p.aged = age, jobs
			p.halt.Store(true)
			return
		}
	}
	for _, t := range p.ready {
		p.rate.spend(len(t.page))
		t.writing = true
		p.issued = append(p.issued, t)
		p.running++
		go p.write(t)
	}
	p.ready = nil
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
	prefix := p.issued[:n]
	p.issued = p.issued[n:]
	jobs := p.collect(prefix)
	if err := p.obSettle(ctx, jobs, p.out); err != nil {
		return err
	}
	for _, t := range prefix {
		p.retire(t, true)
	}
	return p.afterLockWait(ctx, jobs)
}

func (p *obPipeline) collect(turns []*obTurn) []obJob {
	jobs := make([]obJob, 0, len(turns))
	for _, t := range turns {
		p.observePhase("receipt_wait", time.Since(t.finished))
		jobs = append(jobs, t.obJob)
	}
	return jobs
}

// Stop admission, join every connection and account for each registered
// batch exactly once. Unnumbered speculative reads never advance a cursor.
func (p *obPipeline) drain(ctx context.Context, prior error) error {
	p.halt.Store(true)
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
				}
			}
			if t.cancel != nil {
				t.cancel()
			}
			if t.batch.Number != 0 && t.err == nil && len(p.aged) == 0 {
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
	// Cancellation stops new work, not receipts for transactions that
	// already committed. Only an actual earlier receipt gap defers them.
	var gap error
	if p.out.Frozen {
		gap = prior
	}
	round := obBudgetRound{alreadyRefreshed: p.refreshedWave}
	err := p.obSettleAfter(ctx, jobs, p.out, gap, &round)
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
	if err != nil {
		return err
	}
	if err = p.finishBudget(ctx, round); err != nil {
		return err
	}
	if prior != nil {
		return prior
	}
	for _, t := range p.issued {
		p.retire(t, true)
	}
	for _, t := range p.ready {
		p.retire(t, true)
	}
	p.ready, p.issued = nil, nil
	p.rate.discard()
	return p.afterLockWait(ctx, jobs)
}
