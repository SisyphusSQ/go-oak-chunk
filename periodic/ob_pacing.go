package periodic

import (
	"context"
	"sync"
	"time"
)

// Row-nanoseconds avoid losing fractional tokens on rapid checks. A token
// reserved for a pinned writer occupies capacity until the guard succeeds,
// so slow preparation cannot bank another burst behind it.
type obRate struct {
	mu                                sync.Mutex
	last                              time.Time
	capacity, available, held, perSec int64
}

func (l *obRate) init(rows int, rate int64) {
	l.capacity = int64(rows) * int64(time.Second)
	l.available = l.capacity
	l.perSec = rate
	l.last = time.Now()
}

func (l *obRate) update(now time.Time) {
	d := now.Sub(l.last)
	if d <= 0 {
		return
	}
	l.last = now
	// Clamp before multiplying even when a machine wakes from sleep.
	room := l.capacity - l.available - l.held
	if int64(d) > room/l.perSec {
		l.available += room
	} else {
		l.available += int64(d) * l.perSec
	}
}

func (l *obRate) take(rows int) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.update(time.Now())
	n := int64(rows) * int64(time.Second)
	if n > l.available {
		return time.Duration((n - l.available + l.perSec - 1) / l.perSec)
	}
	l.available -= n
	l.held += n
	return 0
}

func (l *obRate) reserve(ctx context.Context, rows int) (time.Duration, error) {
	var wait time.Duration
	for {
		d := l.take(rows)
		if d == 0 {
			return wait, nil
		}
		t := time.NewTimer(d)
		start := time.Now()
		select {
		case <-ctx.Done():
			t.Stop()
			return wait + time.Since(start), ctx.Err()
		case <-t.C:
			wait += time.Since(start)
		}
	}
}

func (l *obRate) spend(rows int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.update(time.Now())
	l.held -= int64(rows) * int64(time.Second)
}

// Only after joining every writer. Refund speculative reads that never
// received a permit. Never refund an issued DELETE, even after rollback.
func (l *obRate) discard() {
	l.available += l.held
	l.held = 0
}

type obCatalogRefresh struct {
	done     chan struct{}
	verified time.Time // zero on failure, readable only after done closes
}

// claimCatalog either elects this turn, returns the publication to wait
// for, or uses an already fresh run-wide check. Never wait under metaMu.
func (p *obPipeline) claimCatalog(ctx context.Context, t *obTurn) (*obCatalogRefresh, bool) {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()
	// An already granted sibling can arrive after finishCatalog cleared
	// a failed refresh. Recheck admission inside the election lock.
	if p.shareCatalog && p.preparationStopped(ctx) {
		return nil, false
	}
	if !p.catalogCheckDue() {
		return nil, true
	}
	if p.shareCatalog && p.req.CatalogRecheckInterval > 0 {
		if p.refreshing != nil {
			return p.refreshing, true
		}
		p.refreshing = &obCatalogRefresh{done: make(chan struct{})}
		t.refresh = p.refreshing
	}
	t.catalog = p.currentTime()
	return nil, true
}

// Called by the coordinator, including while draining. publish has already
// closed admission on failure. Failed refreshes cannot advance freshness.
func (p *obPipeline) finishCatalog(t *obTurn) {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()
	if t.err == nil && t.catalog.After(p.catalogCheckedAt) {
		p.catalogCheckedAt = t.catalog
	}
	if t.refresh != nil {
		if t.err == nil {
			t.refresh.verified = t.catalog
		}
		close(t.refresh.done)
		p.refreshing = nil
		t.refresh = nil
	}
}

// Timing is observational. Nothing supplied by a collector can change a
// permit, prevent a receipt or disclose SQL, credentials or cursor keys.
func (r *obRun) observePhase(name string, elapsed time.Duration) {
	if f := r.req.OnPhaseTiming; f != nil {
		defer func() { _ = recover() }()
		f(name, elapsed)
	}
}

func (r *obRun) phaseTimer(name string) func() {
	start := time.Now()
	return func() { r.observePhase(name, time.Since(start)) }
}
