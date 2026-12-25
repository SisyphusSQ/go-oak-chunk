package periodic

import (
	"sync"
	"time"
)

// SetPartitionPacingV1 bounds cold starts and coalesces adjacent durable
// operations. It never relaxes an admission check or a timeout.
func (r *obRun) SetPartitionPacingV1() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.eventReception || r.pacing {
		return false
	}
	r.pacing = true
	return true
}

// SetPartitionPacingV2 opts independent runners into bounded DELETE
// concurrency and ordered multi-partition timeout recovery. V1 alone
// retains its original single-retry contract.
func (r *obRun) SetPartitionPacingV2() bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.pacing || r.pressure {
		return false
	}
	r.pressure = true
	return true
}

// Bound outstanding partitions before reading instead of parking open
// transactions behind a DELETE semaphore. Cold checks share this cap.
func (p *obPipeline) widthLimit() int {
	if p.pressure {
		return min(len(p.conns), 4)
	}
	return len(p.conns)
}

const obColdWidth = 2

// A completed follower cannot be acknowledged until the prefix closes.
// Avoid adding more work behind that gap. Look only at coordinator-owned
// timestamps; a writer may still be updating every other field of its job.
func (p *obPipeline) receiptGap() bool {
	if !p.pressure || len(p.issued) < 2 || !p.issued[0].finished.IsZero() {
		return false
	}
	for _, t := range p.issued[1:] {
		if !t.finished.IsZero() {
			return true
		}
	}
	return false
}

// A slow DELETE or a long gap in an acknowledged prefix is a signal
// for future admissions only. Never retire or reorder an in-flight job.
func (p *obPipeline) tuneWidth(prefix []*obTurn) {
	if p.pressure {
		through := prefix[0].finished
		for _, t := range prefix {
			if t.deleteDiag.Elapsed >= 2250*time.Millisecond || through.Sub(t.finished) >= 750*time.Millisecond {
				p.reduceWidth()
				return
			}
			if t.finished.After(through) {
				through = t.finished
			}
		}
	}
	p.recoverWidth(len(prefix))
}

// A proxy may rotate. This hint only schedules unpinned work. The actual
// transaction must prove its own backend and table as before.
func (p *obPipeline) predictCold(t *obTurn) bool {
	return p.pacing && !p.pressure && !p.backendSafetyFresh(p.lastPreparedBackend[t.slot])
}

// When only throttled starts remain, block on a completion instead of
// spinning. Every occupied slot publishes exactly one event, including on stop.
func (p *obPipeline) canPrepare() bool {
	for _, t := range p.beforeBegin {
		if p.cold < obColdWidth || !p.predictCold(t) {
			return true
		}
	}
	return false
}

// Per run, count concurrent client calls, not database lock waits. Never
// hold the lock across SQL, notification or an observer callback.
type obSQLLoad struct {
	mu              sync.Mutex
	tables, deletes int
	starts          uint64
}

func (l *obSQLLoad) trackTable(j *obJob) func() {
	l.mu.Lock()
	l.starts++
	start, parallel := l.starts, l.tables > 0
	l.tables++
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.tables--
		j.tableLoad = "prepare_table_solo"
		if parallel || start != l.starts {
			j.tableLoad = "prepare_table_parallel"
		}
	}
}
func (l *obSQLLoad) trackDelete(j *obJob) func() {
	l.mu.Lock()
	start, overlap := l.starts, l.tables > 0
	l.deletes++
	switch {
	case l.deletes == 1:
		j.deleteLoad = "delete_active_1"
	case l.deletes <= 4:
		j.deleteLoad = "delete_active_2_4"
	default:
		j.deleteLoad = "delete_active_5_plus"
	}
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.deletes--
		j.deleteTable = "delete_without_table"
		if overlap || start != l.starts {
			j.deleteTable = "delete_with_table"
		}
	}
}
