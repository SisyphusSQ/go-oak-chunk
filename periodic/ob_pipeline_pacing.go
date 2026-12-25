package periodic

import "sync"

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

const obColdWidth = 2

// A proxy may rotate. This hint only schedules unpinned work. The actual
// transaction must prove its own backend and table as before.
func (p *obPipeline) predictCold(t *obTurn) bool {
	return p.pacing && !p.backendSafetyFresh(p.lastPreparedBackend[t.slot])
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
