package periodic

import (
	"fmt"
	"log"
	"sync/atomic"
	"time"

	oaklog "github.com/SisyphusSQ/go-oak-chunk/v3/log"
)

// Snapshot only scalar fields. Never give a logger a job, a query, a cursor,
// a connection, a caller-provided error, or a reference to a live window.
type obFeedbackEvent struct {
	stages                      obStageTotals
	task, run, reason           string
	sequence                    uint64
	complete                    bool
	width, next, limit          int
	target, rows, batches, peak int64
	elapsed, mean, p95, trigger time.Duration
	rate, active                float64
	permits, receipts           int
}

func obLogID(s string) string {
	if len(s) == 0 || len(s) > 20 {
		return "-"
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return "-"
		}
	}
	return s
}

func (e obFeedbackEvent) String() string {
	return fmt.Sprintf("ob_pacing_v4 task=%s run=%s window=%d complete=%t width=%d next=%d limit=%d reason=%s trigger_us=%d target_rps=%d elapsed_ms=%d rows=%d batches=%d rows_per_sec=%.2f delete_active_at_start_avg=%.2f delete_active_at_start_peak=%d delete_mean_us=%d delete_p95_us=%d permit_groups=%d receipt_groups=%d",
		e.task, e.run, e.sequence, e.complete, e.width, e.next, e.limit, e.reason, e.trigger.Microseconds(), e.target, e.elapsed.Milliseconds(), e.rows, e.batches, e.rate, e.active, e.peak, e.mean.Microseconds(), e.p95.Microseconds(), e.permits, e.receipts) + e.stages.summary(e.batches)
}

func (p *obPipeline) reportFeedback(w *obFeedbackWindow, now time.Time, e obFeedbackEvent) {
	e.task, e.run = obLogID(p.req.Binding.TaskID), obLogID(p.req.Binding.RunID)
	e.width, e.limit, e.target = p.width, p.widthLimit(), p.feedbackTarget
	if w != nil && w.batches > 0 && !now.Before(w.start) {
		e.elapsed = now.Sub(w.start)
		m := w.performance(max(e.elapsed, time.Nanosecond))
		// An instantaneous tail has no measurable throughput.
		if !e.complete && e.elapsed < time.Millisecond {
			m.rate = 0
		}
		e.rows, e.batches, e.rate, e.mean, e.p95 = w.rows, w.batches, m.rate, m.mean, m.p95
		e.active, e.peak = float64(w.activeSum)/float64(w.batches), w.activePeak
		e.permits, e.receipts = w.permits, w.receipts
		e.stages = w.stages
	} else if e.reason == "run_end" {
		return
	}
	p.logSequence++
	e.sequence = p.logSequence
	p.feedbackLogger.write(e)
}

// A blocked application sink must not stall settlement or exhaust workers.
// Sequence numbers expose missing or reordered records under overload.
type obFeedbackLogger struct {
	writers atomic.Int32
	sink    func(obFeedbackEvent)
}

var defaultOBFeedbackLogger obFeedbackLogger

func (l *obFeedbackLogger) write(e obFeedbackEvent) {
	if l == nil {
		l = &defaultOBFeedbackLogger
	}
	if l.writers.Add(1) > 32 {
		l.writers.Add(-1)
		return
	}
	go func() {
		defer l.writers.Add(-1)
		defer func() { _ = recover() }()
		if l.sink != nil {
			l.sink(e)
		} else if oaklog.IsConfigured() {
			oaklog.Logger.Infof("%s", e.String())
		} else {
			log.Print(e.String())
		}
	}()
}
