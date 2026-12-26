package periodic

import "time"

// SetPartitionPacingV4 replaces V3 clean-count growth with feedback from
// durable rows and DELETE latency. The target never changes the rate limiter.
func (r *obRun) SetPartitionPacingV4(targetRowsPerSec int64) bool {
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	if r.control.started.Load() || !r.adaptive || r.feedbackTarget != 0 || targetRowsPerSec <= 0 {
		return false
	}
	r.feedbackTarget = min(targetRowsPerSec, r.req.Remaining.RowsPerSec)
	return true
}

// Coordinator-owned. The window pointer also identifies the admission
// generation. Keep it on same-width resets so in-flight work still counts.
type obFeedback struct {
	window           *obFeedbackWindow
	probe            obPerformance
	confirming       bool
	cooldown         int
	held             obPerformance
	missed, degraded bool
}

type obPerformance struct {
	rate      float64
	mean, p95 time.Duration
}

const (
	obSlowDelete = 2250 * time.Millisecond
	obLatencyBin = 25 * time.Millisecond
)

type obFeedbackWindow struct {
	start                         time.Time
	rows, batches                 int64
	total                         time.Duration
	activeSum, activePeak         int64
	lastPermit, permits, receipts int
	// The hard pressure check precedes sampling. Keep a bounded histogram
	// of the whole window, even for tiny, very frequent batches.
	latency [obSlowDelete/obLatencyBin + 1]int64
}

func (w *obFeedbackWindow) performance(elapsed time.Duration) obPerformance {
	result := obPerformance{rate: float64(w.rows) / elapsed.Seconds(), mean: w.total / time.Duration(w.batches)}
	rank := w.batches - w.batches/20
	for i, n := range w.latency {
		rank -= n
		if rank <= 0 {
			result.p95 = time.Duration(i) * obLatencyBin
			break
		}
	}
	return result
}

// Only a successful ordered settlement reaches this point. Include all
// pacing, scheduling and durable hook time in the throughput denominator.
func (p *obPipeline) observeFeedback(prefix []*obTurn, now time.Time) {
	f := &p.feedback
	w := f.window
	if w == nil {
		return
	}
	// Use a receipt boundary at both ends of the window. Start after
	// warm-up, excluding empty scans and the tail of the previous width.
	// Late old turns restart warm-up, never just subtract their rows.
	for _, t := range prefix {
		if t.sample != w {
			*w = obFeedbackWindow{}
			return
		}
	}
	// Measure [start, now). A burst split across several callbacks at
	// one instant belongs to a single window, even on the boundary.
	if w.start.IsZero() {
		w.start = now
	} else if elapsed := now.Sub(w.start); elapsed >= 30*time.Second && w.batches >= int64(8*p.width) {
		p.groupRecovery = false
		current := w.performance(elapsed)
		goal := float64(p.feedbackTarget)
		// Leave room for discrete batches at the token bucket ceiling only.
		if p.feedbackTarget == p.req.Remaining.RowsPerSec {
			goal *= 0.97
		}
		next, reason := f.decide(p.width, p.widthLimit(), current, goal)
		p.reportFeedback(w, now, obFeedbackEvent{next: next, reason: reason, complete: true})
		if next != p.width {
			p.width = next
			f.window = nil
			return
		}
		*w = obFeedbackWindow{start: now}
	}
	first := true
	for _, t := range prefix {
		if t.effect != Committed {
			continue
		}
		d := t.deleteDiag.Elapsed
		if first {
			w.receipts++
			first = false
		}
		if w.batches == 0 || t.permitFirst != w.lastPermit {
			w.lastPermit = t.permitFirst
			w.permits++
		}
		w.activeSum += int64(t.deleteActive)
		w.activePeak = max(w.activePeak, int64(t.deleteActive))
		w.batches++
		w.rows += t.n
		w.total += d
		bin := (min(max(d, 0), obSlowDelete) + obLatencyBin - 1) / obLatencyBin
		w.latency[bin]++
	}
}

func (m obPerformance) slowerThan(base obPerformance) bool {
	// Ignore small absolute differences and histogram rounding.
	return m.mean-base.mean >= max(base.mean/10, obLatencyBin) ||
		m.p95-base.p95 >= max(base.p95/5, 2*obLatencyBin)
}

func (f *obFeedback) backOff(width int) int {
	*f = obFeedback{cooldown: 2}
	return width - 1
}

func (f *obFeedback) decide(width, limit int, current obPerformance, goal float64) (int, string) {
	previous, confirming := f.probe, f.confirming
	f.probe, f.confirming = obPerformance{}, false
	cooling := f.cooldown > 0
	if cooling {
		f.cooldown--
	}
	if current.rate >= goal {
		f.held = current
		f.missed, f.degraded = false, false
		return width, "target"
	}
	if cooling {
		return width, "cooldown"
	}

	// Preserve the original reference for exactly one more clean window
	// when a small gain could be discrete-batch noise. A cost increase,
	// loss or high tail never gets this relaxation.
	probeReason := "probe"
	if previous.rate > 0 {
		slower := current.slowerThan(previous)
		switch {
		case slower && current.rate < previous.rate*1.05:
			return f.backOff(width), "probe_latency"
		case current.rate < previous.rate*1.03:
			if current.rate < previous.rate*1.015 || current.p95 >= obSlowDelete/2 {
				return f.backOff(width), "probe_insufficient"
			}
			if !confirming {
				f.probe, f.confirming = previous, true
				return width, "confirm_gain"
			}
			probeReason = "confirmed_gain"
		default:
			probeReason = "probe_gain"
		}
	}

	// After reaching the goal, distinguish a transient miss from a
	// sustained loss accompanied by DELETE pressure.
	if f.held.rate > 0 && current.rate < f.held.rate*0.95 && current.slowerThan(f.held) {
		if f.degraded && width > 4 {
			return f.backOff(width), "sustained_pressure"
		}
		f.missed, f.degraded = false, true
		return width, "pressure"
	}
	f.degraded = false
	if width >= limit || current.rate == 0 || current.p95 >= obSlowDelete*4/5 {
		if f.held.rate == 0 || (current.rate >= f.held.rate && current.mean <= f.held.mean && current.p95 <= f.held.p95) {
			f.held = current
		}
		f.missed = false
		if current.rate == 0 {
			return width, "no_progress"
		}
		if current.p95 >= obSlowDelete*4/5 {
			return width, "high_p95"
		}
		return width, "ceiling"
	}
	if f.held.rate > 0 && !f.missed {
		f.missed = true
		return width, "first_miss"
	}
	*f = obFeedback{probe: current}
	return width + 1, probeReason
}
