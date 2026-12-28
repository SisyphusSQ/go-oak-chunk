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
	window      *obFeedbackWindow
	probe       obPerformance
	confirming  bool
	cooldown    int
	held        obPerformance
	missed      bool
	costlyEight bool
	heldSeven   bool
	pressure    obFeedbackPressure
	recent      obPerformance // previous eligible window at the same width
	fromFour    bool          // allow a single above-goal probe on this visit to five
	failedProbe obPerformance // soft miss preserved for at most two windows
	retrying    bool          // a recovery probe cannot earn another early retry
	recoverFive bool          // only after sustained pressure at a proven five
}

type obFeedbackPressure uint8

const (
	obNoPressure obFeedbackPressure = iota
	obFirstPressure
	obLatencyHold
	obSteadyHold
)

type obPerformance struct {
	rate      float64
	mean, p95 time.Duration
}

const (
	obSlowDelete     = 2250 * time.Millisecond
	obProbeTailLimit = 1650 * time.Millisecond
	obLatencyBin     = 25 * time.Millisecond
	obHoldFraction   = 0.90
)

type obFeedbackWindow struct {
	startupChecked, startupProbe  bool
	slowFirst                     int64
	earlyChecked                  bool
	stages                        obStageTotals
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
	return obPerformance{rate: float64(w.rows) / elapsed.Seconds(), mean: w.total / time.Duration(w.batches), p95: w.deleteP95()}
}
func (w *obFeedbackWindow) deleteP95() time.Duration {
	rank := w.batches - w.batches/20
	for i, n := range w.latency {
		rank -= n
		if rank <= 0 {
			return time.Duration(i) * obLatencyBin
		}
	}
	return 0
}

// A low start count can reflect time spent outside DELETE. Require real
// samples and avoid treating rate-limited work as idle writer capacity.
func (w *obFeedbackWindow) hasHeadroom(width int) bool {
	return w != nil && w.batches > 0 && w.activeSum > 0 &&
		4*w.activeSum <= 3*int64(width)*w.batches && w.stages.throttle == 0
}

// A productive 5 -> 6 step can test seven even just above a soft
// target. Use the tighter confirmation tail bound in this band.
// Never chase a token bucket ceiling or extend this to eight.
func (p *obPipeline) canProbeSeven(w *obFeedbackWindow, m obPerformance) bool {
	f := &p.feedback
	goal := float64(p.feedbackTarget)
	return p.width == 6 && p.widthLimit() >= 7 && !p.groupRecovery &&
		f.probe.rate > 0 && f.probe.rate < goal && !f.confirming && f.cooldown == 0 && f.pressure == obNoPressure &&
		w.hasHeadroom(6) && m.cleanGain(f.probe) && m.p95 < obSlowDelete/2 &&
		m.rate < 1.10*goal && m.rate < float64(p.req.Remaining.RowsPerSec) &&
		p.feedbackTarget < p.req.Remaining.RowsPerSec
}

// A full, unthrottled window with low DELETE occupancy and latency.
// Keep the low-width thresholds stricter than those used at six and above.
func (w *obFeedbackWindow) lowLoad(width int, m obPerformance) bool {
	return w.hasHeadroom(width) && m.mean > 0 && m.mean < obSlowDelete/4 &&
		m.p95 > 0 && m.p95 < obSlowDelete/2
}

// Only consecutive target hits on the way up from four can spend a
// headroom probe. A failed six returns to five without rearming it.
func (p *obPipeline) nearFive(m obPerformance) bool {
	f := &p.feedback
	goal := float64(p.feedbackTarget)
	return p.width == 5 && f.fromFour && p.widthLimit() >= 6 && !p.groupRecovery &&
		f.pressure == obNoPressure && f.cooldown == 0 && !f.confirming && f.probe.rate == 0 &&
		m.rate >= goal && m.rate < goal*1.10 && m.rate < float64(p.req.Remaining.RowsPerSec) &&
		f.window.lowLoad(5, m)
}

func (m obPerformance) cleanGain(previous obPerformance) bool {
	return m.rate >= 1.10*previous.rate && m.mean < obSlowDelete/2 &&
		m.p95 < obProbeTailLimit && !m.slowerThan(previous)
}

// The first page has no cursor. On a large partition set its scan can
// dominate entire waves. Try one earlier step at four and, only after
// a measured gain, one at five. Never count a single long outlier.
func (p *obPipeline) startupDue(w *obFeedbackWindow, elapsed time.Duration) bool {
	f := &p.feedback
	if !p.startup || p.feedbackTarget <= 0 || w.startupChecked || p.width < 4 || p.width > 5 ||
		p.width >= p.widthLimit() || elapsed < 10*time.Second || w.batches < int64(3*p.width) {
		return false
	}
	w.startupChecked = true
	if p.groupRecovery || f.cooldown != 0 || f.pressure != obNoPressure || f.confirming || f.retrying ||
		len(p.parts) < p.width || w.slowFirst*4 < w.batches*3 || !w.hasHeadroom(p.width) ||
		5*w.activeSum > 3*int64(p.width)*w.batches {
		return false
	}
	// Don't grow on the last cold pages or on a resumed cursor.
	for _, part := range p.parts[:p.width] {
		if _, ok := p.out.Cursors[part]; ok {
			return false
		}
	}
	m := w.performance(elapsed)
	if m.rate <= 0 || m.rate >= 0.6*float64(p.feedbackTarget) || m.mean <= 0 || m.mean >= obSlowDelete/2 ||
		m.p95 <= 0 || m.p95 >= obProbeTailLimit || w.stages.candidate/time.Duration(w.batches) < max(1500*time.Millisecond, 2*m.mean) {
		return false
	}
	return (p.width == 4 && f.probe.rate == 0) || (p.width == 5 && f.fromFour && f.probe.rate > 0 && m.cleanGain(f.probe))
}

// Outside startup, only shorten a productive upward probe, never a baseline,
// confirmation, hold or cooldown. Check once, not after each lucky burst.
func (p *obPipeline) feedbackDue(w *obFeedbackWindow, elapsed time.Duration) bool {
	if p.startupDue(w, elapsed) {
		w.startupProbe = true
		return true
	}
	if w.batches < int64(8*p.width) {
		return false
	}
	if elapsed >= 30*time.Second {
		return true
	}
	f := &p.feedback
	if elapsed < 15*time.Second || w.earlyChecked || p.width >= 7 || p.width >= p.widthLimit() ||
		p.groupRecovery || f.probe.rate <= 0 || f.retrying || f.confirming || f.cooldown > 0 || f.pressure != obNoPressure {
		return false
	}
	w.earlyChecked = true
	if !w.hasHeadroom(p.width) {
		return false
	}
	m := w.performance(elapsed)
	if m.rate >= float64(p.feedbackTarget)*obHoldFraction {
		// A clean climb from four can also try six near (but below)
		// the goal. Exclude targets at the token bucket ceiling.
		if p.width == 5 && f.fromFour && p.feedbackTarget < p.req.Remaining.RowsPerSec {
			return m.rate < float64(p.feedbackTarget) && w.lowLoad(5, m) && m.cleanGain(f.probe)
		}
		return p.canProbeSeven(w, m)
	}
	return m.cleanGain(f.probe)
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
	} else if elapsed := now.Sub(w.start); p.feedbackDue(w, elapsed) {
		current := w.performance(elapsed)
		goal := float64(p.feedbackTarget)
		// Leave room for discrete batches at the token bucket ceiling only.
		if p.feedbackTarget == p.req.Remaining.RowsPerSec {
			goal *= 0.97
		}
		var next int
		var reason string
		near := p.nearFive(current)
		if near && f.recent.rate >= goal && !current.slowerThan(f.recent) {
			*f = obFeedback{probe: current}
			next, reason = 6, "probe_headroom"
		} else if current.rate >= goal && p.canProbeSeven(w, current) {
			*f = obFeedback{probe: current}
			next, reason = 7, "probe_headroom"
		} else {
			next, reason = f.decide(p.width, p.widthLimit(), current, goal)
			if near && reason == "target" {
				f.recent = current
			}
			if p.width == 4 && next == 5 {
				f.fromFour = true
			}
		}
		p.startup = w.startupProbe && p.width == 4 && next == 5
		if w.startupProbe && next > p.width {
			reason = "probe_candidate"
		}
		p.groupRecovery = false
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
		w.stages.add(t)
		if t.firstPage && t.candidate >= time.Second && t.limit > 0 && t.limit == p.req.Remaining.BatchSize && len(t.page) == t.limit {
			w.slowFirst++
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

// Allow one more clean window only in the top two slots of the eight-writer
// policy. Keep headroom for both typical and tail latency. Hard reductions
// bypass decide and clear all feedback, including this hold.
func (m obPerformance) canHoldLatency(width int, goal float64) bool {
	return width >= 7 && m.rate >= goal*obHoldFraction &&
		m.mean < obSlowDelete/2 && m.p95 < obSlowDelete*4/5
}

// Tighter latency limits for a six-slot probe or near miss.
func (w *obFeedbackWindow) moderateSix(m obPerformance) bool {
	return w.hasHeadroom(6) && m.mean > 0 && m.mean < obSlowDelete/3 &&
		m.p95 > 0 && m.p95 < obSlowDelete/2
}

// Six only gets this grace after a target hit, never on an unproven
// probe. Require spare DELETE capacity and the tighter probe tail bound.
func (f *obFeedback) holdDegradation(width int, recent, m obPerformance, goal float64) bool {
	if width == 6 {
		if m.rate >= goal*obHoldFraction {
			return f.spareCapacity(width, m, goal)
		}
		// Only a first dip at or above 95% qualified for recent.
		return recent.rate > 0 && m.rate >= max(goal*0.88, recent.rate*obHoldFraction) &&
			f.window.moderateSix(m)
	}
	return m.canHoldLatency(width, goal)
}

// Apply the same low-utilization test to both failed probes. Reducing
// latency at equal throughput must not cost a window of confirmation.
func (f *obFeedback) recheckReason(width int, previous, current obPerformance, goal float64, slower bool) string {
	if current.rate < previous.rate*0.95 {
		return ""
	}
	nearGoal := min(previous.rate, current.rate) >= goal*obHoldFraction
	if slower && nearGoal && current.canHoldLatency(width, goal) {
		return "probe_hold_latency"
	}
	if width < 6 || !f.window.hasHeadroom(width) {
		return ""
	}
	if nearGoal && current.canHoldLatency(width, goal) {
		return "probe_recheck"
	}
	if (current.rate >= previous.rate*1.015 || (width >= 7 && nearGoal)) &&
		current.mean < 1200*time.Millisecond && current.p95 < obProbeTailLimit {
		return "probe_recheck"
	}
	// Preserve probe_recheck for existing gains. A near-target five
	// can also tolerate one costly six-slot sample with little gain.
	// Further from target require no throughput loss at all.
	if width == 6 && slower && previous.rate < goal && f.window.moderateSix(current) &&
		(previous.rate >= goal*0.95 || (previous.rate >= goal*0.85 && current.rate >= previous.rate)) {
		return "probe_hold_latency"
	}
	return ""
}

func (m obPerformance) retrySample() bool {
	return m.rate > 0 && m.mean > 0 && m.mean < obSlowDelete/2 && m.p95 > 0 && m.p95 < obProbeTailLimit
}

// Remember a single, unthrottled soft miss. Confirmation failures,
// expensive tails and repeated retries take the full cooldown.
func (f *obFeedback) failedStep(width int, current obPerformance, goal float64, eligible bool) int {
	retry := eligible && !f.retrying && (width == 5 || width == 6) &&
		f.window.hasHeadroom(width) && current.rate >= goal*0.80 && current.retrySample()
	next := f.backOff(width)
	if retry {
		f.failedProbe = current
	}
	return next
}

func (f *obFeedback) holdTarget(width int, current obPerformance) (int, string) {
	f.retrying = false
	f.held = current
	f.missed = false
	return width, "target"
}

// Compare adjacent full windows, independently of the (possibly bursty)
// target reference. Missing utilization or a rate wait invalidates the pair.
func (f *obFeedback) spareCapacity(width int, m obPerformance, goal float64) bool {
	return width >= 6 && f.window.hasHeadroom(width) && m.rate >= goal*obHoldFraction &&
		m.mean > 0 && m.mean < obSlowDelete/2 && m.p95 > 0 && m.p95 < obProbeTailLimit
}

func (f *obFeedback) decide(width, limit int, current obPerformance, goal float64) (int, string) {
	heldSeven := f.heldSeven
	f.heldSeven = false
	// At the ceiling, a consistently expensive first sample is a poor
	// relative baseline. Require two adjacent, unthrottled misses with
	// both high mean and high tail latency. Never defer a failed probe.
	costly := current.rate > 0 && current.rate < goal*obHoldFraction &&
		current.mean >= obSlowDelete/2 && current.p95 >= obProbeTailLimit &&
		f.window != nil && f.window.stages.throttle == 0
	if width == 8 && costly && f.costlyEight {
		return f.backOff(width), "ceiling_latency"
	}
	f.costlyEight = width == 8 && costly
	pressure, recent := f.pressure, f.recent
	f.pressure, f.recent = obNoPressure, obPerformance{}
	previous, confirming := f.probe, f.confirming
	f.probe, f.confirming = obPerformance{}, false
	failed := f.failedProbe
	f.failedProbe = obPerformance{}
	cooling := f.cooldown > 0
	if cooling {
		f.cooldown--
	}
	// Both headroom probes must beat their original target hit, even
	// through a recheck. Never chain one above-goal probe into another.
	headroomProbe := (width == 6 || width == 7) && previous.rate >= goal && previous.rate > 0
	if headroomProbe && (current.mean >= obSlowDelete/2 || current.p95 >= obSlowDelete*4/5) {
		return f.backOff(width), "probe_latency"
	}
	if current.rate >= goal && !headroomProbe {
		return f.holdTarget(width, current)
	}
	if cooling {
		// Require a real cost improvement over the failed step, with idle
		// slots at dispatch. The new lower-width sample becomes the baseline.
		if failed.rate > 0 && width < limit && f.window.hasHeadroom(width) {
			// A second-window retry also needs a clear rebound from the first.
			if current.rate >= max(goal*0.85, failed.rate*obHoldFraction) && f.window.lowLoad(width, current) &&
				5*f.window.activeSum <= 3*int64(width)*f.window.batches &&
				failed.slowerThan(current) && !current.slowerThan(failed) &&
				(f.cooldown == 1 || (recent.rate > 0 && current.rate >= 1.03*recent.rate && !current.slowerThan(recent))) {
				*f = obFeedback{probe: current, retrying: true}
				return width + 1, "retry_probe"
			}
			if f.cooldown == 1 && current.retrySample() {
				f.failedProbe, f.recent = failed, current
			}
		}
		// A healthy first window can recover immediately. A weaker first
		// sample must be followed by a clear gain without a cost increase.
		if width == 4 && limit > 4 && f.recoverFive && f.window.lowLoad(4, current) {
			// Below 90%, retry only when at most half the slots are
			// active at dispatch and both latency measures are low.
			spare := current.rate >= goal*0.85 && f.window.activeSum <= 2*f.window.batches &&
				current.mean < obSlowDelete/5 && current.p95 < obProbeTailLimit/2
			if (f.cooldown == 1 && (current.rate >= goal*obHoldFraction || spare)) ||
				(f.cooldown == 0 && recent.rate > 0 && current.rate >= goal*0.85 && current.rate >= 1.03*recent.rate && !current.slowerThan(recent)) {
				*f = obFeedback{probe: current, retrying: true}
				return 5, "recover_probe"
			}
			if f.cooldown == 1 {
				f.recent = current
			}
		}
		// At six or seven, require two clean cooldown windows. The
		// next slot still has to beat this reference under normal probe rules.
		if width < limit && f.spareCapacity(width, current, goal) {
			if f.cooldown == 0 && recent.rate > 0 && current.rate >= 1.03*recent.rate && !current.slowerThan(recent) {
				*f = obFeedback{probe: current}
				return width + 1, "recover_probe"
			}
			if f.cooldown > 0 {
				f.recent = current
			}
		}
		return width, "cooldown"
	}

	// A probe can get one follow-up window: either to verify a small
	// gain or to recheck latency. Never chain these two allowances.
	probeReason := "probe"
	if previous.rate > 0 {
		slower := current.slowerThan(previous)
		failure := ""
		switch {
		case slower && current.rate < previous.rate*1.05:
			failure = "probe_latency"
		case current.rate < previous.rate*1.03:
			if pressure == obLatencyHold || current.rate < previous.rate*1.015 || current.p95 >= obSlowDelete/2 {
				failure = "probe_insufficient"
			} else if !confirming {
				f.probe, f.confirming = previous, true
				return width, "confirm_gain"
			} else {
				probeReason = "confirmed_gain"
			}
		default:
			probeReason = "probe_gain"
		}
		if failure != "" {
			if !confirming && pressure != obLatencyHold {
				if reason := f.recheckReason(width, previous, current, goal, slower); reason != "" {
					f.probe, f.pressure = previous, obLatencyHold
					return width, reason
				}
			}
			eligible := previous.rate < goal && !confirming && pressure == obNoPressure
			return f.failedStep(width, current, goal, eligible), failure
		}
		if headroomProbe {
			// A gain over an above-goal reference already clears the goal.
			return f.holdTarget(width, current)
		}
	}

	// After reaching the goal, distinguish a transient miss from a
	// sustained loss accompanied by DELETE pressure.
	if f.held.rate > 0 && current.rate < f.held.rate*0.95 && current.slowerThan(f.held) {
		if pressure != obNoPressure && width > 4 {
			// A single exceptional target hit can overstate the loss.
			// Keep that baseline and bound both holds.
			// At five, only a rebound from a measured dip merits one
			// extra window. A flat or worsening pair still steps down.
			if width == 5 && pressure == obFirstPressure && f.held.rate >= goal &&
				recent.rate > 0 && current.rate >= max(goal*obHoldFraction, 1.03*recent.rate) &&
				!current.slowerThan(recent) && f.window.lowLoad(5, current) {
				f.pressure = obLatencyHold
				return width, "hold_latency"
			}
			if pressure == obFirstPressure && f.held.rate >= goal && f.holdDegradation(width, recent, current, goal) {
				f.pressure = obLatencyHold
				if width >= 7 && current.rate >= goal*0.95 && f.spareCapacity(width, current, goal) {
					f.recent = current
				}
				return width, "hold_latency"
			}
			// A short plateau near target can still look slow relative to one
			// exceptional peak. Allow exactly one extra window, never on a probe.
			if pressure == obLatencyHold && width >= 7 && recent.rate > 0 &&
				current.rate >= max(goal*0.95, recent.rate*0.98) && !current.slowerThan(recent) && f.spareCapacity(width, current, goal) {
				f.pressure = obSteadyHold
				return width, "hold_steady"
			}
			recoverFive := width == 5 && f.held.rate >= goal
			next := f.backOff(width)
			f.recoverFive = recoverFive
			return next, "sustained_pressure"
		}
		if (width == 5 && current.rate >= goal*0.85 && f.window.lowLoad(width, current)) ||
			(width == 6 && current.rate >= goal*0.95 && f.window.moderateSix(current)) {
			f.recent = current
		}
		f.missed, f.pressure = false, obFirstPressure
		return width, "pressure"
	}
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
	// Do not cycle up from seven under the same pressure that would
	// immediately send an accepted eight-slot probe back down.
	if width == 7 && costly {
		return width, "probe_blocked_latency"
	}
	// Give seven one full window to group fragmented permits before
	// trying eight. Never extend a target miss, recheck or confirmation.
	if width == 7 && !heldSeven && f.held.rate == 0 && !confirming && pressure == obNoPressure &&
		current.rate >= goal*0.85 && current.mean > 0 && current.mean < obSlowDelete/2 &&
		current.p95 > 0 && current.p95 < obProbeTailLimit && f.window.fragmented(width, false) {
		f.heldSeven = true
		return width, "hold_seven"
	}
	*f = obFeedback{probe: current}
	return width + 1, probeReason
}
