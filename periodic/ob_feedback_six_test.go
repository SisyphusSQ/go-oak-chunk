package periodic

import (
	"testing"
	"time"
)

func TestOBFeedbackSixNearMiss(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"hold", "rebound", "third", "first_low", "first_busy", "first_throttle", "first_slow", "first_tail", "first_nil", "second_nil", "drop", "low", "mean", "tail", "busy", "throttle", "unknown", "unproven"} {
		t.Run(mode, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 100, activeSum: 279}
			f := obFeedback{window: w}
			peak := obPerformance{4882, 358 * ms, 450 * ms}
			dip := obPerformance{4168, 525 * ms, 1000 * ms}
			now := obPerformance{3766, 669 * ms, 1025 * ms}
			switch mode {
			case "first_low":
				dip.rate = 3989
			case "first_busy":
				w.activeSum = 451
			case "first_throttle":
				w.stages.throttle = ms
			case "first_tail":
				dip.p95 = 1125 * ms
			case "first_nil":
				f.window = nil
			case "first_slow":
				dip.mean = 750 * ms
			case "drop":
				dip.rate = 4199
			case "low":
				dip.rate = 4050
				now.rate = 3695
			case "unproven":
				peak.rate = 4199
				dip.rate = 3900
			}
			f.decide(6, 6, peak, 4200)
			if n, why := f.decide(6, 6, dip, 4200); n != 6 || why != "pressure" {
				t.Fatal(n, why)
			}
			f.window = w
			w.activeSum, w.stages.throttle = 301, 0
			switch mode {
			case "second_nil":
				f.window = nil
			case "mean":
				now.mean = 750 * ms
			case "tail":
				now.p95 = 1125 * ms
			case "busy":
				w.activeSum = 451
			case "throttle":
				w.stages.throttle = ms
			case "unknown":
				now.mean = 0
			}
			n, why := f.decide(6, 8, now, 4200)
			switch mode {
			case "hold", "rebound", "third":
				if n != 6 || why != "hold_latency" || f.held != peak {
					t.Fatal(n, why, f.held)
				}
				if mode == "hold" {
					return
				}
				if mode == "rebound" {
					if n, why = f.decide(6, 8, peak, 4200); n != 6 || why != "target" || f.pressure != obNoPressure || f.recent.rate != 0 {
						t.Fatal(n, why, f)
					}
					return
				}
				n, why = f.decide(6, 8, dip, 4200)
			}
			if n != 5 || why != "sustained_pressure" || f.cooldown != 2 {
				t.Fatal(n, why)
			}
		})
	}
}

func TestOBFeedbackFourSpareRecovery(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"clean", "boundary", "loss", "busy", "mean", "tail", "limit", "throttle", "unknown", "unproven", "second"} {
		t.Run(mode, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 100, activeSum: 186}
			f := obFeedback{window: w, cooldown: 2, recoverFive: true}
			m := obPerformance{3749, 373 * ms, 700 * ms}
			limit := 8
			switch mode {
			case "boundary":
				w.activeSum = 200
				m.rate = 3570
			case "loss":
				m.rate = 3569
			case "busy":
				w.activeSum = 201
			case "mean":
				m.mean = 450 * ms
			case "tail":
				m.p95 = 825 * ms
			case "limit":
				limit = 4
			case "throttle":
				w.stages.throttle = ms
			case "unknown":
				w.activeSum = 0
			case "unproven":
				f.recoverFive = false
			case "second":
				f.cooldown = 1
			}
			n, why := f.decide(4, limit, m, 4200)
			if mode == "clean" || mode == "boundary" {
				if n != 5 || why != "recover_probe" || f.probe != m || f.recoverFive {
					t.Fatal(n, why)
				}
				if n, why = f.decide(5, 8, obPerformance{3450, 450 * ms, 875 * ms}, 4200); n != 4 || why != "probe_latency" || f.recoverFive {
					t.Fatal(n, why)
				}
				f.window = w
				n, why = f.decide(4, 8, m, 4200)
			}
			if n != 4 || why != "cooldown" {
				t.Fatal(n, why)
			}
		})
	}
}

func TestOBFeedbackSixProbeRecheck(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"recover", "once", "small_gain", "existing", "loss", "baseline", "headroom", "busy", "throttle", "mean", "tail", "confirming", "no_cost_rise"} {
		t.Run(mode, func(t *testing.T) {
			base := obPerformance{4100, 370 * ms, 575 * ms}
			m := obPerformance{3895, 658 * ms, 975 * ms}
			w := &obFeedbackWindow{batches: 100, activeSum: 316}
			switch mode {
			case "loss":
				m.rate--
			case "existing":
				m.rate = 4182
			case "baseline":
				base.rate = 3989
			case "headroom":
				base.rate = 4200
				m.rate = 4050
			case "busy":
				w.activeSum = 451
			case "throttle":
				w.stages.throttle = ms
			case "mean":
				m.mean = 750 * ms
			case "tail":
				m.p95 = 1125 * ms
			case "no_cost_rise":
				m.mean, m.p95 = base.mean, base.p95
			}
			f := obFeedback{window: w, probe: base, confirming: mode == "confirming"}
			n, why := f.decide(6, 8, m, 4200)
			if mode == "existing" {
				if n != 6 || why != "probe_recheck" || f.probe != base {
					t.Fatal(n, why)
				}
				return
			}
			if mode == "recover" || mode == "once" || mode == "small_gain" {
				if n != 6 || why != "probe_hold_latency" || f.probe != base || f.pressure != obLatencyHold {
					t.Fatal(n, why, f)
				}
				if mode == "recover" {
					m.rate = 4200
					if n, why = f.decide(6, 8, m, 4200); n != 6 || why != "target" || f.pressure != obNoPressure || f.probe.rate != 0 {
						t.Fatal(n, why, f)
					}
					return
				}
				if mode == "small_gain" {
					m = base
					m.rate = 4182
				}
				n, why = f.decide(6, 8, m, 4200)
				if mode == "small_gain" && why != "probe_insufficient" {
					t.Fatal(n, why)
				}
			}
			if n != 5 || f.cooldown != 2 {
				t.Fatal(n, why)
			}
		})
	}
}

func TestOBFeedbackSixDeferRefill(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"settle", "gap", "failed", "cheap", "slow", "no_sample", "busy", "throttle", "cooldown", "pressure", "recovery", "five", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now()
			w := &obFeedbackWindow{batches: 100, activeSum: 300}
			w.stages.candidate = 30 * ms * 100
			p := obPipeline{obRun: &obRun{feedbackTarget: 4200, eventReception: true}, width: 6, feedback: obFeedback{window: w}, issued: []*obTurn{{finished: now}}}
			p.lastReceipts[1] = obIOInterval{now.Add(-120 * ms), now}
			switch mode {
			case "gap":
				p.issued = []*obTurn{{}, {finished: now}}
			case "failed":
				p.issued[0].err = ErrReceipt
			case "cheap":
				p.lastReceipts[1].start = now.Add(-95 * ms)
				w.stages.candidate = 20 * ms * 100
			case "slow":
				w.stages.candidate += 100 * time.Nanosecond
			case "no_sample":
				p.feedback.window = nil
			case "busy":
				w.activeSum = 451
			case "throttle":
				w.stages.throttle = ms
			case "cooldown":
				p.feedback.cooldown = 1
			case "pressure":
				p.feedback.pressure = obFirstPressure
			case "recovery":
				p.groupRecovery = true
			case "five":
				p.width = 5
			case "legacy":
				p.feedbackTarget = 0
			}
			if p.deferRefill() != (mode == "settle") {
				t.Fatal("incorrect refill order")
			}
		})
	}
}
