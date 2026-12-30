package periodic

import (
	"database/sql"
	"strconv"
	"testing"
	"time"
)

func TestOBFeedbackRetryProbe(t *testing.T) {
	const ms = time.Millisecond
	for _, width := range []int{4, 5} {
		for _, mode := range []string{"retry", "failed_mean", "opposed", "retention", "recheck", "busy", "unknown", "throttle", "limit", "tail", "mean", "low", "flat", "failed_hot", "failed_low", "failed_busy", "failed_throttled", "hit", "confirm", "headroom"} {
			t.Run(strconv.Itoa(width)+"/"+mode, func(t *testing.T) {
				w := &obFeedbackWindow{batches: 100, activeSum: int64(width+1) * 60}
				failed := obPerformance{3532, 794 * ms, 1150 * ms}
				base := obPerformance{4089, 426 * ms, 600 * ms}
				m := obPerformance{3570, 535 * ms, 925 * ms}
				limit := 8
				cool := &obFeedbackWindow{batches: 100, activeSum: 60 * int64(width)}
				switch mode {
				case "busy":
					cool.activeSum++
				case "unknown":
					cool.activeSum = 0
				case "throttle":
					cool.stages.throttle = 1
				case "limit":
					limit = width
				case "tail":
					m.p95 = 1125 * ms
				case "mean":
					m.mean = obSlowDelete / 4
				case "low":
					m.rate--
				case "flat":
					failed = m
				case "failed_mean":
					failed.mean = obSlowDelete / 2
				case "opposed":
					failed.p95 = 750 * ms
				case "retention":
					failed.rate = 4000
				case "failed_hot":
					failed.p95 = obProbeTailLimit
				case "failed_low":
					failed.rate = 3359
				case "failed_busy":
					w.activeSum = 100 * int64(width+1)
				case "failed_throttled":
					w.stages.throttle = 1
				case "hit":
					m.rate = 4200
				case "headroom":
					base.rate = 4300
				}
				f := obFeedback{window: w, probe: base, confirming: mode == "confirm"}
				if mode == "recheck" {
					f.pressure = obLatencyHold
				}
				if n, why := f.decide(width+1, 8, failed, 4200); n != width || f.cooldown != 2 {
					t.Fatal(n, why)
				}
				f.window = cool
				n, why := f.decide(width, limit, m, 4200)
				if mode == "hit" {
					if n != width || why != "target" {
						t.Fatal(n, why)
					}
					m.rate = 3700
					n, why = f.decide(width, limit, m, 4200)
				}
				if mode != "retry" {
					if n != width || why != "cooldown" {
						t.Fatal(n, why)
					}
					return
				}
				if n != width+1 || why != "retry_probe" || f.probe != m || f.cooldown != 0 {
					t.Fatal(n, why)
				}
				// Failing again must not rearm early admission.
				f.window = w
				failed.rate = 3360
				if n, why = f.decide(width+1, 8, failed, 4200); n != width || why != "probe_latency" {
					t.Fatal(n, why)
				}
				f.window = cool
				for i := 0; i < 2; i++ {
					if n, why = f.decide(width, 8, m, 4200); n != width || why != "cooldown" {
						t.Fatal(i, n, why)
					}
				}
			})
		}
	}
}

func TestOBFeedbackRetrySixFlatGain(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"hit", "repeat", "loss", "low", "busy", "throttle", "mean", "tail", "confirm"} {
		t.Run(mode, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 100, activeSum: 332}
			base := obPerformance{3722, 611 * ms, 975 * ms}
			m := obPerformance{3747, 681 * ms, 1050 * ms}
			switch mode {
			case "loss":
				m.rate = base.rate - 1
			case "low":
				base.rate = 3569
				m.rate = 3570
			case "busy":
				w.activeSum = 451
			case "throttle":
				w.stages.throttle = 1
			case "mean":
				m.mean = 750 * ms
			case "tail":
				m.p95 = 1125 * ms
			}
			f := obFeedback{probe: base, window: w, confirming: mode == "confirm"}
			n, why := f.decide(6, 8, m, 4200)
			if mode == "hit" || mode == "repeat" {
				if n != 6 || why != "probe_hold_latency" || f.probe != base {
					t.Fatal(n, why)
				}
				if mode == "hit" {
					m.rate = 4200
					if n, why = f.decide(6, 8, m, 4200); n != 6 || why != "target" {
						t.Fatal(n, why)
					}
					return
				}
				n, why = f.decide(6, 8, m, 4200)
			}
			if n != 5 || why != "probe_latency" || f.cooldown != 2 {
				t.Fatal(n, why)
			}
		})
	}
}
func TestOBFeedbackRetrySecondWindow(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"rebound", "flat", "hot", "throttle", "unknown", "cost", "loss"} {
		t.Run(mode, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 100, activeSum: 260}
			f := obFeedback{window: w, probe: obPerformance{3611, 523 * ms, 1200 * ms}}
			if n, why := f.decide(6, 8, obPerformance{3516, 828 * ms, 1300 * ms}, 4200); n != 5 || why != "probe_latency" {
				t.Fatal(n, why)
			}
			f.window = w
			first := obPerformance{3209, 659 * ms, 1225 * ms}
			m := obPerformance{3797, 495 * ms, 1100 * ms}
			switch mode {
			case "flat":
				first.rate = 3700
			case "hot":
				first.mean = obSlowDelete / 2
			case "throttle":
				w.stages.throttle = 1
			case "unknown":
				first.rate = 0
			case "cost":
				first.p95 = 800 * ms
			case "loss":
				f.failedProbe.rate = 4000
				m.rate = 3599
			}
			if n, why := f.decide(5, 8, first, 4200); n != 5 || why != "cooldown" {
				t.Fatal(n, why)
			}
			w.stages.throttle = 0
			n, why := f.decide(5, 8, m, 4200)
			if mode == "rebound" {
				if n != 6 || why != "retry_probe" || f.probe != m {
					t.Fatal(n, why)
				}
			} else if n != 5 || why != "cooldown" || f.failedProbe.rate != 0 {
				t.Fatal(n, why)
			}
		})
	}
}

func TestOBFeedbackRetryEarlyFive(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"healthy", "target", "retry", "no_climb", "relative", "throttle", "busy", "gain", "mean", "tail", "cap", "rate"} {
		t.Run(mode, func(t *testing.T) {
			r := &obRun{conns: make([]*sql.Conn, 8), adaptive: true, feedbackTarget: 4200}
			r.req.Remaining.RowsPerSec = 5000
			p := obPipeline{obRun: r, width: 5, feedback: obFeedback{probe: obPerformance{3400, 540 * ms, 1100 * ms}, fromFour: true}}
			w := &obFeedbackWindow{batches: 60, activeSum: 160, rows: 57000, total: 60 * 500 * ms}
			w.latency[40] = 60
			switch mode {
			case "target":
				w.rows = 63000
			case "retry":
				p.feedback.retrying = true
			case "relative":
				p.feedback.probe.mean = 400 * ms
			case "no_climb":
				p.feedback.fromFour = false
			case "throttle":
				w.stages.throttle = 1
			case "busy":
				w.activeSum = 226
			case "gain":
				p.feedback.probe.rate = 3500
			case "mean":
				w.total = 60 * obSlowDelete / 4
			case "tail":
				w.latency[40] = 0
				w.latency[45] = 60
			case "cap":
				r.conns = r.conns[:5]
			case "rate":
				r.req.Remaining.RowsPerSec = 4200
			}
			if got := p.feedbackDue(w, 15*time.Second); got != (mode == "healthy") {
				t.Fatal("early", got)
			}
			if p.feedbackDue(w, 20*time.Second) || !p.feedbackDue(w, 30*time.Second) {
				t.Fatal("window")
			}
		})
	}
}
