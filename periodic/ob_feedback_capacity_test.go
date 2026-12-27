//go:build go1.25

package periodic

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestOBFeedbackSevenCapacity(t *testing.T) {
	const ms = time.Millisecond
	for _, name := range []string{"gain", "baseline", "busy", "throttle", "cheap", "tail", "short", "ceiling", "loss", "target", "confirmed", "recheck", "held", "mean", "dense"} {
		t.Run(name, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 110, activeSum: 425, permits: 58}
			w.stages.beginWait = 165 * ms * 110
			f := obFeedback{window: w}
			m := obPerformance{3821, 901 * ms, 1450 * ms}
			next := 8
			switch name {
			case "gain":
				f.probe = obPerformance{3516, 870 * ms, 1300 * ms}
				next = 7
			case "baseline":
				m.rate = 3676
				next = 7
			case "confirmed", "recheck":
				f.probe = obPerformance{3516, 870 * ms, 1300 * ms}
				if name == "confirmed" {
					f.confirming = true
				} else {
					f.pressure = obLatencyHold
				}
			case "held":
				f.held = obPerformance{4200, 900 * ms, 1450 * ms}
				f.missed = true
			case "mean":
				m.mean = 1125 * ms
			case "dense":
				w.permits = 54
			case "busy":
				w.activeSum = 600
			case "throttle":
				w.stages.throttle = ms
			case "cheap":
				w.stages.beginWait = 0
			case "tail":
				m.p95 = 1650 * ms
			case "short":
				m.rate = 3500
			case "ceiling":
				next = 7
			case "loss":
				f.probe = obPerformance{4100, 800 * ms, 1300 * ms}
				next = 6
			case "target":
				m.rate = 4200
				next = 7
			}
			limit := 8
			if name == "ceiling" {
				limit = 7
			}
			n, why := f.decide(7, limit, m, 4200)
			hold := name == "gain" || name == "baseline"
			if n != next || (why == "hold_seven") != hold {
				t.Fatalf("%d %s", n, why)
			}
			if hold {
				if n, why = f.decide(7, limit, m, 4200); n != 8 || f.probe != m {
					t.Fatalf("unbounded hold %d %s", n, why)
				}
			}
		})
	}
}

func TestOBFeedbackCostlyCeiling(t *testing.T) {
	const ms = time.Millisecond
	slow := obPerformance{3626, 1250 * ms, 1775 * ms}
	for _, name := range []string{"repeat", "target", "mean", "tail", "rate", "throttle", "reset"} {
		t.Run(name, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 110, activeSum: 540}
			f := obFeedback{window: w}
			if n, _ := f.decide(8, 8, slow, 4200); n != 8 {
				t.Fatal("one window")
			}
			m := obPerformance{3611, 1217 * ms, 1775 * ms}
			switch name {
			case "target":
				m.rate = 4200
			case "mean":
				m.mean = 1124 * ms
			case "tail":
				m.p95 = 1625 * ms
			case "rate":
				m.rate = 3780
			case "throttle":
				w.stages.throttle = ms
			case "reset":
				f = obFeedback{window: w}
			}
			n, why := f.decide(8, 8, m, 4200)
			if name == "repeat" {
				if n != 7 || why != "ceiling_latency" || f != (obFeedback{cooldown: 2}) {
					t.Fatal(n, why)
				}
			} else if n != 8 {
				t.Fatal(n, why)
			}
		})
	}
}

func TestOBFeedbackCandidateAlignment(t *testing.T) {
	for _, tc := range []struct {
		name string
		want int
	}{{"reader", 34}, {"oldest", 25}, {"bound", 45}, {"slow", 25}, {"unmeasured", 25}, {"recovery", 0}, {"cheap", 10}, {"cost_cap", 40}, {"margin", 37}, {"pair", 45}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const ms = time.Millisecond
				r := adaptiveRunner(t, independentFixture(t, 8))
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				now := time.Now()
				p := &obPipeline{obRun: r, width: 7, running: 1, readCtx: t.Context(), events: make(chan *obTurn, 1), beforeBegin: []*obTurn{{beginReady: now}}}
				p.lastPermit = obIOInterval{now.Add(-190 * ms), now}
				p.lastReceipts[1] = obIOInterval{now.Add(-150 * ms), now}
				w := &obFeedbackWindow{batches: 100, activeSum: 395, permits: 55}
				w.stages.beginWait = 165 * ms * 100
				w.stages.candidate = 40 * ms * 100
				p.feedback.window = w
				switch tc.name {
				case "cost_cap":
					p.lastReceipts[1].start = now.Add(-120 * ms)
				case "margin":
					w.stages.candidate = 32 * ms * 100
				case "pair":
					p.beforeBegin = append(p.beforeBegin, &obTurn{beginReady: now})
				case "reader":
					go func() { time.Sleep(34 * ms); p.events <- &obTurn{obJob: obJob{phase: "await_begin"}} }()
				case "oldest":
					p.beforeBegin[0].beginReady = now.Add(-20 * ms)
				case "slow":
					w.stages.candidate = 150 * ms * 100
				case "unmeasured":
					w.stages.candidate = 0
				case "recovery":
					p.groupRecovery = true
				case "cheap":
					p.lastPermit.start = now.Add(-120 * ms)
				}
				p.groupBeforeBegin(t.Context())
				got := time.Since(now)
				if tc.name == "reader" && len(p.beforeBegin) != 2 {
					<-p.events // join a late reader even on failure
					t.Fatal("reader missed registration group")
				}
				if got != time.Duration(tc.want)*ms {
					t.Fatal(got)
				}
			})
		})
	}
}

// A below-goal hold must not manufacture a "target" reference. With a
// 5% dip and 10% latency rise the regular probe should still be available.
func TestOBFeedbackSevenDip(t *testing.T) {
	const ms = time.Millisecond
	w := &obFeedbackWindow{batches: 110, activeSum: 425, permits: 58}
	w.stages.beginWait = 165 * ms * 110
	f := obFeedback{window: w}
	if n, why := f.decide(7, 8, obPerformance{3800, 800 * ms, 1300 * ms}, 4200); n != 7 || why != "hold_seven" {
		t.Fatal(n, why)
	}
	dip := obPerformance{3600, 880 * ms, 1350 * ms}
	if n, why := f.decide(7, 8, dip, 4200); n != 8 || f.probe != dip {
		t.Fatal(n, why)
	}
}

func TestOBFeedbackHotSeven(t *testing.T) {
	const ms = time.Millisecond
	f := obFeedback{window: &obFeedbackWindow{batches: 100, activeSum: 410}}
	eight := obPerformance{3300, 1180 * ms, 1725 * ms}
	seven := obPerformance{3100, 1150 * ms, 1700 * ms}
	f.probe = seven
	for i := 0; i < 2; i++ {
		if n, why := f.decide(8, 8, eight, 4200); n != 8-i {
			t.Fatal(i, n, why)
		}
	}
	f.window = &obFeedbackWindow{batches: 100, activeSum: 410}
	for i := 0; i < 5; i++ {
		if n, why := f.decide(7, 8, seven, 4200); n != 7 || (i >= 2 && why != "probe_blocked_latency") {
			t.Fatal(i, n, why)
		}
	}
	seven.p95 = 1450 * ms
	if n, why := f.decide(7, 8, seven, 4200); n != 8 || f.probe != seven {
		t.Fatal(n, why)
	}
}
