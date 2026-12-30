//go:build go1.25

package periodic

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestOBFeedbackFivePressure(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"rebound", "continued_loss", "throttle", "busy", "hot", "slow", "flat", "weak", "low_first", "unproven"} {
		t.Run(mode, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 120, activeSum: 310}
			f := obFeedback{window: w}
			peak := obPerformance{4651, 318 * ms, 400 * ms}
			dip := obPerformance{3609, 522 * ms, 1100 * ms}
			now := obPerformance{3933, 489 * ms, 925 * ms}
			switch mode {
			case "continued_loss":
				dip = obPerformance{4011, 405 * ms, 700 * ms}
				now = obPerformance{3636, 419 * ms, 725 * ms}
			case "unproven":
				w.activeSum = 0
			case "flat":
				dip = now
			case "low_first":
				dip.rate = 3569
			case "weak":
				now.rate = 3779
			case "hot":
				now.p95 = 1125 * ms
			case "slow":
				now.mean = 580 * ms
			}
			f.decide(5, 8, peak, 4200)
			if n, why := f.decide(5, 8, dip, 4200); n != 5 || why != "pressure" {
				t.Fatal(n, why)
			}
			w.activeSum = 310
			if mode == "throttle" {
				w.stages.throttle = ms
			}
			if mode == "busy" {
				w.activeSum = 451
			}
			n, why := f.decide(5, 8, now, 4200)
			if mode == "rebound" {
				if n != 5 || why != "hold_latency" {
					t.Fatal(n, why)
				}
				n, why = f.decide(5, 8, now, 4200)
			}
			if n != 4 || why != "sustained_pressure" {
				t.Fatal(n, why)
			}
		})
	}
}

func TestOBFeedbackFourRecovery(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"clean", "second", "decline", "hot", "busy", "throttle", "limit", "failed_probe", "target", "target_then_miss", "busy_then_miss", "unproven_ceiling"} {
		t.Run(mode, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 100, activeSum: 200}
			f := obFeedback{window: w}
			if mode == "unproven_ceiling" {
				f.decide(5, 5, obPerformance{4180, 300 * ms, 450 * ms}, 4200)
				f.decide(5, 5, obPerformance{3600, 400 * ms, 625 * ms}, 4200)
				if n, why := f.decide(5, 5, obPerformance{3600, 400 * ms, 625 * ms}, 4200); n != 4 || why != "sustained_pressure" {
					t.Fatal(n, why)
				}
			} else if mode == "failed_probe" {
				f.decide(4, 8, obPerformance{3800, 300 * ms, 500 * ms}, 4200)
				if n, _ := f.decide(5, 8, obPerformance{3200, 400 * ms, 900 * ms}, 4200); n != 4 {
					t.Fatal(n)
				}
			} else {
				f.decide(5, 8, obPerformance{4237, 347 * ms, 625 * ms}, 4200)
				f.decide(5, 8, obPerformance{4011, 405 * ms, 700 * ms}, 4200)
				if n, why := f.decide(5, 8, obPerformance{3636, 419 * ms, 725 * ms}, 4200); n != 4 || why != "sustained_pressure" {
					t.Fatal(n, why)
				}
			}
			f.window = w
			m := obPerformance{3887, 275 * ms, 375 * ms}
			limit := 8
			switch mode {
			case "target_then_miss":
				if n, why := f.decide(4, 8, obPerformance{4200, 300 * ms, 450 * ms}, 4200); n != 4 || why != "target" {
					t.Fatal(n, why)
				}
			case "busy_then_miss":
				w.activeSum = 310
				f.decide(4, 8, obPerformance{3300, 300 * ms, 450 * ms}, 4200)
				w.activeSum = 200
			case "second", "decline":
				if n, why := f.decide(4, 8, obPerformance{3253, 381 * ms, 675 * ms}, 4200); n != 4 || why != "cooldown" {
					t.Fatal(n, why)
				}
				m = obPerformance{3614, 302 * ms, 375 * ms}
				if mode == "decline" {
					m.mean = 490 * ms
				}
			case "hot":
				m.p95 = 1125 * ms
			case "busy":
				w.activeSum = 301
			case "throttle":
				w.stages.throttle = ms
			case "limit":
				limit = 4
			case "target":
				m.rate = 4200
			}
			n, why := f.decide(4, limit, m, 4200)
			if mode == "clean" || mode == "second" {
				if n != 5 || why != "recover_probe" || f.probe != m {
					t.Fatal(n, why)
				}
				if n, _ = f.decide(5, 8, obPerformance{3100, 480 * ms, 810 * ms}, 4200); n != 4 {
					t.Fatal(n)
				}
			} else if n != 4 {
				t.Fatal(n, why)
			}
		})
	}
}

func TestOBFeedbackFiveProbe(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"gain", "confirm", "recheck", "hot_probe", "flat", "loss", "rise", "throttle", "busy", "limit", "budget", "excess", "previous_hot", "target_cap", "tail", "mean", "gap"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := adaptiveRunner(t, independentFixture(t, 8))
				if mode == "budget" {
					r.req.Remaining.RowsPerSec = 4200
				}
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				log := make(chan obFeedbackEvent, 1)
				p := &obPipeline{obRun: r, width: 4, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { log <- e }}}
				check := func(rate, mean, tail int, why string) {
					w := &obFeedbackWindow{start: time.Now().Add(-30 * time.Second), batches: 100, activeSum: 230, rows: int64(rate * 30), total: 100 * time.Duration(mean) * ms}
					w.latency[tail/25] = 100
					if rate == 4237 {
						switch mode {
						case "throttle":
							w.stages.throttle = ms
						case "busy":
							w.activeSum = 376
						case "limit":
							p.conns = p.conns[:5]
						case "target_cap":
							r.req.Remaining.RowsPerSec = 4237
						}
					}
					p.feedback.window = w
					p.observeFeedback([]*obTurn{{sample: w}}, time.Now())
					synctest.Wait()
					if len(log) != 1 {
						t.Fatal("missing event")
					}
					if e := <-log; e.reason != why {
						t.Fatalf("%d: %s want %s", rate, e.String(), why)
					}
				}
				check(3800, 320, 600, "probe")
				check(4967, 291, 375, "target")
				prev := 625
				if mode == "previous_hot" {
					prev = 1150
				}
				check(4597, 350, prev, "target")
				if mode == "gap" {
					check(4050, 483, 900, "pressure")
				}
				switch mode {
				case "rise":
					check(4237, 398, 725, "target")
				case "excess":
					check(4620, 347, 625, "target")
				case "tail":
					check(4237, 347, 1125, "target")
				case "mean":
					check(4237, 580, 625, "target")
				case "gain", "confirm", "recheck", "hot_probe", "flat", "loss":
					check(4237, 347, 625, "probe_headroom")
					if p.width != 6 {
						t.Fatal(p.width)
					}
					if mode == "gain" || mode == "confirm" {
						if mode == "confirm" {
							check(4320, 342, 625, "confirm_gain")
							check(4325, 342, 625, "target")
						} else {
							check(4610, 342, 625, "target")
						}
						if p.width != 6 {
							t.Fatal(p.width)
						}
						return
					}
					if mode == "recheck" {
						check(4320, 415, 625, "probe_recheck")
						check(4320, 415, 625, "probe_latency")
					} else if mode == "hot_probe" {
						check(4740, 470, 1800, "probe_latency")
					} else if mode == "loss" {
						check(3800, 411, 800, "probe_latency")
					} else {
						check(4250, 342, 625, "probe_insufficient")
					}
					if p.width != 5 {
						t.Fatal(p.width)
					}
					for i := 0; i < 5; i++ {
						check(4300, 340, 625, "target")
					}
				default:
					check(4237, 347, 625, "target")
				}
			})
		})
	}
}

// A short read can join a lone reader without opening a transaction.
// Dense groups and a pair already at the barrier need no extra grace.
func TestOBFeedbackFiveAlignment(t *testing.T) {
	const ms = time.Millisecond
	for _, tc := range []struct {
		name string
		wait time.Duration
	}{
		{"warmup", 10}, {"join", 22}, {"bound", 25}, {"old", 4}, {"pair", 0}, {"dense", 0}, {"slow_read", 0}, {"sparse_receipts", 22}, {"pressure", 0}, {"cooling", 0}, {"recovery", 0}, {"gap", 0}, {"cancel", 4}, {"drain", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := adaptiveRunner(t, independentFixture(t, 8))
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				now := time.Now()
				p := &obPipeline{obRun: r, width: 5, readCtx: t.Context(), running: 1, events: make(chan *obTurn, 1), beforeBegin: []*obTurn{{beginReady: now}}}
				p.lastPermit = obIOInterval{now.Add(-180 * ms), now}
				p.lastReceipts[1] = obIOInterval{now.Add(-140 * ms), now}
				w := &obFeedbackWindow{batches: 100, activeSum: 250, permits: 55, receipts: 54}
				w.stages.beginWait = 100 * 100 * ms
				w.stages.candidate = 100 * 22 * ms
				p.feedback.window = w
				switch tc.name {
				case "warmup":
					w.batches = 9
				case "join", "sparse_receipts":
					if tc.name == "sparse_receipts" {
						w.permits = 45
					}
					go func() { time.Sleep(22 * ms); p.events <- &obTurn{obJob: obJob{phase: "await_begin"}} }()
				case "old":
					p.beforeBegin[0].beginReady = now.Add(-21 * ms)
				case "pair":
					p.beforeBegin = append(p.beforeBegin, &obTurn{beginReady: now})
				case "dense":
					w.receipts, w.permits = 31, 34
				case "slow_read":
					w.stages.candidate = 100 * 100 * ms
				case "pressure":
					p.feedback.pressure = obFirstPressure
				case "cooling":
					p.feedback.cooldown = 1
				case "recovery":
					p.groupRecovery = true
				case "gap":
					p.beforeBegin[0].gapRead = true
				case "cancel":
					stop, cancel := context.WithCancel(t.Context())
					defer cancel()
					p.readCtx = stop
					go func() { time.Sleep(4 * ms); cancel() }()
				case "drain":
					r.drainAt = now.Add(3 * ms)
				}
				p.groupBeforeBegin(t.Context())
				got := time.Since(now)
				if (tc.name == "join" || tc.name == "sparse_receipts") && len(p.beforeBegin) != 2 {
					<-p.events
					t.Fatal("missed peer after", got)
				}
				if got != tc.wait*ms {
					t.Fatalf("wait %v want %v", got, tc.wait*ms)
				}
				for _, turn := range p.beforeBegin {
					if turn.tx != nil || turn.batch.Number != 0 {
						t.Fatal("early BEGIN or reservation")
					}
				}
			})
		})
	}
}

// A parked candidate must not wait for a third permit. A lone receipt
// can instead absorb a completion just beyond the old 40ms deadline.
func TestOBFeedbackFiveWaves(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"joined", "expired", "halt", "pair_early", "pair_late", "initial", "permit_pair", "permit_arrival", "permit_single", "tight"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, now := t.Context(), time.Now()
				r := adaptiveRunner(t, independentFixture(t, 8))
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				r.txLimit = 5 * time.Second
				p := &obPipeline{obRun: r, width: 5, readCtx: ctx, running: 1, events: make(chan *obTurn, 2)}
				w := &obFeedbackWindow{batches: 100, activeSum: 250, permits: 55, receipts: 68}
				w.stages.beginWait = 100 * 110 * ms
				p.feedback.window = w
				cost := obIOInterval{now.Add(-120 * ms), now}
				p.lastReceipts[1] = cost
				p.lastPermit = cost
				next := &obTurn{writing: true}
				turn := func() *obTurn {
					return &obTurn{preparedAt: now, op: ctx, obJob: obJob{txLimit: r.txLimit, writeCtx: ctx, beginRequested: now}}
				}
				want := time.Duration(0)
				switch mode {
				case "joined", "expired", "halt", "pair_early", "pair_late", "initial":
					p.issued = []*obTurn{{finished: now}, next}
					switch mode {
					case "pair_early", "pair_late":
						p.running = 2
						p.issued = append(p.issued, &obTurn{writing: true})
						arrival := 12 * ms
						want = 40 * ms
						if mode == "pair_late" {
							arrival = 46 * ms
							want = arrival
						}
						go func() { time.Sleep(arrival); next.wroteAt = time.Now(); p.events <- next }()
					case "initial":
						p.lastReceipts[1] = obIOInterval{}
						want = 32 * ms
					case "joined":
						go func() { time.Sleep(46 * ms); next.wroteAt = time.Now(); p.events <- next }()
						want = 46 * ms
					case "expired":
						p.issued[0].finished = now.Add(-30 * ms)
						want = 18 * ms
					case "halt":
						p.halt.Store(true)
					}
					p.groupPeers(ctx, true)
					if (mode == "pair_early" || mode == "pair_late") && p.running != 1 {
						<-p.events
						t.Fatal("second receipt missed")
					}
					if mode == "joined" && p.running != 0 {
						<-p.events
						t.Fatal("missed adjacent receipt")
					}
				default:
					p.ready = []*obTurn{turn()}
					p.preparing = 1
					p.beforeBegin = []*obTurn{{beginReady: now}}
					want = 40 * ms
					switch mode {
					case "permit_pair":
						p.ready = append(p.ready, turn())
						want = 15 * ms
					case "permit_arrival":
						p.running, p.preparing = 2, 2
						peer := turn()
						peer.page = []Cursor{{}}
						peer.readObserved = true
						peer.preparedOK = true
						peer.slot = 1
						p.lastPreparedBackend = make([]uint64, 8)
						go func() { time.Sleep(12 * ms); peer.preparedAt = time.Now(); p.events <- peer }()
						want = 15 * ms
					case "tight":
						p.ready[0].beginRequested = now.Add(-r.txLimit + p.writeReserve(r.txLimit) + 200*ms)
						want = 0
					}
					p.groupPeers(ctx, false)
				}
				if got := time.Since(now); got != want {
					t.Fatalf("wait %v want %v", got, want)
				}
			})
		})
	}
}

func TestOBFeedbackFivePermitOverlap(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"short", "six", "four", "seven", "slow", "unknown", "cheap", "no_window", "busy", "throttle", "pressure", "cooldown", "recovery", "legacy", "empty"} {
		t.Run(mode, func(t *testing.T) {
			r := adaptiveRunner(t, independentFixture(t, 8))
			if mode != "legacy" && !r.SetPartitionPacingV4(4200) {
				t.Fatal("V4")
			}
			now := time.Now()
			p := &obPipeline{obRun: r, width: 5, ready: []*obTurn{{}}}
			p.lastPermit = obIOInterval{now.Add(-160 * ms), now}
			w := &obFeedbackWindow{batches: 100, activeSum: 250}
			w.stages.candidate = 100 * 40 * ms
			p.feedback.window = w
			switch mode {
			case "six":
				p.width = 6
			case "four":
				p.width = 4
			case "seven":
				p.width = 7
			case "slow":
				w.stages.candidate += 100 * time.Nanosecond
			case "unknown":
				w.stages.candidate = 0
			case "cheap":
				p.lastPermit.start = now.Add(-149 * ms)
			case "no_window":
				p.feedback.window = nil
			case "busy":
				w.activeSum = 376
			case "throttle":
				w.stages.throttle = ms
			case "pressure":
				p.feedback.pressure = obFirstPressure
			case "cooldown":
				p.feedback.cooldown = 1
			case "recovery":
				p.groupRecovery = true
			case "empty":
				p.ready = nil
			}
			want := mode != "short" && mode != "six" && mode != "empty"
			if p.overlapPermitRead() != want {
				t.Fatalf("want speculative overlap %t", want)
			}
		})
	}
}
