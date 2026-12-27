//go:build go1.25

package periodic

import (
	"context"
	"database/sql/driver"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOBFeedbackSeven(t *testing.T) {
	const ms = time.Millisecond
	for _, tc := range []struct {
		name                string
		seconds, rate, want int
		reason              string
	}{
		{"target", 30, 4505, 7, "probe_headroom"}, {"early", 15, 4505, 7, "probe_headroom"},
		{"near", 15, 3950, 7, "probe_gain"}, {"excess", 30, 4620, 6, "target"},
		{"at_rate", 30, 4500, 6, "target"}, {"five", 30, 4505, 5, "target"}, {"seven", 30, 4505, 7, "target"},
		{"limited", 30, 4505, 6, "target"}, {"busy", 30, 4505, 6, "target"},
		{"throttle", 30, 4505, 6, "target"}, {"recovery", 30, 4505, 6, "target"},
		{"tail", 30, 4505, 6, "target"}, {"rise", 30, 4505, 6, "target"},
		{"small", 30, 4505, 6, "target"}, {"cooldown", 30, 4505, 6, "target"},
		{"ceiling", 30, 4505, 6, "target"}, {"confirmation", 30, 4505, 6, "target"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := adaptiveRunner(t, independentFixture(t, 8))
				if tc.name == "limited" {
					r.req.Remaining.RowsPerSec = 4200
				}
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				now := time.Now()
				w := &obFeedbackWindow{start: now.Add(-time.Duration(tc.seconds) * time.Second), rows: int64(tc.seconds * tc.rate), batches: 64, activeSum: 64 * 3, total: 64 * 571 * ms}
				w.latency[900/25] = 64
				logs := make(chan obFeedbackEvent, 1)
				p := &obPipeline{obRun: r, width: 6, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { logs <- e }}}
				p.feedback.window = w
				p.feedback.probe = obPerformance{3447, 686 * ms, 1225 * ms}
				switch tc.name {
				case "five":
					p.width = 5
				case "seven":
					p.width = 7
				case "at_rate":
					r.req.Remaining.RowsPerSec = 4500
				case "ceiling":
					p.conns = p.conns[:6]
				case "busy":
					w.activeSum = 64 * 5
				case "throttle":
					w.stages.throttle = ms
				case "recovery":
					p.groupRecovery = true
				case "tail":
					w.latency[900/25] = 0
					w.latency[1125/25] = 64
				case "rise":
					w.total = 64 * 800 * ms
				case "small":
					p.feedback.probe.rate = 4110
				case "cooldown":
					p.feedback.cooldown = 1
				case "confirmation":
					p.feedback.confirming = true
				}
				p.observeFeedback([]*obTurn{{sample: w}}, now)
				synctest.Wait()
				if len(logs) != 1 || p.width != tc.want {
					t.Fatalf("width=%d logs=%d", p.width, len(logs))
				}
				if e := <-logs; e.reason != tc.reason || e.next != tc.want {
					t.Fatal(e.String())
				}
				if p.width == 7 && tc.name != "seven" {
					if p.feedback.window != nil || p.feedback.probe.rate != float64(tc.rate) {
						t.Fatal("missing six-slot reference")
					}
					if n, _ := p.feedback.decide(7, 8, obPerformance{3300, 900 * ms, 1300 * ms}, 4200); n != 6 || p.feedback.cooldown != 2 {
						t.Fatal("failed probe must roll back")
					}
				}
			})
		})
	}
}

func TestOBFeedbackSixPressure(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"hold", "throttle", "busy", "tail", "loss", "slow"} {
		t.Run(mode, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 100, activeSum: 310}
			f := obFeedback{window: w}
			f.decide(6, 8, obPerformance{5024, 500 * ms, 900 * ms}, 4200)
			if _, why := f.decide(6, 8, obPerformance{3151, 936 * ms, 1250 * ms}, 4200); why != "pressure" {
				t.Fatal(why)
			}
			m := obPerformance{3864, 749 * ms, 1025 * ms}
			switch mode {
			case "throttle":
				w.stages.throttle = ms
			case "busy":
				w.activeSum = 451
			case "tail":
				m.p95 = 1650 * ms
			case "loss":
				m.rate = 3779
			case "slow":
				m.mean = 1125 * ms
			}
			if mode == "hold" {
				if n, why := f.decide(6, 8, m, 4200); n != 6 || why != "hold_latency" {
					t.Fatal(n, why)
				}
			}
			if n, why := f.decide(6, 8, m, 4200); n != 5 || why != "sustained_pressure" || f.cooldown != 2 {
				t.Fatal(n, why)
			}
		})
	}
}

// After an expensive first pair of hooks the last reader trails by 8 ms.
// Starting its peer alone would strand the reader behind registration.
func TestOBFeedbackBeginSkew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 2)
		rows := int64(4)
		f.maxKey = rows
		f.req.Remaining.Rows = &rows
		var reads atomic.Int32
		f.probe = func(_ int64, q string, tx bool) error {
			if tx && q == obTableIDSQL {
				// Let the first two readers publish before registration.
				time.Sleep(time.Millisecond)
			}
			if !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reads.Add(1) == 4 {
				time.Sleep(8 * time.Millisecond)
			}
			return nil
		}
		f.deleteResult = func(int64) (driver.Result, error) {
			time.Sleep(100 * time.Millisecond)
			return driver.RowsAffected(1), nil
		}
		issue, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
		permits, receipts := 0, 0
		f.hooks.BeforeStatementWave = func(ctx context.Context, b []Batch) ([]StatementPermit, error) {
			permits++
			time.Sleep(180 * time.Millisecond)
			return issue(ctx, b)
		}
		f.hooks.AfterCommitWave = func(ctx context.Context, b []Receipt) error {
			receipts++
			time.Sleep(130 * time.Millisecond)
			return ack(ctx, b)
		}
		var wait time.Duration
		f.req.OnPhaseTiming = func(name string, d time.Duration) {
			if name == "begin_wait" {
				wait += d
			}
		}
		r := adaptiveRunner(t, f)
		if !r.SetPartitionPacingV4(4200) {
			t.Fatal("V4")
		}
		start := time.Now()
		out, err := r.Run(t.Context())
		t.Logf("permits=%d receipts=%d begin_wait_total=%v elapsed=%v", permits, receipts, wait, time.Since(start))
		if err != nil || out.Frozen || out.ConfirmedRows != rows || len(f.receipts) != 4 {
			t.Fatal(err, out.ConfirmedRows)
		}
		for i, rc := range f.receipts {
			if rc.Number != i+1 || rc.CommittedRows != int64(i+1) {
				t.Fatal("receipt order")
			}
		}
		if permits != 2 || receipts != 2 || wait != 8*time.Millisecond {
			t.Fatal("split wave")
		}
	})
}

func TestOBFeedbackBeginBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		want int
	}{
		{"gap_read", 0}, {"catalog", 0}, {"pair", 0}, {"four", 0}, {"cheap_permit", 0},
		{"proportional", 8}, {"read_cancel", 2}, {"halt", 0}, {"hold", 0}, {"receipt", 3},
		{"cap", 10}, {"oldest", 3}, {"drain", 4}, {"cancel", 2}, {"window", 3},
		{"gap", 0}, {"writer_only", 0}, {"preparing", 0}, {"cooldown", 0},
		{"pressure", 0}, {"recovery", 0}, {"cheap", 0}, {"throttle", 0}, {"pending", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				now := time.Now()
				r := adaptiveRunner(t, independentFixture(t, 8))
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				one := &obTurn{beginReady: now}
				p := &obPipeline{obRun: r, width: 6, readCtx: ctx, running: 1, beforeBegin: []*obTurn{one}}
				p.lastPermit = obIOInterval{now.Add(-180 * time.Millisecond), now}
				p.lastReceipts[1] = obIOInterval{now.Add(-130 * time.Millisecond), now}
				switch tc.name {
				case "gap_read":
					one.gapRead = true
				case "catalog":
					one.catalog = now
				case "pair":
					p.beforeBegin = append(p.beforeBegin, &obTurn{beginReady: now})
				case "four":
					p.width = 4
				case "cheap_permit":
					p.lastPermit.start = now.Add(-95 * time.Millisecond)
				case "proportional":
					p.lastPermit.start = now.Add(-96 * time.Millisecond)
				case "read_cancel":
					read, stop := context.WithCancel(ctx)
					defer stop()
					p.readCtx = read
					go func() { time.Sleep(2 * time.Millisecond); stop() }()
				case "halt":
					p.halt.Store(true)
				case "hold":
					p.feedback.pressure = obLatencyHold
				case "receipt":
					head := &obTurn{writing: true}
					p.running = 2
					p.issued = []*obTurn{head}
					p.events = make(chan *obTurn, 2)
					go func() { time.Sleep(3 * time.Millisecond); head.wroteAt = time.Now(); p.events <- head }()
				case "oldest":
					one.beginReady = now.Add(-7 * time.Millisecond)
				case "drain":
					r.drainAt = now.Add(4 * time.Millisecond)
				case "cancel":
					go func() { time.Sleep(2 * time.Millisecond); cancel() }()
				case "window":
					r.req.Window.End = now.Add(3 * time.Millisecond)
				case "gap":
					p.issued = []*obTurn{{}, {finished: now}}
					p.running = 3
				case "writer_only":
					p.issued = []*obTurn{{}}
				case "preparing":
					p.preparing = 1
				case "cooldown":
					p.feedback.cooldown = 1
				case "pressure":
					p.feedback.pressure = obFirstPressure
				case "recovery":
					p.groupRecovery = true
				case "cheap":
					p.lastReceipts[1].start = now.Add(-95 * time.Millisecond)
				case "throttle":
					one.throttle = time.Millisecond
				case "pending":
					p.ready = []*obTurn{{}}
				}
				p.groupBeforeBegin(ctx)
				if tc.name == "receipt" && (!p.flushable() || p.preparing != 0 || len(p.beforeBegin) != 1) {
					t.Fatal("receipt must precede BEGIN")
				}
				if got := time.Since(now); got != time.Duration(tc.want)*time.Millisecond {
					t.Fatalf("wait %s", got)
				}
			})
		})
	}
}

func TestOBFeedbackFragmentedWaves(t *testing.T) {
	for _, receipt := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			r := adaptiveRunner(t, independentFixture(t, 8))
			if !r.SetPartitionPacingV4(4200) {
				t.Fatal("V4")
			}
			r.txLimit = 5 * time.Second
			p := &obPipeline{obRun: r, width: 6, readCtx: ctx, running: 1}
			for _, tc := range []struct {
				name string
				want int
			}{
				{"nil", 40}, {"busy", 40}, {"hold", 20}, {"proportional", 40}, {"budget", 40},
				{"sparse", 50}, {"small_sample", 40}, {"low_wait", 40}, {"dense", 40}, {"pressure", 20}, {"throttle", 40},
			} {
				now := time.Now()
				w := &obFeedbackWindow{batches: 12, activeSum: 36, permits: 6, receipts: 6}
				w.stages.beginWait = 12 * 80 * time.Millisecond
				p.feedback = obFeedback{window: w}
				switch tc.name {
				case "nil":
					p.feedback.window = nil
				case "busy":
					w.activeSum = 55
				case "hold":
					p.feedback.pressure = obLatencyHold
				case "small_sample":
					w.batches--
				case "low_wait":
					w.stages.beginWait--
				case "dense":
					if receipt {
						w.receipts--
					} else {
						w.permits--
					}
				case "pressure":
					p.feedback.pressure = obFirstPressure
				case "throttle":
					w.stages.throttle = time.Millisecond
				}
				cost := obIOInterval{now.Add(-180 * time.Millisecond), now}
				if tc.name == "proportional" {
					cost.start = now.Add(-120 * time.Millisecond)
				}
				if receipt {
					if tc.name == "budget" {
						continue
					}
					p.lastReceipts[1] = cost
					p.issued = []*obTurn{{finished: now}, {}}
				} else {
					p.preparing = 1
					p.lastPermit = cost
					p.ready = []*obTurn{{preparedAt: now, op: ctx, obJob: obJob{txLimit: 5 * time.Second, writeCtx: ctx, beginRequested: now}}}
					if tc.name == "budget" {
						// 45 ms left after write reserve, callback and safety margin.
						remaining := p.writeReserve(r.txLimit) + 325*time.Millisecond
						p.ready[0].beginRequested = now.Add(remaining - r.txLimit)
					}
				}
				p.groupPeers(ctx, receipt)
				if got := time.Since(now); got != time.Duration(tc.want)*time.Millisecond {
					t.Fatalf("%s receipt=%v wait=%s", tc.name, receipt, got)
				}
			}
		})
	}
}

// When six already reached target, seven must justify the extra writer.
// Keep the reference through at most one confirmation or latency hold.
func TestOBFeedbackSevenResult(t *testing.T) {
	const ms = time.Millisecond
	base := obPerformance{4505, 571 * ms, 900 * ms}
	for _, tc := range []struct {
		name             string
		rate, mean, tail int
		first, final     string
	}{
		{"regression", 4205, 1400, 2100, "", "probe_latency"},
		{"loss_at_goal", 4200, 570, 900, "", "probe_insufficient"},
		{"high_tail_with_gain", 4900, 620, 1800, "", "probe_latency"},
		{"high_mean_with_gain", 4900, 1125, 1500, "", "probe_latency"},
		{"healthy", 4700, 570, 925, "", "target"},
		{"costly_gain", 4800, 710, 1250, "", "target"},
		{"flat", 4505, 570, 900, "probe_recheck", "probe_insufficient"},
		{"small_gain", 4600, 570, 900, "confirm_gain", "target"},
		{"spike", 4600, 720, 1250, "probe_hold_latency", "probe_latency"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := obFeedback{probe: base, window: &obFeedbackWindow{batches: 100, activeSum: 340}}
			m := obPerformance{float64(tc.rate), time.Duration(tc.mean) * ms, time.Duration(tc.tail) * ms}
			if tc.first != "" {
				if n, why := f.decide(7, 8, m, 4200); n != 7 || why != tc.first || f.probe != base || f.held.rate != 0 {
					t.Fatal(n, why)
				}
			}
			n, why := f.decide(7, 8, m, 4200)
			if why != tc.final {
				t.Fatal(n, why)
			}
			if why == "target" {
				if n != 7 || f.held != m || f.probe.rate != 0 || f.pressure != obNoPressure {
					t.Fatal("invalid baseline")
				}
			} else if n != 6 || f != (obFeedback{cooldown: 2}) {
				t.Fatal("missing rollback")
			}
		})
	}
}

func TestOBFeedbackSevenCheckOnce(t *testing.T) {
	r := adaptiveRunner(t, independentFixture(t, 8))
	if !r.SetPartitionPacingV4(4200) {
		t.Fatal("V4")
	}
	p := &obPipeline{obRun: r, width: 6}
	p.feedback.probe = obPerformance{3447, 686 * time.Millisecond, 1225 * time.Millisecond}
	w := &obFeedbackWindow{rows: 67500, batches: 68, activeSum: 210, total: 68 * 571 * time.Millisecond}
	w.latency[1125/25] = 68
	if p.feedbackDue(w, 15*time.Second) || !w.earlyChecked {
		t.Fatal("early tail")
	}
	w.rows = 90000
	w.latency[1125/25], w.latency[900/25] = 0, 68
	if p.feedbackDue(w, 20*time.Second) || !p.feedbackDue(w, 30*time.Second) {
		t.Fatal("repeated or lost check")
	}
}

func TestOBFeedbackSixHoldScope(t *testing.T) {
	for _, tc := range []struct {
		width int
		rate  float64
		want  string
	}{
		{5, 4500, "sustained_pressure"}, {6, 4150, "sustained_pressure"}, {6, 4500, "hold_latency"},
	} {
		w := &obFeedbackWindow{batches: 100, activeSum: 310}
		f := obFeedback{window: w}
		base := obPerformance{tc.rate, 500 * time.Millisecond, 900 * time.Millisecond}
		dip := obPerformance{3900, 800 * time.Millisecond, 1250 * time.Millisecond}
		f.decide(tc.width, tc.width, base, 4200)
		f.decide(tc.width, tc.width, dip, 4200)
		if _, why := f.decide(tc.width, tc.width, dip, 4200); why != tc.want {
			t.Fatal(tc, why)
		}
		if tc.want == "hold_latency" {
			if _, why := f.decide(tc.width, tc.width, base, 4200); why != "target" || f.pressure != obNoPressure {
				t.Fatal(why, f.pressure)
			}
		}
	}
}

func TestOBFeedbackThirdReceiptShortensExtendedWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, now := t.Context(), time.Now()
		r := adaptiveRunner(t, independentFixture(t, 8))
		if !r.SetPartitionPacingV4(4200) {
			t.Fatal("V4")
		}
		third := &obTurn{writing: true}
		p := &obPipeline{obRun: r, width: 6, readCtx: ctx, running: 2, events: make(chan *obTurn, 2),
			issued: []*obTurn{{finished: now}, {finished: now}, third, {writing: true}}}
		p.feedback.window = &obFeedbackWindow{batches: 12, activeSum: 36, receipts: 6, stages: obStageTotals{beginWait: time.Second}}
		p.lastReceipts[1] = obIOInterval{now.Add(-180 * time.Millisecond), now}
		go func() { time.Sleep(8 * time.Millisecond); third.wroteAt = time.Now(); p.events <- third }()
		p.groupPeers(ctx, true)
		if time.Since(now) != 20*time.Millisecond || p.running != 1 {
			t.Fatal(time.Since(now), p.running)
		}
	})
}
