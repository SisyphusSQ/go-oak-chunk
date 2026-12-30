//go:build go1.25

package periodic

import (
	"bytes"
	"context"
	"database/sql/driver"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestOBFeedbackProbeConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		second float64
		want   int
	}{
		{"repeat_small_gain", 3800, 6}, {"noise", 3700, 4}, {"loss", 3150, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f obFeedback
			measure := func(width int, rate float64) int {
				return f.nextWidth(width, 8, obPerformance{rate, 400 * time.Millisecond, 650 * time.Millisecond}, 4200)
			}
			if measure(4, 3700) != 5 || measure(5, 3780) != 5 {
				t.Fatal("a single small gain should hold for confirmation")
			}
			if got := measure(5, tc.second); got != tc.want {
				t.Fatalf("got %d want %d", got, tc.want)
			}
		})
	}
}

// Both waves have a 22ms skew. Use real hooks and virtual time.
func TestOBFeedbackMergeSkew(t *testing.T) {
	for _, v4 := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 2)
			rows := int64(2)
			f.req.Remaining.Rows = &rows
			f.probe = func(id int64, q string, tx bool) error {
				if tx && q == obTableIDSQL {
					time.Sleep(time.Duration(id) * 22 * time.Millisecond)
				}
				return nil
			}
			f.deleteResult = func(id int64) (driver.Result, error) {
				time.Sleep(time.Duration(id) * 22 * time.Millisecond)
				return driver.RowsAffected(1), nil
			}
			issue, ack := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
			permits, receipts := 0, 0
			f.hooks.BeforeStatementWave = func(c context.Context, b []Batch) ([]StatementPermit, error) {
				permits++
				time.Sleep(180 * time.Millisecond)
				return issue(c, b)
			}
			f.hooks.AfterCommitWave = func(c context.Context, b []Receipt) error {
				receipts++
				time.Sleep(130 * time.Millisecond)
				return ack(c, b)
			}
			r := adaptiveRunner(t, f)
			if v4 && !r.SetPartitionPacingV4(4200) {
				t.Fatal("V4")
			}
			start := time.Now()
			out, err := r.Run(t.Context())
			t.Logf("V4=%v permit=%d receipt=%d elapsed=%s", v4, permits, receipts, time.Since(start))
			if err != nil || out.Frozen || out.ConfirmedRows != 2 || len(f.receipts) != 2 || f.receipts[0].Number != 1 || f.receipts[1].Number != 2 {
				t.Fatal(err, out.ConfirmedRows)
			}
			if v4 && (permits != 1 || receipts != 1) || !v4 && permits != 2 {
				t.Fatal("unexpected grouping", permits, receipts)
			}
		})
	}
}

func TestOBFeedbackGroupBounds(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		budget, older, drain, cooldown, want int
	}{
		{"baseline", 0, 0, 0, 0, 20}, {"cap", 0, 0, 0, 0, 40}, {"oldest", 0, 27, 0, 0, 13}, {"tight", 280, 0, 0, 0, 0},
		{"drain", 0, 0, 7, 0, 7}, {"cooldown", 0, 0, 0, 1, 20},
		{"latency_hold", 0, 0, 0, 0, 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, now := t.Context(), time.Now()
				r := adaptiveRunner(t, independentFixture(t, 8))
				r.txLimit = time.Second
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4 refused")
				}
				r.req.Window.Unlimited = true
				r.req.Remaining.Statement = time.Second
				if tc.drain > 0 {
					r.drainAt = now.Add(time.Duration(tc.drain) * time.Millisecond)
				}
				one := &obTurn{preparedAt: now.Add(-time.Duration(tc.older) * time.Millisecond), op: ctx, obJob: obJob{txLimit: time.Second, writeCtx: ctx, beginRequested: now.Add(-time.Duration(tc.budget) * time.Millisecond)}}
				p := &obPipeline{obRun: r, ready: []*obTurn{one}, running: 1, preparing: 1, readCtx: ctx, lastPermit: obIOInterval{now.Add(-190 * time.Millisecond), now}}
				p.width = 5
				if tc.name == "baseline" {
					p.width = 4
				}
				if tc.name == "latency_hold" {
					p.width, p.feedback.pressure = 8, obLatencyHold
				}
				p.feedback.cooldown = tc.cooldown
				p.groupPeers(ctx, false)
				if got := time.Since(now); got != time.Duration(tc.want)*time.Millisecond {
					t.Fatalf("wait %s", got)
				}
			})
		})
	}
}

func TestOBFeedbackHoldWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := adaptiveRunner(t, independentFixture(t, 8))
		r.req.Remaining.RowsPerSec = 4200
		if !r.SetPartitionPacingV4(4200) {
			t.Fatal("V4")
		}
		logs := make(chan obFeedbackEvent, 1)
		p := &obPipeline{obRun: r, width: 8, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { logs <- e }}}
		w := &obFeedbackWindow{}
		p.feedback.window = w
		p.feedback.probe = obPerformance{3850, 700 * time.Millisecond, time.Second}
		// 3700 clears 90% only with limiter headroom. Preserve the window
		// generation and count the closing receipt in the next window.
		for _, step := range []struct {
			rate   int64
			mean   time.Duration
			reason string
		}{
			{3700, 900, "probe_hold_latency"}, {4100, 700, "target"},
			{3800, 900, "pressure"}, {3800, 900, "hold_latency"}, {4000, 700, "ceiling"},
		} {
			now := time.Now()
			*w = obFeedbackWindow{start: now.Add(-30 * time.Second), rows: step.rate * 30, batches: 150, total: 150 * step.mean * time.Millisecond}
			w.latency[step.mean/25] = 150
			turn := &obTurn{sample: w, finished: now, obJob: obJob{effect: Committed, n: 850}}
			turn.deleteDiag.Elapsed = 700 * time.Millisecond
			p.tuneWidth([]*obTurn{turn}, now)
			synctest.Wait()
			if len(logs) != 1 {
				t.Fatal("missing window")
			}
			if e := <-logs; !e.complete || e.reason != step.reason || e.width != 8 || e.next != 8 || e.rate != float64(step.rate) || e.target != 4200 {
				t.Fatalf("want %s, got %s", step.reason, e.String())
			}
			if p.feedback.window != w || w.rows != 850 || w.batches != 1 || w.start != now {
				t.Fatal("lost same-width receipt")
			}
		}
		if p.feedback.pressure != obNoPressure {
			t.Fatal("pressure survived recovery")
		}
	})
}

func TestOBFeedbackWindowLog(t *testing.T) {
	var buf bytes.Buffer
	synctest.Test(t, func(t *testing.T) {
		r := adaptiveRunner(t, independentFixture(t, 8))
		if !r.SetPartitionPacingV4(4200) {
			t.Fatal("V4")
		}
		r.req.Binding.TaskID = "6"
		r.req.Binding.RunID = "123\nsecret"
		p := &obPipeline{obRun: r, width: 4, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { buf.WriteString(e.String()) }}}
		w := &obFeedbackWindow{}
		p.feedback.window = w
		now := time.Now()
		a := &obTurn{sample: w, obJob: obJob{n: 1000, effect: Committed}}
		a.deleteDiag.Elapsed = 390 * time.Millisecond
		b := *a
		for i := 0; i < 54; i++ {
			a.permitFirst = 1 + i*2
			b.permitFirst = a.permitFirst
			endA := r.sqlLoad.trackDelete(&a.obJob)
			endB := r.sqlLoad.trackDelete(&b.obJob)
			endB()
			endA()
			p.observeFeedback([]*obTurn{a, &b}, now)
		}
		time.Sleep(30 * time.Second)
		p.observeFeedback([]*obTurn{a}, time.Now())
		synctest.Wait()
		if p.width != 5 {
			t.Fatal(p.width)
		}
		a.deleteDiag.Elapsed = 2300 * time.Millisecond
		p.tuneWidth([]*obTurn{a}, time.Time{})
		synctest.Wait()
		if p.width != 2 {
			t.Fatal(p.width)
		}
	})
	s := buf.String()
	for _, want := range []string{"task=6 run=- window=1 complete=true width=4 next=5 limit=8 reason=probe ", "rows=108000 batches=108 rows_per_sec=3600.00", "delete_active_at_start_avg=1.50 delete_active_at_start_peak=2", "delete_mean_us=390000 delete_p95_us=400000 permit_groups=54 receipt_groups=54", "window=2 complete=false width=5 next=2 limit=8 reason=slow_delete trigger_us=2300000"} {
		if !strings.Contains(s, want) || strings.Contains(s, "secret") {
			t.Fatalf("missing %q in %q", want, s)
		}
	}
}

func TestOBFeedbackRejectUnsafeConfirmation(t *testing.T) {
	base := obPerformance{3700, 400 * time.Millisecond, 650 * time.Millisecond}
	for _, m := range []obPerformance{{3780, 445 * time.Millisecond, 650 * time.Millisecond}, {3780, 400 * time.Millisecond, 850 * time.Millisecond}, {0, 0, 0}} {
		f := obFeedback{probe: base, confirming: true}
		if next, _ := f.decide(5, 8, m, 4200); next != 4 || f.confirming || f.cooldown != 2 {
			t.Fatalf("retained a costly probe: %v", m)
		}
	}
}

func TestOBFeedbackHoldReceiptWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := adaptiveRunner(t, independentFixture(t, 8))
		if !r.SetPartitionPacingV4(4200) {
			t.Fatal("V4")
		}
		p := &obPipeline{obRun: r, width: 8, readCtx: t.Context(), running: 1, issued: []*obTurn{{}, {writing: true}}}
		for _, step := range []struct {
			pressure obFeedbackPressure
			wait     time.Duration
		}{
			{obFirstPressure, 20 * time.Millisecond}, {obLatencyHold, 20 * time.Millisecond}, {obNoPressure, 40 * time.Millisecond},
		} {
			now := time.Now()
			p.lastReceipts[1] = obIOInterval{now.Add(-200 * time.Millisecond), now}
			p.issued[0].finished = now
			p.feedback.pressure = step.pressure
			p.groupPeers(t.Context(), true)
			if got := time.Since(now); got != step.wait {
				t.Fatalf("pressure %d: wait %s", step.pressure, got)
			}
		}
	})
}

func TestOBFeedbackReceiptFillsDuringGrace(t *testing.T) {
	for _, delay := range []time.Duration{5 * time.Millisecond, 28 * time.Millisecond} {
		synctest.Test(t, func(t *testing.T) {
			r := adaptiveRunner(t, independentFixture(t, 8))
			if !r.SetPartitionPacingV4(4200) {
				t.Fatal("V4")
			}
			start := time.Now()
			p := &obPipeline{obRun: r, width: 5, readCtx: t.Context(), running: 3, events: make(chan *obTurn, 3),
				issued: []*obTurn{{finished: start}, {writing: true}, {writing: true}, {writing: true}}}
			p.lastReceipts[1] = obIOInterval{start.Add(-200 * time.Millisecond), start}
			go func() {
				time.Sleep(delay)
				for _, turn := range p.issued[1:3] {
					turn.wroteAt = time.Now()
					p.events <- turn
				}
			}()
			p.groupPeers(t.Context(), true)
			if got := time.Since(start); got != max(delay, 20*time.Millisecond) || p.running != 1 {
				t.Fatalf("delay=%v wait=%v remaining=%d", delay, got, p.running)
			}
		})
	}
}

func TestOBFeedbackPressureLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := adaptiveRunner(t, independentFixture(t, 8))
		if !r.SetPartitionPacingV4(4200) {
			t.Fatal("V4")
		}
		logs := make(chan obFeedbackEvent, 4)
		p := &obPipeline{obRun: r, width: 8, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { logs <- e }}}
		now := time.Now()
		w := &obFeedbackWindow{start: now, rows: 1000, batches: 1, total: 390 * time.Millisecond}
		w.latency[16] = 1
		p.reportFeedback(nil, now, obFeedbackEvent{reason: "run_end"})
		p.reportFeedback(w, now.Add(time.Microsecond), obFeedbackEvent{reason: "run_end"})
		synctest.Wait()
		if len(logs) != 1 {
			t.Fatal("empty or missing tail", len(logs))
		}
		if e := <-logs; e.rate != 0 || e.mean != 390*time.Millisecond || e.rows != 1000 || e.reason != "run_end" {
			t.Fatal(e)
		}
		p.reducedThrough = now
		p.tuneWidth([]*obTurn{{finished: now.Add(-1200 * time.Millisecond)}, {finished: now.Add(time.Second)}, {finished: now.Add(200 * time.Millisecond)}}, now)
		synctest.Wait()
		if len(logs) != 1 {
			t.Fatal("missing pressure event")
		}
		if e := <-logs; e.reason != "receipt_gap" || e.trigger != 800*time.Millisecond || e.next != 4 || !p.groupRecovery {
			t.Fatal(e)
		}
		jobs := []obJob{{lockWait: true}, {lockWait: true}, {}}
		for i := range jobs {
			jobs[i].deleteDiag.ErrorNumber = 4012
			jobs[i].deleteDiag.Elapsed = time.Duration(i+1) * time.Second
		}
		if reason, trigger := p.lockPressure(jobs); reason != "delete_timeout_4012" || trigger != 2*time.Second {
			t.Fatal(reason, trigger)
		}
		jobs[1].deleteDiag.ErrorNumber = 1205
		if reason, trigger := p.lockPressure(jobs); reason != "lock_wait_1205" || trigger != 2*time.Second {
			t.Fatal(reason, trigger)
		}
	})
}

func TestOBFeedbackSinkIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		logger := &obFeedbackLogger{sink: func(obFeedbackEvent) { <-gate }}
		for i := 0; i < 100; i++ {
			logger.write(obFeedbackEvent{})
		}
		n := logger.writers.Load()
		close(gate)
		synctest.Wait()
		if n != 32 || logger.writers.Load() != 0 {
			t.Fatalf("bad bound %d", n)
		}
		logger.sink = func(obFeedbackEvent) { panic("logger failed") }
		logger.write(obFeedbackEvent{})
		synctest.Wait()
		if logger.writers.Load() != 0 {
			t.Fatal("writer leaked")
		}
	})
}

func TestOBFeedbackConfirmationBoundaries(t *testing.T) {
	base := obPerformance{3700, 400 * time.Millisecond, 1100 * time.Millisecond}
	for _, confirm := range []bool{false, true} {
		f := obFeedback{probe: base, confirming: confirm}
		if next, reason := f.decide(8, 8, obPerformance{3780, 400 * time.Millisecond, 1125 * time.Millisecond}, 4200); next != 7 || reason != "probe_insufficient" {
			t.Fatal(next, reason)
		}
	}
	f := obFeedback{probe: base, confirming: true}
	if next, reason := f.decide(8, 8, obPerformance{3780, 400 * time.Millisecond, 1100 * time.Millisecond}, 4200); next != 8 || reason != "ceiling" {
		t.Fatal(next, reason)
	}
}
