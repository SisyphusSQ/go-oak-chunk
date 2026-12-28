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

func TestOBFeedbackRetryWindows(t *testing.T) {
	for _, mode := range []string{"climb", "retry_five", "recover_five", "retry_six"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := adaptiveRunner(t, independentFixture(t, 8))
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				now := time.Now()
				p := obPipeline{obRun: r, width: 4}
				if mode == "retry_six" {
					p.width = 5
				}
				log := make(chan obFeedbackEvent, 2)
				p.feedbackLogger = &obFeedbackLogger{sink: func(e obFeedbackEvent) { log <- e }}
				observe := func(seconds, rate int64) {
					w := &obFeedbackWindow{start: now.Add(-time.Duration(seconds) * time.Second), rows: seconds * rate, batches: 64, activeSum: 128, total: 64 * 400 * time.Millisecond}
					w.latency[24] = 64
					p.feedback.window = w
					p.observeFeedback([]*obTurn{{sample: w}}, now)
					synctest.Wait()
				}
				want, rate := "retry_probe", int64(3600)
				switch mode {
				case "climb":
					want, rate = "probe", 3400
				case "recover_five":
					want = "recover_probe"
					p.feedback = obFeedback{recoverFive: true, cooldown: 2}
				default:
					p.feedback = obFeedback{cooldown: 2, failedProbe: obPerformance{3500, 750 * time.Millisecond, time.Second}}
				}
				before := p.width
				observe(30, rate)
				if len(log) != 1 || (<-log).reason != want || p.width != before+1 || p.feedback.window != nil || p.feedback.fromFour != (before == 4) || p.feedback.retrying != (mode != "climb") {
					t.Fatal("first decision", p.width, p.feedback)
				}
				observe(15, 4000)
				if mode == "climb" {
					if len(log) != 1 || (<-log).reason != "probe_gain" || p.width != 6 || p.feedback.window != nil || p.feedback.fromFour || p.feedback.probe.rate != 4000 {
						t.Fatal("early decision", p.width, p.feedback)
					}
					return
				}
				if len(log) != 0 || p.width != before+1 || p.feedback.window == nil {
					t.Fatal("retry shortened")
				}
				w := p.feedback.window
				w.rows = 30 * 4000
				p.observeFeedback([]*obTurn{{sample: w}}, now.Add(15*time.Second))
				synctest.Wait()
				if len(log) != 1 || (<-log).reason != "probe_gain" || p.width != before+2 || p.feedback.retrying {
					t.Fatal("missing full decision", p.width, p.feedback)
				}
			})
		})
	}
}

func TestOBFeedbackRetryJoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ms = time.Millisecond
		r := adaptiveRunner(t, independentFixture(t, 8))
		if !r.SetPartitionPacingV4(4200) {
			t.Fatal("V4")
		}
		now := time.Now()
		p := obPipeline{obRun: r, width: 5, running: 1, readCtx: t.Context(), events: make(chan *obTurn, 1), beforeBegin: []*obTurn{{beginReady: now}}}
		p.feedback.window = &obFeedbackWindow{batches: 10, activeSum: 25, permits: 5, receipts: 5, stages: obStageTotals{candidate: 250 * ms, beginWait: 800 * ms}}
		p.lastPermit = obIOInterval{now.Add(-180 * ms), now}
		p.lastReceipts[1] = obIOInterval{now.Add(-150 * ms), now}
		go func() { time.Sleep(27 * ms); p.events <- &obTurn{obJob: obJob{phase: "await_begin"}} }()
		p.groupBeforeBegin(t.Context())
		elapsed := time.Since(now)
		if len(p.beforeBegin) != 2 {
			<-p.events
			t.Fatal("missed peer", elapsed)
		}
		if elapsed != 27*ms || p.preparing != 0 {
			t.Fatal("unexpected preparation", elapsed)
		}
		for _, turn := range p.beforeBegin {
			if turn.tx != nil || turn.batch.Number != 0 {
				t.Fatal("early transaction or reservation")
			}
		}
	})
}

// One writer finishes first, then the rest during its receipt.
// Before the window has enough samples the refilled reader parks behind
// the second callback. Once fragmentation is measured, refill as a group.
func TestOBFeedbackRetryFourRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ms = time.Millisecond
		const tick = 1800 * ms
		f := independentFixture(t, 8)
		rows := int64(18)
		f.maxKey = rows
		f.req.Remaining.Rows = &rows
		f.req.Window.End = time.Now().UTC().Add(time.Minute)
		start := time.Now()
		var reads atomic.Int64
		f.probe = func(_ int64, q string, tx bool) error {
			if !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") {
				reads.Add(1)
				time.Sleep(20 * ms)
			}
			return nil
		}
		var heads [5]atomic.Int64
		issue, settle := f.hooks.BeforeStatementWave, f.hooks.AfterCommitWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			heads[time.Since(start)/tick].CompareAndSwap(0, int64(bs[0].Writer.ConnectionID))
			return issue(ctx, bs)
		}
		f.deleteResult = func(id int64) (driver.Result, error) {
			i := time.Since(start) / tick
			end := start.Add((i + 1) * tick)
			if id != heads[i].Load() {
				end = end.Add(100 * ms)
			}
			time.Sleep(time.Until(end))
			return driver.RowsAffected(1), nil
		}
		var wave []int
		f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
			check := time.Since(start)/tick == 4
			time.Sleep(580 * ms)
			if check {
				wave = append(wave, len(rs))
				if got := reads.Load(); got != 16 {
					t.Errorf("early refill after %v: %d reads", wave, got)
				}
			}
			return settle(ctx, rs)
		}
		r := adaptiveRunner(t, f)
		if !r.SetPartitionPacingV4(10) {
			t.Fatal("V4")
		}
		out, err := r.Run(t.Context())
		if err != nil || out.Frozen || out.ConfirmedRows != rows || len(f.receipts) != int(rows) || reads.Load() != rows {
			t.Fatal(err, out.ConfirmedRows, len(f.receipts), reads.Load())
		}
		if len(wave) != 2 || wave[0] != 1 || wave[1] != 3 {
			t.Fatal(wave)
		}
		for i, rc := range f.receipts {
			if rc.Number != i+1 || rc.CommittedRows != int64(i+1) {
				t.Fatal("receipt order", i)
			}
		}
	})
}
