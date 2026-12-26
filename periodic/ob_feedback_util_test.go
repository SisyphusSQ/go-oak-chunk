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

// A short out-of-order completion leaves two free slots. V4 may overlap
// one candidate read with the wait, but it must not start a transaction.
func TestOBFeedbackGapRead(t *testing.T) {
	for _, mode := range []string{"v4", "v3", "old", "slow", "recovery", "no_credit"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				r := adaptiveRunner(t, independentFixture(t, 4))
				if mode != "v3" && !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				now := time.Now()
				if mode == "old" {
					now = now.Add(-750 * time.Millisecond)
				}
				p := &obPipeline{obRun: r, width: 4, out: &OBResult{}, free: []int{2, 3}, parts: r.req.Plan.Partitions[2:4],
					lastPreparedBackend: make([]uint64, 4), readCtx: ctx, rateCtx: ctx, events: make(chan *obTurn, 4),
					issued: []*obTurn{{}, {finished: now}}, groupRecovery: mode == "recovery"}
				if mode == "slow" {
					p.issued[1].deleteDiag.Elapsed = obSlowDelete
				}
				p.rate.init(4, 10000)
				if mode == "no_credit" {
					zero := int64(0)
					r.req.Remaining.Rows = &zero
				}
				if err := p.fill(ctx); err != nil {
					t.Fatal(err)
				}
				if mode != "v4" {
					if p.running != 0 {
						t.Fatal("unexpected speculation")
					}
					return
				}
				if p.running != 1 || p.reserved != 1 {
					t.Fatalf("readers=%d reserved=%d", p.running, p.reserved)
				}
				p.receive()
				if err := p.fill(ctx); err != nil {
					t.Fatal(err)
				}
				if p.running != 0 || len(p.beforeBegin) != 1 || p.canPrepare() {
					t.Fatal("unbounded or early admission")
				}
				p.startPreparations(ctx)
				if p.preparing != 0 || len(p.beforeBegin) != 1 || p.beforeBegin[0].tx != nil || p.beforeBegin[0].batch.Number != 0 {
					t.Fatal("opened behind gap")
				}
				p.issued[0].finished = time.Now()
				if p.canPrepare() {
					t.Fatal("before durable receipt")
				}
				p.issued = []*obTurn{{}, {}}
				p.width = 2
				if p.canPrepare() {
					t.Fatal("new width exceeded")
				}
				p.issued = nil
				if !p.canPrepare() {
					t.Fatal("stuck after acknowledgement")
				}
			})
		})
	}
}

// A proven gain below target can advance earlier than a normal window.
// One uncertain probe may collect a second sample, never a third.
func TestOBFeedbackUtilProbe(t *testing.T) {
	const ms = time.Millisecond
	for _, tc := range []struct {
		name                                           string
		width, seconds, rate, mean, tail, active, want int
		reason                                         string
	}{
		{"relative_tail", 6, 16, 3480, 980, 1450, 4, 6, ""},
		{"relative_mean", 6, 16, 3480, 990, 1400, 4, 6, ""},
		{"clean_gain", 6, 16, 3480, 980, 1400, 4, 7, "probe_gain"},
		{"too_early", 6, 14, 3480, 980, 1450, 4, 6, ""},
		{"tail_pressure", 6, 16, 3480, 980, 1750, 4, 6, ""},
		{"same_gain_fast", 6, 30, 3060, 900, 1150, 4, 6, "probe_recheck"},
		{"same_gain_slow", 6, 30, 3060, 1150, 1600, 4, 6, "probe_recheck"},
		{"small_gain", 6, 30, 3100, 1010, 1450, 4, 6, "probe_recheck"},
		{"saturated", 6, 30, 3100, 1010, 1450, 5, 5, "probe_latency"},
		{"throttled", 6, 30, 3100, 1010, 1450, 4, 5, "probe_latency"},
		{"flat", 6, 30, 3000, 1010, 1450, 4, 5, "probe_latency"},
		{"slow_tail", 6, 30, 3100, 1010, 1650, 4, 5, "probe_latency"},
		{"high_width_fast", 8, 30, 3840, 1020, 1525, 5, 8, "probe_recheck"},
		{"low_width", 5, 30, 3060, 1150, 1600, 3, 4, "probe_latency"},
		{"mean_boundary", 6, 30, 3060, 1200, 1600, 4, 5, "probe_latency"},
		{"high_width", 8, 30, 3840, 1133, 1525, 5, 8, "probe_recheck"},
		{"loss", 8, 30, 3740, 1133, 1525, 5, 7, "probe_latency"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := adaptiveRunner(t, independentFixture(t, 8))
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				logs := make(chan obFeedbackEvent, 2)
				p := &obPipeline{obRun: r, width: tc.width, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { logs <- e }}}
				base := obPerformance{3000, 900 * ms, 1200 * ms}
				if tc.width == 8 {
					base = obPerformance{3964, 950 * ms, 1300 * ms}
				}
				p.feedback.probe = base
				w := &obFeedbackWindow{}
				p.feedback.window = w
				run := func() {
					now := time.Now()
					rows := int64(tc.rate * tc.seconds)
					batches := max(int64(8*tc.width), (rows+999)/1000)
					*w = obFeedbackWindow{
						start: now.Add(-time.Duration(tc.seconds) * time.Second), rows: rows, batches: batches,
						total:     time.Duration(batches) * time.Duration(tc.mean) * ms,
						activeSum: batches * int64(tc.active), activePeak: int64(tc.width),
					}
					if tc.name == "throttled" {
						w.stages.throttle = ms
					}
					w.latency[tc.tail/25] = batches
					p.observeFeedback([]*obTurn{{sample: w, obJob: obJob{effect: Committed, n: 1000}}}, now)
					synctest.Wait()
				}
				run()
				reason := ""
				if len(logs) > 0 {
					reason = (<-logs).reason
				}
				if reason != tc.reason || p.width != tc.want {
					t.Fatalf("got %d %s", p.width, reason)
				}
				if reason == "probe_recheck" {
					if p.feedback.probe != base {
						t.Fatal("lost comparison baseline")
					}
					run()
					if p.width != tc.width-1 || p.feedback.cooldown != 2 {
						t.Fatal("unbounded probe")
					}
				}
			})
		})
	}
}

// The fifth page needs 180 ms. The second receipt keeps the ordered
// prefix open for another 300 ms after the first slot becomes reusable.
func TestOBFeedbackReadOverlap(t *testing.T) {
	measure := func(v4, lost bool) time.Duration {
		var elapsed time.Duration
		synctest.Test(t, func(t *testing.T) {
			f := independentFixture(t, 4)
			rows := int64(5)
			f.req.Remaining.Rows = &rows
			if lost {
				ack := f.hooks.AfterCommitWave
				f.hooks.AfterCommitWave = func(ctx context.Context, rs []Receipt) error {
					if rs[0].Number == 2 {
						return ErrReceipt
					}
					return ack(ctx, rs)
				}
			}
			var numbers [5]atomic.Int32
			var read atomic.Bool
			authorize := f.hooks.BeforeStatementWave
			f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
				for _, b := range bs {
					if b.Number == 5 && len(f.receipts) != 4 {
						t.Fatal("premature registration")
					}
					numbers[b.Writer.ConnectionID].Store(int32(b.Number))
				}
				return authorize(ctx, bs)
			}
			f.probe = func(id int64, q string, tx bool) error {
				if !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && numbers[id].Load() > 0 && read.CompareAndSwap(false, true) {
					time.Sleep(180 * time.Millisecond)
				}
				return nil
			}
			f.deleteResult = func(id int64) (driver.Result, error) {
				switch numbers[id].Load() {
				case 1:
					time.Sleep(200 * time.Millisecond)
				case 2:
					time.Sleep(500 * time.Millisecond)
				default:
					time.Sleep(50 * time.Millisecond)
				}
				return driver.RowsAffected(1), nil
			}
			r := adaptiveRunner(t, f)
			if v4 && !r.SetPartitionPacingV4(4200) {
				t.Fatal("V4")
			}
			start := time.Now()
			out, err := r.Run(t.Context())
			elapsed = time.Since(start)
			if lost {
				if !read.Load() || err == nil || !out.Frozen || f.writes.Load() != 4 || len(f.calls) != 4 || out.ConfirmedRows != 1 {
					t.Fatalf("lost receipt: err=%v writes=%d issued=%d confirmed=%d frozen=%v", err, f.writes.Load(), len(f.calls), out.ConfirmedRows, out.Frozen)
				}
				return
			}
			if err != nil || !read.Load() || out.ConfirmedRows != 5 || len(f.receipts) != 5 || out.Frozen {
				t.Fatalf("confirmed=%d err=%v", out.ConfirmedRows, err)
			}
			for i, rc := range f.receipts {
				if rc.Number != i+1 || rc.CommittedRows != int64(i+1) {
					t.Fatal("out of order")
				}
			}
		})
		return elapsed
	}
	measure(true, true)
	old, now := measure(false, false), measure(true, false)
	t.Logf("V3 %s V4 %s", old, now)
	if old-now < 170*time.Millisecond {
		t.Fatal("lost candidate overlap")
	}
}

func TestOBFeedbackStageMeans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := adaptiveRunner(t, independentFixture(t, 4))
		if !r.SetPartitionPacingV4(4200) {
			t.Fatal("V4")
		}
		logs := make(chan obFeedbackEvent, 1)
		p := &obPipeline{obRun: r, width: 4, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { logs <- e }}}
		now := time.Now()
		w := &obFeedbackWindow{}
		p.feedback.window = w
		const u = time.Microsecond
		a := &obTurn{sample: w, gapRead: true, candidate: 2 * u, throttle: 4 * u, beginWait: 6 * u, prepare: 8 * u, queued: 10 * u, permit: 12 * u,
			receiptOrder: 24 * u, receiptCoordinator: 26 * u, settlement: 28 * u,
			obJob: obJob{n: 1000, effect: Committed, routeElapsed: 20 * u, commitElapsed: 22 * u,
				trace: obWriteTrace{registered: now, checked: now.Add(14 * u), dispatched: now.Add(30 * u)}}}
		b := &obTurn{sample: w, obJob: obJob{n: 1000, effect: Committed}}
		ignored := *a
		ignored.effect = RolledBack
		p.observeFeedback([]*obTurn{a, b, &ignored}, now)
		p.reportFeedback(w, now.Add(time.Second), obFeedbackEvent{reason: "run_end"})
		*w = obFeedbackWindow{}
		synctest.Wait()
		event := <-logs
		s := event.String()
		for _, want := range strings.Fields("candidate_mean_us=1 throttle_mean_us=2 begin_wait_mean_us=3 prepare_mean_us=4 queue_mean_us=5 permit_mean_us=6 precheck_mean_us=7 gate_mean_us=8 post_delete_proof_mean_us=10 commit_mean_us=11 receipt_order_mean_us=12 receipt_coordinator_mean_us=13 settlement_mean_us=14 gap_read_batches=1") {
			if !strings.Contains(" "+s+" ", " "+want+" ") {
				t.Fatalf("missing %s in %s", want, s)
			}
		}
	})
}

func TestOBFeedbackEarlyCheckOnce(t *testing.T) {
	r := adaptiveRunner(t, independentFixture(t, 8))
	if !r.SetPartitionPacingV4(4200) {
		t.Fatal("V4")
	}
	p := &obPipeline{obRun: r, width: 6}
	p.feedback.probe = obPerformance{3000, time.Second, 1400 * time.Millisecond}
	w := obFeedbackWindow{rows: 51000, batches: 60, total: 60 * time.Second, activeSum: 240}
	w.latency[56] = 60
	if !p.feedbackDue(&w, 15*time.Second) {
		t.Fatal("expected early gain")
	}
	for _, mode := range []string{"throttle", "cooldown", "confirming", "recovery", "baseline", "pressure", "seven", "near", "saturated"} {
		t.Run(mode, func(t *testing.T) {
			runner, window := &obPipeline{obRun: r, width: p.width, feedback: p.feedback}, w
			window.earlyChecked = false
			switch mode {
			case "throttle":
				window.stages.throttle = time.Microsecond
			case "cooldown":
				runner.feedback.cooldown = 1
			case "confirming":
				runner.feedback.confirming = true
			case "recovery":
				runner.groupRecovery = true
			case "baseline":
				runner.feedback.probe = obPerformance{}
			case "pressure":
				runner.feedback.pressure = obLatencyHold
			case "seven":
				runner.width = 7
			case "near":
				window.rows = 56700
			case "saturated":
				window.activeSum = 271
			}
			if runner.feedbackDue(&window, 15*time.Second) {
				t.Fatal("unsafe early decision")
			}
			if !runner.feedbackDue(&window, 30*time.Second) {
				t.Fatal("missed regular window")
			}
		})
	}
	w.earlyChecked = false
	w.rows = 48000
	if p.feedbackDue(&w, 15*time.Second) {
		t.Fatal("small gain")
	}
	w.rows, w.batches, w.activeSum, w.total, w.latency[56] = 68000, 80, 320, 80*time.Second, 80
	if p.feedbackDue(&w, 20*time.Second) || !p.feedbackDue(&w, 30*time.Second) {
		t.Fatal("sampled twice or lost regular decision")
	}
}

func TestOBFeedbackRecheckBounds(t *testing.T) {
	const ms = time.Millisecond
	w := &obFeedbackWindow{batches: 100, activeSum: 500}
	for _, tc := range []struct {
		base, current float64
		want          int
	}{
		{4100, 3895, 8}, {4100, 3894, 7}, // 5% loss while still near target
		{3900, 3780, 8}, {3900, 3779, 7}, // 90% of target while loss stays below 5%
	} {
		f := obFeedback{window: w, probe: obPerformance{tc.base, 950 * ms, 1300 * ms}}
		if next, why := f.decide(8, 8, obPerformance{tc.current, 1000 * ms, 1500 * ms}, 4200); next != tc.want {
			t.Fatalf("%+v: %d %s", tc, next, why)
		}
	}
	if s := (obStageTotals{}).summary(0); !strings.Contains(s, "candidate_mean_us=0 ") || !strings.HasSuffix(s, "gap_read_batches=0") {
		t.Fatal(s)
	}
}
