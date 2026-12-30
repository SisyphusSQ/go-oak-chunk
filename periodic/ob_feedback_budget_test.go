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

func TestOBFeedbackSteadyHighWidth(t *testing.T) {
	const ms = time.Millisecond
	for _, width := range []int{7, 8} {
		for _, tc := range []struct {
			name       string
			rate       float64
			mean, tail time.Duration
			want       bool
		}{
			{"relative", 4030, 901, 1425, false}, {"steady", 4050, 901, 1425, true}, {"loss", 3989, 901, 1425, false}, {"rising", 4050, 1020, 1425, false},
			{"tail", 4050, 901, 1650, false}, {"busy", 4050, 901, 1425, false}, {"throttle", 4050, 901, 1425, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w := &obFeedbackWindow{batches: 120, activeSum: 480}
				f := obFeedback{window: w}
				peak := obPerformance{4800, 700 * ms, 1100 * ms}
				dip := obPerformance{4050, 900 * ms, 1400 * ms}
				if tc.name == "relative" {
					dip.rate = 4150 // 4030 exceeds 95% of goal but loses more than 2% against 4150.
				}
				for _, m := range []obPerformance{peak, dip, dip} {
					if n, _ := f.decide(width, 8, m, 4200); n != width {
						t.Fatal(n)
					}
				}
				if tc.name == "busy" {
					w.activeSum = 780
				}
				if tc.name == "throttle" {
					w.stages.throttle = ms
				}
				m := obPerformance{tc.rate, tc.mean * ms, tc.tail * ms}
				n, reason := f.decide(width, 8, m, 4200)
				if tc.want {
					if n != width || reason != "hold_steady" {
						t.Fatalf("width %d: %d %s", width, n, reason)
					}
					n, reason = f.decide(width, 8, m, 4200)
				}
				if n != width-1 || reason != "sustained_pressure" || f.cooldown != 2 {
					t.Fatalf("unbounded grace %d %s", n, reason)
				}
			})
		}
	}
}

func TestOBFeedbackRecoverSlots(t *testing.T) {
	for _, tc := range []struct {
		name         string
		width, limit int
		recover      bool
	}{
		{"six", 6, 8, true}, {"seven", 7, 8, true}, {"flat", 7, 8, false},
		{"ceiling", 7, 7, false}, {"low", 5, 8, false}, {"pressure", 7, 8, false},
		{"busy", 7, 8, false}, {"throttle", 7, 8, false}, {"target", 7, 8, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 100, activeSum: 310}
			f := obFeedback{window: w, cooldown: 2}
			ref := obPerformance{3800, 800 * time.Millisecond, 1300 * time.Millisecond}
			if tc.name == "busy" {
				w.activeSum = 650
			}
			if n, why := f.decide(tc.width, tc.limit, ref, 4200); n != tc.width || why != "cooldown" {
				t.Fatal(n, why)
			}
			cur := ref
			cur.rate = 4000
			switch tc.name {
			case "pressure":
				cur.mean = time.Second
			case "flat":
				cur.rate = 3800
			case "throttle":
				w.stages.throttle = time.Millisecond
			case "target":
				cur.rate = 4300
			}
			n, why := f.decide(tc.width, tc.limit, cur, 4200)
			if tc.recover {
				if n != tc.width+1 || why != "recover_probe" || f.probe != cur {
					t.Fatal(n, why)
				}
				if n, why = f.decide(n, tc.limit, obPerformance{3000, time.Second, 1500 * time.Millisecond}, 4200); n != tc.width || why != "probe_latency" {
					t.Fatal(n, why)
				}
			} else if n != tc.width || f.probe.rate != 0 {
				t.Fatal(n, why)
			}
		})
	}
}

func TestOBFeedbackPreBeginAlignment(t *testing.T) {
	for _, tc := range []struct {
		name string
		want time.Duration
	}{
		{"one", 20}, {"pair", 20}, {"oldest", 5},
		{"three", 0}, {"throttled", 0}, {"unproven", 10},
		{"hold", 0}, {"early_event", 7}, {"recovering", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := adaptiveRunner(t, independentFixture(t, 8))
				if !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				now := time.Now()
				p := &obPipeline{obRun: r, width: 7, readCtx: t.Context(), running: 1, beforeBegin: []*obTurn{{beginReady: now}}, events: make(chan *obTurn, 1)}
				p.lastPermit = obIOInterval{now.Add(-200 * time.Millisecond), now}
				p.lastReceipts[1] = obIOInterval{now.Add(-120 * time.Millisecond), now}
				w := &obFeedbackWindow{batches: 20, permits: 12, activeSum: 80}
				w.stages.beginWait = 2 * time.Second
				p.feedback.window = w
				switch tc.name {
				case "pair", "oldest", "three", "throttled":
					b := &obTurn{beginReady: now}
					p.beforeBegin = append(p.beforeBegin, b)
					if tc.name == "oldest" {
						b.beginReady = now.Add(-15 * time.Millisecond)
					}
					if tc.name == "three" {
						p.beforeBegin = append(p.beforeBegin, b)
					}
					if tc.name == "throttled" {
						b.throttle = time.Millisecond
					}
				case "unproven":
					w.permits = 9
				case "hold":
					p.feedback.pressure = obLatencyHold
				case "recovering":
					p.groupRecovery = true
				case "early_event":
					go func() { time.Sleep(7 * time.Millisecond); p.events <- &obTurn{obJob: obJob{phase: "await_begin"}} }()
				}
				p.groupBeforeBegin(t.Context())
				if got := time.Since(now); got != tc.want*time.Millisecond {
					t.Fatalf("wait=%v", got)
				}
			})
		})
	}
}

func TestOBFeedbackPermitBudget(t *testing.T) {
	for _, tc := range []struct {
		name string
		soft bool
	}{
		{"ledger", true}, {"ledger_floor", false}, {"ledger_invalid", false}, {"ledger_mixed", true}, {"ledger_dispatch", true}, {"ledger_short", false}, {"ledger_age", false}, {"ledger_peer", false},
		{"permit", true}, {"dispatch", true}, {"repeated", false},
		{"recovering", false}, {"commit", false}, {"mixed_error", false},
		{"slow", false}, {"gap", false}, {"expired", false},
		{"queue", false}, {"short_permit", false}, {"other_wave", false},
		{"undo_unknown", false}, {"precheck", false}, {"legacy", false},
		{"pressure", false}, {"cooldown", false}, {"dispatch_gap", true},
		{"peer", true}, {"peer_first", true}, {"peer_old_wave", false}, {"peer_only", false}, {"peer_stop", false}, {"peer_unknown", false},
		{"dispatch_peer", true}, {"dispatch_unlinked", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := adaptiveRunner(t, independentFixture(t, 8))
				if tc.name != "legacy" && !r.SetPartitionPacingV4(4200) {
					t.Fatal("V4")
				}
				now := time.Now()
				p := &obPipeline{obRun: r, width: 8, agedByBudget: true, lastPermit: obIOInterval{now.Add(-3 * time.Second), now}}
				j := &obJob{part: "p1", phase: "guard", effect: NoWrite, guardEntered: true, permitRolledBack: true, beginRequested: now.Add(-3300 * time.Millisecond), remaining: 1650 * time.Millisecond, reserve: 4 * time.Second}
				j.batch.Number, j.batch.Limit, j.batch.Next.Partition = 2, 1000, j.part
				j.trace.registered = now
				j.trace.point, j.trace.reason = "after_permit", "budget"
				jobs := []obJob{{effect: Committed}}
				p.issued = []*obTurn{{}}
				switch tc.name {
				case "dispatch", "precheck", "dispatch_gap", "dispatch_peer", "dispatch_unlinked":
					p.agedByBudget = false
					j.permitRolledBack = false
					j.trace.point, j.trace.reason = "precheck", ""
					j.err = errOBDispatchBudget
					j.trace.dispatched = now.Add(40 * time.Millisecond)
					j.budgetAt = j.trace.dispatched
					if tc.name == "precheck" {
						j.budgetAt = now.Add(3 * time.Second)
					}
				case "cooldown":
					p.feedback.cooldown = 2
				case "recovering":
					p.groupRecovery = true
				case "repeated":
					p.recovery.streak = 1
				case "pressure":
					p.feedback.pressure = obFirstPressure
				case "commit":
					jobs[0].effect = RolledBack
					jobs[0].err = ErrOBCommitBudget
				case "mixed_error":
					jobs[0].lockWait = true
				case "slow":
					jobs[0].deleteDiag.Elapsed = obSlowDelete
				case "gap":
					p.issued[0].receiptOrder = obReceiptGapLimit
				case "expired":
					j.remaining = 0
				case "queue":
					j.beginRequested = now.Add(-7 * time.Second)
				case "ledger", "ledger_short", "ledger_age", "ledger_peer", "ledger_floor", "ledger_invalid", "ledger_mixed", "ledger_dispatch":
					p.lastPermit.start = now.Add(-480 * time.Millisecond)
					j.beginRequested = now.Add(-1200 * time.Millisecond)
					j.remaining, j.reserve = 2688*time.Millisecond, 3267*time.Millisecond
					j.receiptOverlap, j.permitOverlap = 150*time.Millisecond, 100*time.Millisecond
					switch tc.name {
					case "ledger_floor":
						p.lastPermit.start = now.Add(-140 * time.Millisecond)
						j.receiptOverlap = 600 * time.Millisecond
					case "ledger_invalid":
						j.receiptOverlap = 750 * time.Millisecond
					case "ledger_mixed":
						p.lastPermit.start = now.Add(-700 * time.Millisecond)
					case "ledger_dispatch":
						p.agedByBudget = false
						j.permitRolledBack = false
						j.err = errOBDispatchBudget
						j.budgetAt = now.Add(40 * time.Millisecond)
						j.trace.point, j.trace.reason = "before_delete", ""
					case "ledger_short":
						j.permitOverlap = 49 * time.Millisecond
					case "ledger_age":
						j.beginRequested = now.Add(-1500 * time.Millisecond)
					}
				case "short_permit":
					p.lastPermit.start = now.Add(-100 * time.Millisecond)
				case "other_wave":
					j.trace.registered = now.Add(-time.Second)
				case "undo_unknown":
					j.permitRolledBack = false
				}
				aged := []*obJob{j}
				switch tc.name {
				case "ledger_dispatch":
					jobs, aged, _ = splitOBDispatch(append(jobs, *j))
					if len(aged) != 1 || len(jobs) != 1 {
						t.Fatal("dispatch suffix")
					}
				case "ledger_mixed":
					peer := *j
					peer.batch.Number++
					peer.remaining -= 100 * time.Millisecond
					aged = append(aged, &peer)
				case "ledger_peer":
					peer := *j
					peer.batch.Number++
					peer.receiptOverlap = 0
					aged = append(aged, &peer)
				case "dispatch_gap":
					p.issued = append(p.issued, &obTurn{obJob: *j, receiptOrder: time.Second})
				case "peer", "peer_first", "peer_old_wave", "peer_only", "peer_stop", "peer_unknown", "dispatch_peer", "dispatch_unlinked":
					j.reserve = 1660 * time.Millisecond
					peer := *j
					peer.batch.Number++
					peer.beginRequested = peer.beginRequested.Add(30 * time.Millisecond)
					peer.remaining += 30 * time.Millisecond
					if j.err == nil {
						peer.trace.reason = "peer_budget"
						if tc.name == "peer_stop" {
							peer.trace.reason = "peer_stop"
						}
						if tc.name == "peer_unknown" {
							peer.permitRolledBack = false
						}
					} else {
						j.gate = &obDispatchGate{aged: true}
						peer.previous = j.gate
						if tc.name == "dispatch_unlinked" {
							peer.previous = nil
						}
					}
					aged = append(aged, &peer)
					if tc.name == "peer_first" {
						aged[0], aged[1] = aged[1], aged[0]
					}
					if tc.name == "peer_old_wave" {
						peer.trace.registered = now.Add(-time.Second)
					}
					if tc.name == "peer_only" {
						aged = aged[1:]
					}
				}
				got := p.permitBudgetDelay(jobs, aged)
				if tc.name == "ledger_mixed" && got != 950*time.Millisecond {
					t.Fatal(got)
				}
				if (got > 0) != tc.soft {
					t.Fatalf("permit delay %s", got)
				}
				if tc.name == "permit" {
					logs := make(chan obFeedbackEvent, 1)
					p.feedbackLogger = &obFeedbackLogger{sink: func(e obFeedbackEvent) { logs <- e }}
					p.resetWidth(p.width-1, "permit_budget", got)
					e := <-logs
					if !p.groupRecovery || p.width != 7 || !strings.Contains(e.String(), "width=8 next=7 limit=8 reason=permit_budget trigger_us=3000000 ") {
						t.Fatal(e.String())
					}
				}
			})
		})
	}
}

// Exercise the real guard, rollback, suffix receipts and controller handshake.
// Only the first proven registration stall at eight should restart at seven.
func TestOBPermitBudgetRestart(t *testing.T) {
	for _, mode := range []string{"recover", "repeat", "dispatch", "lost_release", "lost_confirm"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 8)
				configureOBDrivers(t, f, func(_ uint64, s *mysqlScript) {
					exec := s.exec
					s.exec = func(q string, args []driver.NamedValue) (driver.Result, error) {
						// Check the fixture's 3 s ceiling minus the 300 ms proof reserve.
						if !strings.Contains(q, " QUERY_TIMEOUT(2700000)") {
							t.Errorf("unexpected statement budget")
						}
						return exec(strings.Replace(q, " QUERY_TIMEOUT(2700000)", "", 1), args)
					}
				})
				rows := int64(1250)
				f.maxKey = rows
				f.req.Remaining.Rows = &rows
				f.req.Window.End = time.Now().UTC().Add(12 * time.Minute)
				var active, peak, after, started atomic.Int32
				var reached atomic.Bool
				f.deleteResult = func(int64) (driver.Result, error) {
					n := active.Add(1)
					defer active.Add(-1)
					if n == 8 {
						reached.Store(true)
					}
					if after.Load() > 0 && started.Add(1) <= 24 {
						for old := peak.Load(); old < n && !peak.CompareAndSwap(old, n); old = peak.Load() {
						}
					}
					time.Sleep(950 * time.Millisecond)
					return driver.RowsAffected(1), nil
				}
				var delayed atomic.Int64
				var candidates atomic.Int32
				f.probe = func(id int64, q string, tx bool) error {
					// Hold the other readers behind the first dispatch. A later
					// registration would be a separate wave and require hard backoff.
					if mode == "dispatch" && !tx && strings.HasPrefix(q, "SELECT /*+ PARALLEL(1)") && reached.Load() && after.Load() == 0 && candidates.Add(1) > 1 {
						time.Sleep(1500 * time.Millisecond)
					}
					if tx && q == obRouteSQL && delayed.CompareAndSwap(id, -1) {
						time.Sleep(200 * time.Millisecond)
					}
					return nil
				}
				permit := f.hooks.BeforeStatementWave
				stalls, released, confirms := 0, 0, 0
				f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
					if reached.Load() && (stalls == 0 || mode == "repeat" && stalls == 1 && confirms == 1) {
						stalls++
						if mode == "dispatch" || stalls == 2 {
							time.Sleep(1200 * time.Millisecond)
							delayed.Store(int64(bs[0].Writer.ConnectionID))
						} else {
							time.Sleep(2100 * time.Millisecond)
						}
					}
					return permit(ctx, bs)
				}
				f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, age time.Duration) error {
					want := 2100 * time.Millisecond
					if mode == "dispatch" || stalls == 2 {
						want = 1400 * time.Millisecond
					}
					if age != want {
						t.Error("unexpected release", age)
					}
					released++
					if mode == "lost_release" {
						return ErrReceipt
					}
					return nil
				}
				r := adaptiveRunner(t, f)
				if !r.SetPartitionPacingV4(4200) || !r.SetPartitionDeleteBudgetV1() {
					t.Fatal("activation")
				}
				r.recovery.confirm = func(_ context.Context, id int, limit string, bs []Batch, effects []Effect, confirmed int64, next int) error {
					confirms++
					if limit != "" || id != confirms || confirmed != int64(len(f.receipts)) || int(confirmed)+released+1 != next || effects[len(bs)-1] != NoWrite {
						t.Error("recovery evidence")
					}
					if mode == "lost_confirm" {
						return ErrReceipt
					}
					after.Store(int32(id))
					return nil
				}
				out, err := r.Run(t.Context())
				t.Logf("stalls=%d released=%d confirmations=%d peak after restart=%d confirmed=%d", stalls, released, confirms, peak.Load(), out.ConfirmedRows)
				if released == 0 {
					t.Fatal("missing injection")
				}
				if mode == "lost_release" || mode == "lost_confirm" {
					if err == nil || !out.Frozen || r.recovery.total != 0 || started.Load() != 0 {
						t.Fatal("unverified restart", err)
					}
					return
				}
				want := int32(7)
				if mode == "repeat" {
					want = 3
				}
				if err != nil || out.Frozen || out.ConfirmedRows != rows || len(f.receipts) != int(rows) || r.recovery.total != stalls || peak.Load() != want || len(out.Pending)+len(out.Deferred) != 0 {
					t.Fatal("restart or settlement", err)
				}
			})
		})
	}
}

// Run a real candidate through admission, release, controller confirmation
// and reporting. Model the preceding serialized receipt interval on the
// coordinator's clock while the pinned writer waits for registration.
func TestOBFeedbackLedgerDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ms = time.Millisecond
		ctx := t.Context()
		f := independentFixture(t, 8)
		permit := f.hooks.BeforeStatementWave
		f.hooks.BeforeStatementWave = func(ctx context.Context, bs []Batch) ([]StatementPermit, error) {
			time.Sleep(480 * ms)
			return permit(ctx, bs)
		}
		released, confirmed := false, false
		f.hooks.ReleaseAgedBatch = func(_ context.Context, b Batch, age time.Duration) error {
			released = b.Number == 1 && age == 1430*ms
			return nil
		}
		r := adaptiveRunner(t, f)
		if !r.SetPartitionPacingV4(4200) || !r.SetPartitionDeleteBudgetV1() {
			t.Fatal("V4")
		}
		r.recovery.confirm = func(_ context.Context, id int, limit string, bs []Batch, effects []Effect, rows int64, next int) error {
			confirmed = released && id == 1 && limit == "" && len(bs) == 1 && len(effects) == 1 && effects[0] == NoWrite && rows == 0 && next == 2
			return nil
		}
		logs := make(chan obFeedbackEvent, 1)
		p := &obPipeline{obRun: r, width: 8, out: &OBResult{NextNumber: 1}, free: []int{0}, parts: r.req.Plan.Partitions[:1:1], lastPreparedBackend: make([]uint64, 8), events: make(chan *obTurn, 8), readCtx: ctx, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { logs <- e }}}
		p.rateCtx, p.stopRate = context.WithCancel(ctx)
		defer p.stopRate()
		p.rate.init(8, 10000)
		if err := p.fill(ctx); err != nil {
			t.Fatal(err)
		}
		p.receive()
		for i := 0; i < 2 && p.canPrepare(); i++ {
			p.startPreparations(ctx)
			p.receive()
		}
		if len(p.ready) != 1 || !p.ready[0].preparedOK {
			t.Fatal("missing writer")
		}
		start := time.Now()
		time.Sleep(950 * ms)
		p.lastReceipts[1] = obIOInterval{start, time.Now()}
		p.admit(ctx)
		if len(p.aged) != 1 || p.aged[0].receiptOverlap != 950*ms {
			t.Fatalf("aged=%d limit=%s", len(p.aged), r.transactionLimit())
		}
		if err := p.drain(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if !confirmed || p.out.Frozen || p.out.Ack != Durable || p.width != 7 || !p.groupRecovery || f.writes.Load() != 0 || r.recovery.total != 1 {
			t.Fatal(confirmed, p.width, p.out.Ack)
		}
		if e := <-logs; !strings.Contains(e.String(), "width=8 next=7 limit=8 reason=ledger_budget trigger_us=1430000 ") {
			t.Fatal(e.String())
		}
	})
}
