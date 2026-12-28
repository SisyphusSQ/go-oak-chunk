package periodic

import (
	"database/sql"
	"testing"
	"time"
)

func TestOBFeedbackHoldProvenWidth(t *testing.T) {
	// Rounded observations from a burst above target followed by two
	// near-target windows. No assumptions about the next window's load.
	peak := obPerformance{4912, 657 * time.Millisecond, 1400 * time.Millisecond}
	dip := obPerformance{4093, 911 * time.Millisecond, 1275 * time.Millisecond}
	flat := obPerformance{4089, 920 * time.Millisecond, 1400 * time.Millisecond}
	var f obFeedback
	for i, step := range []struct {
		m      obPerformance
		width  int
		reason string
	}{
		{peak, 8, "target"}, {dip, 8, "pressure"}, {flat, 8, "hold_latency"},
		{peak, 8, "target"}, {dip, 8, "pressure"}, {flat, 8, "hold_latency"},
		{flat, 7, "sustained_pressure"},
	} {
		if next, reason := f.decide(8, 8, step.m, 4200); next != step.width || reason != step.reason {
			t.Fatalf("step %d: got %d %s, want %d %s", i, next, reason, step.width, step.reason)
		}
	}
	if f != (obFeedback{cooldown: 2}) {
		t.Fatalf("pressure state leaked into cooldown: %+v", f)
	}
}

func TestOBFeedbackHoldProbe(t *testing.T) {
	base := obPerformance{3842, 701 * time.Millisecond, 1050 * time.Millisecond}
	spike := obPerformance{3859, 902 * time.Millisecond, 1250 * time.Millisecond}
	for _, tc := range []struct {
		name   string
		after  obPerformance
		want   int
		reason string
	}{
		{"recovered", obPerformance{4050, 710 * time.Millisecond, time.Second}, 8, "probe_gain"},
		{"costly_gain", obPerformance{4050, 902 * time.Millisecond, 1250 * time.Millisecond}, 8, "probe_gain"},
		{"target", obPerformance{4200, time.Second, 1300 * time.Millisecond}, 7, "target"},
		{"still_costly", spike, 6, "probe_latency"},
		{"no_second_grace", obPerformance{3910, 710 * time.Millisecond, time.Second}, 6, "probe_insufficient"},
		{"loss", obPerformance{3300, 700 * time.Millisecond, time.Second}, 6, "probe_insufficient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f obFeedback
			if n, _ := f.decide(6, 8, base, 4200); n != 7 {
				t.Fatal(n)
			}
			if n, why := f.decide(7, 8, spike, 4200); n != 7 || why != "probe_hold_latency" || f.probe != base {
				t.Fatalf("lost probe reference: %d %s %+v", n, why, f)
			}
			if n, why := f.decide(7, 8, tc.after, 4200); n != tc.want || why != tc.reason {
				t.Fatalf("got %d %s, want %d %s", n, why, tc.want, tc.reason)
			}
		})
	}
}

func TestOBFeedbackHoldProbeLoss(t *testing.T) {
	for _, tc := range []struct {
		rate   float64
		want   int
		reason string
	}{
		{3990, 8, "probe_hold_latency"}, // exactly 5% below 4200
		{3989, 7, "probe_latency"},
	} {
		var f obFeedback
		f.decide(7, 8, obPerformance{4200, 700 * time.Millisecond, time.Second}, 4300)
		m := obPerformance{tc.rate, 900 * time.Millisecond, 1250 * time.Millisecond}
		if n, why := f.decide(8, 8, m, 4300); n != tc.want || why != tc.reason {
			t.Fatalf("rate %.0f: got %d %s", tc.rate, n, why)
		}
	}
}

func TestOBFeedbackHoldAtCeiling(t *testing.T) {
	base := obPerformance{3800, 700 * time.Millisecond, time.Second}
	spike := obPerformance{3800, 900 * time.Millisecond, 1250 * time.Millisecond}
	var f obFeedback
	f.decide(7, 8, base, 4200)
	check := func(m obPerformance, want int, reason string) {
		t.Helper()
		if n, why := f.decide(8, 8, m, 4200); n != want || why != reason {
			t.Fatalf("got %d %s, want %d %s", n, why, want, reason)
		}
	}
	check(spike, 8, "probe_hold_latency")
	check(obPerformance{4050, 700 * time.Millisecond, time.Second}, 8, "ceiling")
	check(spike, 8, "pressure")
	check(spike, 7, "sustained_pressure")

	f = obFeedback{}
	f.decide(7, 8, base, 4200)
	check(obPerformance{3880, 700 * time.Millisecond, time.Second}, 8, "confirm_gain")
	check(spike, 7, "probe_latency")
	if f != (obFeedback{cooldown: 2}) {
		t.Fatal("confirmation survived backoff")
	}
}

func TestOBFeedbackHoldBoundaries(t *testing.T) {
	const ms = time.Millisecond
	// The threshold scales with the caller's goal. Only a proven target
	// or a near-target probe can hold. A ceiling alone is insufficient.
	for _, tc := range []struct {
		name      string
		width     int
		rate      float64
		mean, p95 time.Duration
		hold      bool
	}{
		{"floor", 7, 4500, 950, 1400, true},
		{"low_width", 6, 4600, 950, 1400, false},
		{"low_rate", 8, 4499, 950, 1400, false},
		{"zero", 8, 0, 950, 1400, false},
		{"mean_limit", 8, 4600, 1125, 1400, false},
		{"tail_limit", 8, 4600, 950, 1800, false},
		{"tail_only", 8, 4600, 700, 1200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := obPerformance{tc.rate, tc.mean * ms, tc.p95 * ms}
			for _, probe := range []bool{true, false} {
				var f obFeedback
				if probe {
					f.probe = obPerformance{4600, 700 * ms, 1000 * ms}
				} else {
					f.decide(tc.width, 8, obPerformance{5100, 700 * ms, 1000 * ms}, 5000)
					f.decide(tc.width, 8, m, 5000)
				}
				next, why := f.decide(tc.width, 8, m, 5000)
				want := tc.width - 1
				if tc.hold {
					want = tc.width
				}
				if next != want {
					t.Fatalf("probe=%t got %d %s, want %d", probe, next, why, want)
				}
				if tc.hold {
					if next, _ = f.decide(tc.width, 8, m, 5000); next != tc.width-1 || f.cooldown != 2 {
						t.Fatalf("unbounded hold: %+v", f)
					}
				}
			}
		})
	}
	for _, f := range []obFeedback{
		{probe: obPerformance{4499, 700 * ms, 1000 * ms}},
		{probe: obPerformance{4600, 700 * ms, 1000 * ms}, confirming: true},
		{held: obPerformance{4900, 700 * ms, 1000 * ms}, pressure: obFirstPressure},
	} {
		if next, why := f.decide(8, 8, obPerformance{4600, 950 * ms, 1400 * ms}, 5000); next != 7 {
			t.Fatalf("unexpected grace: %d %s", next, why)
		}
	}
}

func TestOBFeedbackHoldHardReduction(t *testing.T) {
	for _, reason := range []string{"slow_delete", "receipt_gap", "budget_refresh", "delete_timeout_4012", "lock_wait_1205", "mixed_budget_lock_wait"} {
		t.Run(reason, func(t *testing.T) {
			logged := make(chan obFeedbackEvent, 1)
			r := &obRun{conns: make([]*sql.Conn, 8), feedbackTarget: 4200, pressure: true, adaptive: true}
			p := &obPipeline{obRun: r, width: 8, feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { logged <- e }}}
			p.feedback.probe = obPerformance{4100, 700 * time.Millisecond, time.Second}
			if reason == "slow_delete" || reason == "receipt_gap" {
				p.feedback = obFeedback{held: obPerformance{4400, 700 * time.Millisecond, time.Second}, pressure: obFirstPressure}
			}
			if n, _ := p.feedback.decide(8, 8, obPerformance{4000, 900 * time.Millisecond, time.Second}, 4200); n != 8 || p.feedback.pressure != obLatencyHold {
				t.Fatal("missing hold", n)
			}
			// Seed both retry fields after decide consumes previous samples.
			p.feedback.retrying = true
			p.feedback.failedProbe = obPerformance{3500, 700 * time.Millisecond, time.Second}
			now := time.Now()
			turn := &obTurn{finished: now}
			switch reason {
			case "slow_delete":
				turn.deleteDiag.Elapsed = obSlowDelete
				p.tuneWidth([]*obTurn{turn}, now)
			case "receipt_gap":
				p.tuneWidth([]*obTurn{turn}, now.Add(750*time.Millisecond))
			case "budget_refresh":
				p.reduceWidth()
			case "delete_timeout_4012", "lock_wait_1205":
				job := obJob{lockWait: true}
				job.deleteDiag.ErrorNumber = 4012
				if reason == "lock_wait_1205" {
					job.deleteDiag.ErrorNumber = 1205
				}
				job.deleteDiag.Elapsed = time.Second
				p.reduceFor(p.lockPressure([]obJob{job}))
			default:
				p.reduceFor(reason, time.Second)
			}
			if p.width != 4 || p.feedback != (obFeedback{}) || !p.groupRecovery {
				t.Fatal("hold survived hard pressure")
			}
			select {
			case e := <-logged:
				if e.reason != reason || e.next != 4 || e.complete {
					t.Fatal(e)
				}
			case <-time.After(time.Second):
				t.Fatal("missing reduction log")
			}
		})
	}
}
