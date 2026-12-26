//go:build go1.25

package periodic

import (
	"database/sql/driver"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOBFeedbackOptIn(t *testing.T) {
	f := independentFixture(t, 8)
	f.req.Remaining.RowsPerSec = 3000
	r := pressureRunner(t, f)
	if r.SetPartitionPacingV4(4200) || !r.SetPartitionPacingV3() || r.SetPartitionPacingV4(0) || r.SetPartitionPacingV4(-1) {
		t.Fatal("missing prerequisites or invalid target")
	}
	if !r.SetPartitionPacingV4(4200) || r.feedbackTarget != 3000 || r.SetPartitionPacingV4(3000) {
		t.Fatal("invalid negotiation or target")
	}
	r = adaptiveRunner(t, independentFixture(t, 8))
	if _, err := r.Run(t.Context()); err != nil || r.SetPartitionPacingV4(4200) {
		t.Fatal("late activation", err)
	}
}

// Use the real admission and receipt path. The fixture deletes one row per
// batch, so its target is in single rows/s, not production-sized batches.
func TestOBFeedbackPipeline(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target int64
		peak   int32
		rate   int64
	}{
		{"hold", 4, 4, 10000}, {"step", 5, 5, 10000}, {"cap", 10, 8, 10000},
		{"rate_bound", 3, 4, 3}, {"lower_approval", 4200, 4, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := independentFixture(t, 8)
				rows := int64(900)
				f.req.Window.End = time.Now().UTC().Add(10 * time.Minute)
				f.maxKey = rows
				f.req.Remaining.Rows = &rows
				f.req.Remaining.RowsPerSec = tc.rate
				var active, peak atomic.Int32
				f.deleteResult = func(int64) (driver.Result, error) {
					n := active.Add(1)
					defer active.Add(-1)
					for old := peak.Load(); old < n && !peak.CompareAndSwap(old, n); old = peak.Load() {
					}
					time.Sleep(950 * time.Millisecond)
					return driver.RowsAffected(1), nil
				}
				r := adaptiveRunner(t, f)
				if !r.SetPartitionPacingV4(tc.target) {
					t.Fatal("V4 refused")
				}
				start := time.Now()
				out, err := r.Run(t.Context())
				t.Logf("peak=%d confirmed=%d elapsed=%s", peak.Load(), out.ConfirmedRows, time.Since(start))
				if time.Since(start) < time.Duration(rows-8)*time.Second/time.Duration(tc.rate) {
					t.Fatal("shared rate exceeded")
				}
				if err != nil || peak.Load() != tc.peak || out.ConfirmedRows != rows || len(f.receipts) != int(rows) || out.Frozen || len(out.Pending)+len(out.Deferred) != 0 {
					t.Fatal("wrong peak or settlement", err)
				}
			})
		})
	}
}

func (f *obFeedback) nextWidth(width, limit int, current obPerformance, goal float64) int {
	next, _ := f.decide(width, limit, current, goal)
	return next
}

func TestOBFeedbackDecisions(t *testing.T) {
	baseline := obPerformance{3600, 900 * time.Millisecond, time.Second}
	for _, tc := range []struct {
		name      string
		rate      float64
		mean, p95 time.Duration
		want      int
	}{
		{"flat", 3600, 900, 1000, 4},
		{"minor_gain_cost", 3740, 1020, 1100, 4},
		{"mean_plateau", 3650, 1050, 1100, 4},
		{"tail_plateau", 3650, 910, 1200, 4},
		{"clear_loss", 3300, 900, 1000, 4},
		{"gain", 3900, 1050, 1200, 6},
		{"at_target", 4200, 1150, 1350, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f obFeedback
			if f.nextWidth(4, 8, baseline, 4200) != 5 {
				t.Fatal("did not probe")
			}
			current := obPerformance{tc.rate, tc.mean * time.Millisecond, tc.p95 * time.Millisecond}
			if got := f.nextWidth(5, 8, current, 4200); got != tc.want {
				t.Fatalf("width %d, want %d", got, tc.want)
			}
			if tc.want == 4 {
				for _, want := range []int{4, 4, 5} {
					if got := f.nextWidth(4, 8, baseline, 4200); got != want {
						t.Fatalf("cooldown width %d, want %d", got, want)
					}
				}
			}
		})
	}
}

func TestOBFeedbackSustainedPressure(t *testing.T) {
	steady := obPerformance{4250, 900 * time.Millisecond, time.Second}
	slow := obPerformance{3500, 1200 * time.Millisecond, 1500 * time.Millisecond}
	var f obFeedback
	width := 8
	for i, m := range []obPerformance{steady, slow, steady, slow, slow} {
		width = f.nextWidth(width, 8, m, 4200)
		if width != []int{8, 8, 8, 8, 7}[i] {
			t.Fatalf("window %d width %d", i, width)
		}
	}
	f = obFeedback{}
	for i, m := range []obPerformance{steady, {rate: 4199}, {rate: 4170}} {
		if got := f.nextWidth(5, 8, m, 4200); got != []int{5, 5, 6}[i] {
			t.Fatalf("window %d width %d", i, got)
		}
	}
}

func TestOBFeedbackCoolingAtTarget(t *testing.T) {
	f := obFeedback{cooldown: 2}
	for i, rate := range []float64{4200, 4250, 4190, 4150} {
		if got := f.nextWidth(5, 8, obPerformance{rate: rate}, 4200); got != []int{5, 5, 5, 6}[i] {
			t.Fatalf("window %d width %d", i, got)
		}
	}
}

func TestOBFeedbackWindow(t *testing.T) {
	r := adaptiveRunner(t, independentFixture(t, 6))
	if !r.SetPartitionPacingV4(4200) {
		t.Fatal("activation")
	}
	start := time.Now()
	p := &obPipeline{obRun: r, width: 4}
	w := &obFeedbackWindow{}
	p.feedback.window = w
	turn := &obTurn{sample: w, obJob: obJob{effect: Committed, n: 900, limit: 1000}}
	turn.deleteDiag.Elapsed = 901 * time.Millisecond
	stale := *turn
	stale.sample = &obFeedbackWindow{}
	rolled := *turn
	rolled.effect = RolledBack
	p.observeFeedback([]*obTurn{turn}, start.Add(-time.Minute))
	p.observeFeedback([]*obTurn{turn}, start.Add(-50*time.Second))
	p.observeFeedback([]*obTurn{&stale, turn}, start.Add(-time.Second))
	p.observeFeedback([]*obTurn{turn}, start)
	p.observeFeedback([]*obTurn{&rolled}, start.Add(time.Second))
	if w.start != start || w.batches != 1 || w.rows != 900 {
		t.Fatal("stale or non-committed work counted")
	}
	// 152 partially filled batches over 36s. Candidate count and a fixed
	// 30s divisor would both falsely indicate the target was met.
	for i := 0; i < 151; i++ {
		if i == 143 {
			turn.deleteDiag.Elapsed = 1205 * time.Millisecond
		}
		p.observeFeedback([]*obTurn{turn}, start.Add(29*time.Second))
	}
	if p.width != 4 || w.batches != 152 {
		t.Fatal("premature decision")
	}
	p.observeFeedback([]*obTurn{turn}, start.Add(36*time.Second))
	m := p.feedback.probe
	if p.width != 5 || p.feedback.window != nil || m.rate != 3800 || m.p95 != 1225*time.Millisecond || m.mean != 917*time.Millisecond {
		t.Fatal("wrong feedback", p.width, m)
	}
	p.feedback.window = &obFeedbackWindow{start: start}
	turn.sample = p.feedback.window
	for i := 0; i < 39; i++ {
		p.observeFeedback([]*obTurn{turn}, start.Add(40*time.Second))
	}
	if p.width != 5 || p.feedback.window.batches != 39 {
		t.Fatal("undersampled")
	}
	p.settlingDrain = true
	p.tuneWidth([]*obTurn{turn}, time.Time{})
	if p.feedback.window.batches != 39 {
		t.Fatal("drain counted")
	}
	p.settlingDrain = false
	turn.deleteDiag.Elapsed = 2250 * time.Millisecond
	p.tuneWidth([]*obTurn{turn}, time.Time{})
	if p.width != 2 || p.feedback != (obFeedback{}) {
		t.Fatal("slow DELETE did not reset state")
	}
}

// At saturation a seventh-to-eighth writer can add only 1/7 to latency
// while doing exactly the same work. Exercise full 1000-row receipts.
func TestOBFeedbackAtEight(t *testing.T) {
	r := adaptiveRunner(t, independentFixture(t, 8))
	if !r.SetPartitionPacingV4(4200) {
		t.Fatal("activation")
	}
	p := &obPipeline{obRun: r, width: 7}
	now := time.Now()
	for _, tc := range []struct {
		batches int
		latency time.Duration
		want    int
	}{
		{118, 1200, 8}, {118, 1372, 7}, // no gain, undo
		{118, 1200, 7}, {118, 1200, 7}, // cooldown
		{118, 1200, 8}, {132, 1372, 8}, {132, 1372, 8}, // gained speed, hold
	} {
		if p.feedback.window == nil {
			p.feedback.window = &obFeedbackWindow{start: now}
		}
		turn := &obTurn{sample: p.feedback.window, obJob: obJob{effect: Committed, n: 1000}}
		turn.deleteDiag.Elapsed = tc.latency * time.Millisecond
		for j := int(p.feedback.window.batches); j < tc.batches; j++ {
			p.observeFeedback([]*obTurn{turn}, now.Add(30*time.Second*time.Duration(j)/time.Duration(tc.batches)))
		}
		now = now.Add(30 * time.Second)
		p.observeFeedback([]*obTurn{turn}, now)
		if p.width != tc.want {
			t.Fatalf("at %d batches, DELETE %d ms: got width %d, want %d", tc.batches, tc.latency, p.width, tc.want)
		}
	}
}

func TestOBFeedbackDriftAndPressure(t *testing.T) {
	steady := obPerformance{4250, 900 * time.Millisecond, time.Second}
	mild := obPerformance{4100, time.Second, 1100 * time.Millisecond}
	slow := obPerformance{3200, 1400 * time.Millisecond, 1800 * time.Millisecond}
	for _, tc := range []struct {
		name    string
		width   int
		samples []obPerformance
		want    []int
	}{
		{"dip_then_pressure", 5, []obPerformance{steady, mild, slow, slow}, []int{5, 5, 5, 4}},
		{"four", 4, []obPerformance{steady, slow, slow}, []int{4, 4, 4}},
		{"recovery_grace", 5, []obPerformance{steady, slow, mild}, []int{5, 5, 5}},
		{"gradual_at_cap", 8, []obPerformance{{4000, time.Second, time.Second}, {3850, 1100 * time.Millisecond, 1100 * time.Millisecond}, {3710, 1200 * time.Millisecond, 1200 * time.Millisecond}, {3580, 1300 * time.Millisecond, 1300 * time.Millisecond}}, []int{8, 8, 8, 7}},
		{"near_timeout", 6, []obPerformance{slow}, []int{6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f obFeedback
			width := tc.width
			for i, m := range tc.samples {
				width = f.nextWidth(width, 8, m, 4200)
				if width != tc.want[i] {
					t.Fatalf("window %d width %d want %d", i, width, tc.want[i])
				}
			}
		})
	}
}

// A simulated load increase cancels the fifth slot's gain. A later
// recovery should let us retry and keep it, without ever needing six.
func TestOBFeedbackPipelinePlateau(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := independentFixture(t, 8)
		rows := int64(900)
		f.req.Window.End = time.Now().UTC().Add(10 * time.Minute)
		f.maxKey = rows
		f.req.Remaining.Rows = &rows
		start := time.Now()
		var active atomic.Int32
		var peaks [4]atomic.Int32
		f.deleteResult = func(int64) (driver.Result, error) {
			n := active.Add(1)
			defer active.Add(-1)
			elapsed := time.Since(start)
			latency := time.Second
			phase := 0
			switch {
			case elapsed >= 140*time.Second:
				phase = 3
			case elapsed >= 75*time.Second:
				phase = 2
			case elapsed >= 31*time.Second:
				phase = 1
				latency = 1250 * time.Millisecond
			}
			peak := &peaks[phase]
			for old := peak.Load(); old < n && !peak.CompareAndSwap(old, n); old = peak.Load() {
			}
			time.Sleep(latency)
			return driver.RowsAffected(1), nil
		}
		r := adaptiveRunner(t, f)
		if !r.SetPartitionPacingV4(5) {
			t.Fatal("registration")
		}
		out, err := r.Run(t.Context())
		got := [4]int32{peaks[0].Load(), peaks[1].Load(), peaks[2].Load(), peaks[3].Load()}
		t.Logf("peak by phase %v, confirmed %d", got, out.ConfirmedRows)
		if err != nil || out.ConfirmedRows != rows || len(f.receipts) != int(rows) || got != [4]int32{4, 5, 4, 5} {
			t.Fatal(err, got)
		}
	})
}
