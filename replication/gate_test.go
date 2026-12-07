package replication

import (
	"context"
	"errors"
	"math/rand"
	"strings"
	"testing"
	"time"
)

func gatePolicy() Policy {
	return Policy{MaxLag: 10 * time.Second, ResumeLag: 3 * time.Second, SampleTTL: time.Second, MaxWait: time.Minute, OnUnavailable: "wait"}
}

func TestPolicyValidation(t *testing.T) {
	now := time.Now()
	for _, corrupt := range []func(*Policy){
		func(p *Policy) { p.MaxLag = 0 },
		func(p *Policy) { p.ResumeLag = -1 },
		func(p *Policy) { p.ResumeLag = p.MaxLag },
		func(p *Policy) { p.SampleTTL = 0 },
		func(p *Policy) { p.MaxWait = 0 },
		func(p *Policy) { p.OnUnavailable = "skip" },
	} {
		p := gatePolicy()
		corrupt(&p)
		if p.Validate() == nil {
			t.Fatalf("accepted invalid policy: %+v", p)
		}
		if d, _ := Decide(GateState{}, Snapshot{Healthy: true, ObservedAt: now}, p, now); d.Action != "yield" {
			t.Fatalf("invalid policy returned %+v", d)
		}
	}
}

func TestDecideHysteresisAndCumulativeBudget(t *testing.T) {
	p := gatePolicy()
	p.MaxWait = 5 * time.Second
	start := time.Unix(1700000000, 0)
	// Work between two admitted batches is excluded from the cumulative wait.
	var state GateState
	for _, step := range []struct {
		offset, lag, remaining int
		action                 string
	}{
		{0, 10, 5, "wait"}, {1, 4, 4, "wait"}, {2, 3, 0, "proceed"},
		{100, 9, 0, "proceed"}, {200, 12, 3, "wait"}, {202, 9, 1, "wait"},
		{203, 0, 0, "yield"},
	} {
		now := start.Add(time.Duration(step.offset) * time.Second)
		snap := Snapshot{Healthy: true, ObservedAt: now, Max: time.Duration(step.lag) * time.Second}
		d, next := Decide(state, snap, p, now)
		if d.Action != step.action || d.Wait != time.Duration(step.remaining)*time.Second {
			t.Fatalf("at %+v got %+v", step, d)
		}
		state = next
	}
}

func TestDecideFreshnessAndClockRollback(t *testing.T) {
	p := gatePolicy()
	now := time.Unix(1700000000, 0)
	atTTL := Snapshot{Healthy: true, ObservedAt: now.Add(-p.SampleTTL)}
	if d, _ := Decide(GateState{}, atTTL, p, now); d.Action != "proceed" {
		t.Errorf("TTL boundary: %+v", d)
	}
	for _, mode := range []string{"wait", "yield"} {
		p.OnUnavailable = mode
		for _, bad := range []Snapshot{
			{Healthy: true, ObservedAt: atTTL.ObservedAt.Add(-1)},
			{Healthy: true, ObservedAt: now.Add(1)},
			{Healthy: true},
			{Healthy: true, ObservedAt: now, Max: -1},
			{Healthy: false, ObservedAt: now},
		} {
			if d, _ := Decide(GateState{}, bad, p, now); d.Action != mode {
				t.Fatalf("bad sample returned %+v", d)
			}
		}
		_, s := Decide(GateState{}, atTTL, p, now)
		before := now.Add(-time.Second)
		if d, _ := Decide(s, Snapshot{Healthy: true, ObservedAt: before}, p, before); d.Action != mode {
			t.Fatalf("clock rollback returned %+v", d)
		}
	}
}

func TestDecideProperties(t *testing.T) {
	rng := rand.New(rand.NewSource(17))
	start := time.Unix(1700000000, 0)
	for run := 0; run < 100; run++ {
		p := gatePolicy()
		p.MaxWait = time.Duration(5+rng.Intn(20)) * time.Second
		s, now := GateState{}, start
		var waited time.Duration
		var blocked, high bool
		for observation := 0; observation < 100; observation++ {
			step := time.Duration(rng.Intn(3)) * time.Second
			now = now.Add(step)
			if blocked {
				waited += step
			}
			snap := Snapshot{Healthy: rng.Intn(3) != 0, ObservedAt: now, Max: time.Duration(rng.Intn(15)) * time.Second}
			if rng.Intn(5) == 0 {
				snap.ObservedAt = now.Add(time.Second)
			}
			available := snap.Healthy && !snap.ObservedAt.After(now)
			if available {
				if snap.Max >= p.MaxLag {
					high = true
				}
				if snap.Max <= p.ResumeLag {
					high = false
				}
			}
			d, next := Decide(s, snap, p, now)
			if waited >= p.MaxWait {
				if d.Action != "yield" {
					t.Fatalf("run %d exceeded budget: %+v", run, d)
				}
				break
			}
			blocked = high || !available
			if (blocked && d.Action != "wait") || (!blocked && d.Action != "proceed") {
				t.Fatalf("run %d sample %d: blocked=%v, %+v", run, observation, blocked, d)
			}
			s = next
		}
	}
}

type gateProbeFunc func(context.Context) (Snapshot, error)

func (f gateProbeFunc) Probe(ctx context.Context) (Snapshot, error) { return f(ctx) }
func (gateProbeFunc) Close() error                                  { return nil }

func TestWaitRecoveryAndCumulativeYield(t *testing.T) {
	p := gatePolicy()
	p.MaxWait = 3 * time.Second
	clock := time.Unix(1700000000, 0)
	probes := 0
	prober := gateProbeFunc(func(ctx context.Context) (Snapshot, error) {
		probes++
		clock = clock.Add(time.Second)
		snap := Snapshot{Healthy: true, ObservedAt: clock}
		switch probes {
		case 1, 4:
			snap.Max = p.MaxLag
		case 2:
			snap.Max = p.ResumeLag + 1
		default:
			snap.Max = p.ResumeLag
		}
		return snap, nil
	})
	var s GateState
	if err := s.Wait(context.Background(), prober, p, time.Nanosecond, func() time.Time { return clock }); err != nil || probes != 3 {
		t.Fatalf("first batch: probes=%d err=%v", probes, err)
	}
	clock = clock.Add(time.Hour)
	if err := s.Wait(context.Background(), prober, p, time.Nanosecond, func() time.Time { return clock }); !errors.Is(err, ErrLagYield) || probes != 5 {
		t.Fatalf("second batch: probes=%d err=%v", probes, err)
	}
}

func TestWaitCancellationDeadlineAndRedaction(t *testing.T) {
	p := gatePolicy()
	for _, mode := range []string{"parent_before", "parent_probe", "parent_wait", "probe_budget", "wait_budget", "error"} {
		t.Run(mode, func(t *testing.T) {
			p := p
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "parent_before" {
				cancel()
			}
			if mode == "probe_budget" || mode == "wait_budget" {
				p.MaxWait = 15 * time.Millisecond
			}
			if mode == "error" {
				p.OnUnavailable = "yield"
			}
			started := make(chan struct{})
			prober := gateProbeFunc(func(child context.Context) (Snapshot, error) {
				if mode == "parent_wait" {
					close(started)
				}
				switch mode {
				case "parent_before":
					t.Error("probe called despite cancellation")
				case "parent_probe":
					cancel()
				case "probe_budget":
					<-child.Done()
				case "error":
					return Snapshot{Healthy: true, ObservedAt: time.Now()}, errors.New("private-driver-detail")
				}
				return Snapshot{}, nil
			})
			if mode == "parent_wait" {
				go func() { <-started; cancel() }()
			}
			var s GateState
			start := time.Now()
			err := s.Wait(ctx, prober, p, time.Hour, nil)
			if err == nil || strings.Contains(err.Error(), "private-driver-detail") {
				t.Fatalf("unsafe result: %v", err)
			}
			if strings.HasPrefix(mode, "parent") {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
			} else if !errors.Is(err, ErrLagYield) {
				t.Fatalf("yield: %v", err)
			}
			if time.Since(start) > time.Second {
				t.Fatal("guard did not wake promptly")
			}
		})
	}
}

func TestWaitInvalidArguments(t *testing.T) {
	p := gatePolicy()
	prober := gateProbeFunc(func(context.Context) (Snapshot, error) {
		t.Fatal("invalid input reached prober")
		return Snapshot{}, nil
	})
	var s GateState
	ctx := context.Background()
	if (*GateState)(nil).Wait(ctx, prober, p, time.Second, nil) == nil || s.Wait(nil, prober, p, time.Second, nil) == nil || s.Wait(ctx, nil, p, time.Second, nil) == nil || s.Wait(ctx, prober, p, 0, nil) == nil {
		t.Fatal("accepted invalid guard")
	}
	p.MaxWait = 0
	if s.Wait(ctx, prober, p, time.Second, nil) == nil {
		t.Fatal("accepted invalid policy")
	}
}
