package replication

import (
	"context"
	"errors"
	"time"
)

// ErrLagYield tells the caller to yield this run before starting its next batch.
var ErrLagYield = errors.New("replication lag guard yielded")

// Policy defines lag hysteresis, sample freshness and the wait budget for one run.
type Policy struct {
	MaxLag, ResumeLag, SampleTTL, MaxWait time.Duration
	OnUnavailable                         string // "wait" or "yield"
}

func (p Policy) Validate() error {
	if p.MaxLag <= 0 || p.ResumeLag < 0 || p.ResumeLag >= p.MaxLag || p.SampleTTL <= 0 || p.MaxWait <= 0 || (p.OnUnavailable != "wait" && p.OnUnavailable != "yield") {
		return errors.New("invalid replication lag policy")
	}
	return nil
}

// GateState belongs to a single run. Its zero value is ready for use.
type GateState struct {
	lagPaused bool
	waiting   bool
	waited    time.Duration
	last      time.Time
}

// Decision.Wait is the remaining cumulative wait budget when Action is "wait".
// The caller may resample earlier.
type Decision struct {
	Action string // "proceed", "wait", or "yield"
	Wait   time.Duration
	Reason string
}

// Decide consumes one sample without performing I/O or reading the clock.
// Keep the returned state across batches to preserve hysteresis and the wait budget.
func Decide(prev GateState, snap Snapshot, p Policy, now time.Time) (Decision, GateState) {
	if p.Validate() != nil {
		return Decision{Action: "yield", Reason: "invalid_policy"}, prev
	}

	rolledBack := now.Before(prev.last)
	if !rolledBack {
		if prev.waiting {
			prev.waited += min(now.Sub(prev.last), p.MaxWait-prev.waited)
		}
		prev.last = now
	}
	if prev.waited >= p.MaxWait {
		return Decision{Action: "yield", Reason: "max_wait"}, prev
	}

	reason := ""
	switch {
	case rolledBack || now.IsZero() || snap.ObservedAt.After(now):
		reason = "clock_skew"
	case snap.ObservedAt.IsZero() || now.Sub(snap.ObservedAt) > p.SampleTTL:
		reason = "stale_sample"
	case !snap.Healthy || snap.Max < 0:
		reason = "unavailable"
	}
	if reason != "" && p.OnUnavailable == "yield" {
		return Decision{Action: "yield", Reason: reason}, prev
	}
	if reason == "" {
		switch {
		case snap.Max >= p.MaxLag:
			prev.lagPaused = true
			reason = "high_lag"
		case prev.lagPaused && snap.Max > p.ResumeLag:
			reason = "recovering"
		default:
			prev.lagPaused = false
			prev.waiting = false
			return Decision{Action: "proceed", Reason: "healthy"}, prev
		}
	}
	prev.waiting = true
	return Decision{Action: "wait", Wait: p.MaxWait - prev.waited, Reason: reason}, prev
}

// Wait probes synchronously until the batch may proceed, the run must yield,
// or ctx is canceled. A nil clock uses time.Now. Use the same state serially
// for the batches of one run; the caller owns the prober's lifetime.
func (s *GateState) Wait(ctx context.Context, p Prober, pol Policy, sampleInterval time.Duration, clock func() time.Time) error {
	if s == nil || ctx == nil || p == nil || sampleInterval <= 0 {
		return errors.New("invalid replication lag guard")
	}
	if err := pol.Validate(); err != nil {
		return err
	}
	if clock == nil {
		clock = time.Now
	}

	// Bound even an in-flight probe and use a real deadline if the sample clock stalls.
	deadline := time.Now().Add(pol.MaxWait - s.waited)
	bounded, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	stopReason := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The deadline timer and a sample timer can become ready together.
		if bounded.Err() != nil || !time.Now().Before(deadline) {
			s.waited = pol.MaxWait
			return ErrLagYield
		}
		return nil
	}
	for {
		if err := stopReason(); err != nil {
			return err
		}
		snap, err := p.Probe(bounded)
		if err != nil {
			// A custom prober may return both a snapshot and a private error.
			snap.Healthy = false
		}
		if err := stopReason(); err != nil {
			return err
		}

		d, next := Decide(*s, snap, pol, clock())
		*s = next
		switch d.Action {
		case "proceed":
			return nil
		case "yield":
			return ErrLagYield
		}
		timer := time.NewTimer(min(sampleInterval, d.Wait))
		select {
		case <-bounded.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}
