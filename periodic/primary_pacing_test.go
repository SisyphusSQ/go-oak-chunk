package periodic

import (
	"context"
	"errors"
	"testing"
	"time"

	oak "github.com/SisyphusSQ/go-oak-chunk/v3"
)

func TestPacedPrimaryPlanAndResume(t *testing.T) {
	f := newPrimaryFixture(t)
	engine := PrimaryEngine{}
	ctx := context.Background()
	p, err := engine.PlanForScan(ctx, f.conn, f.request.Plan.Spec, time.Second)
	if err != nil || p.Digest != f.request.Plan.Digest || p.Count.State != "not_requested" || f.highReads != 0 {
		t.Fatalf("candidate access during plan: %+v %v reads=%d", p.Count, err, f.highReads)
	}
	f.request.Plan = p
	if _, err := engine.NewRun(ctx, f.conn, f.request, f.callbacks); !errors.Is(err, ErrPlan) {
		t.Fatal("legacy runner accepted a count-free plan")
	}
	f.request.Scan.Rows = 2
	first, err := engine.NewPacedRun(ctx, f.conn, f.request, f.callbacks, 100)
	if err != nil {
		t.Fatal(err)
	}
	result, err := first.Run(ctx)
	if err != nil || result.Phase != PrimaryYield || f.saved.After != "2" || f.saved.Scanned != 2 || f.deletes != 0 {
		t.Fatalf("empty page %v %v", result, err)
	}
	f.request.Scan.Rows = 4
	f.request.Checkpoint = &f.saved
	next, err := engine.NewPacedRun(ctx, f.conn, f.request, f.callbacks, 100)
	if err != nil {
		t.Fatal(err)
	}
	result, err = next.Run(ctx)
	if err != nil || result.Reason != oak.ControlledExhausted || result.CommittedRows != 2 || f.saved.Scanned != 4 || !f.saved.Complete || f.highReads != 1 {
		t.Fatalf("resume %v %v", result, err)
	}
}

func TestPacedPrimaryChargesMissesAndCancels(t *testing.T) {
	f := newPrimaryFixture(t)
	ctx := context.Background()
	runner, err := (PrimaryEngine{}).NewPacedRun(ctx, f.conn, f.request, f.callbacks, 20)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	result, err := runner.Run(ctx)
	if err != nil || result.CommittedRows != 2 || time.Since(started) < 100*time.Millisecond {
		t.Fatalf("empty page unpaced: %+v %v", result, err)
	}
	p := primaryReadPacer{rate: 1}
	p.charge(time.Now(), 1)
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if !errors.Is(p.wait(stopped), context.Canceled) {
		t.Fatal("pacing ignored cancellation")
	}
}

func TestPacedPrimaryBreakerCannotOverrunReadAllowance(t *testing.T) {
	f := newPrimaryFixture(t)
	ctx := context.Background()
	f.request.EnforceTotalBudget = true
	n := int64(10)
	f.request.Remaining.Rows = &n
	runner, err := (PrimaryEngine{}).NewPacedRun(ctx, f.conn, f.request, f.callbacks, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = runner.Run(ctx); !errors.Is(err, ErrBudget) || f.deletes != 0 {
		t.Fatalf("unproved pass: %v writes=%d", err, f.deletes)
	}
}
