package oak

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/SisyphusSQ/go-oak-chunk/v3/replication"
)

type controlledUnavailableProber struct{}

func (controlledUnavailableProber) Probe(context.Context) (replication.Snapshot, error) {
	return replication.Snapshot{Healthy: true, ObservedAt: time.Now()}, errors.New("synthetic-private-driver-error")
}
func (controlledUnavailableProber) Close() error { return nil }

func TestControlledLagYieldBeforeStatement(t *testing.T) {
	conn, s, cfg, hooks := controlledFixture(t)
	pol := replication.Policy{MaxLag: time.Second, SampleTTL: time.Second, MaxWait: time.Minute, OnUnavailable: "yield"}
	guard := BeforeBatchGuard(controlledUnavailableProber{}, pol, time.Second, nil)
	hooks.BeforeBatch = func(ctx context.Context, batch ControlledBatch) error {
		err := guard(ctx, batch)
		if err == nil {
			return nil
		}
		// Hook wrappers may contain private application details; Run must retain only the sentinel.
		return fmt.Errorf("synthetic-private-hook-detail: %w", err)
	}
	hooks.BeforeStatement = func(context.Context, ControlledBatch) error { t.Fatal("denied batch reached write guard"); return nil }
	e, err := NewControlledExecutor(context.Background(), conn, cfg, hooks)
	if err != nil {
		t.Fatal(err)
	}
	result, err := e.Run(context.Background())
	if !errors.Is(err, replication.ErrLagYield) || strings.Contains(err.Error(), "synthetic-private") || result.Reason != ControlledGuardDenied || result.Phase != "prepare" || result.CommittedRows != 0 || len(s.statements) != 0 {
		t.Fatalf("unsafe result: %+v %v", result, err)
	}
}

type controlledProbeFunc func(context.Context) (replication.Snapshot, error)

func (probe controlledProbeFunc) Probe(ctx context.Context) (replication.Snapshot, error) {
	return probe(ctx)
}

func (controlledProbeFunc) Close() error { return nil }

func TestControlledLagYieldUsesRemainingRunBudget(t *testing.T) {
	conn, state, cfg, hooks := controlledFixture(t)
	cfg.BatchSize, cfg.MaxRows = 1, 2
	policy := replication.Policy{MaxLag: time.Second, SampleTTL: time.Second, MaxWait: 5 * time.Second, OnUnavailable: "wait"}
	now := time.Unix(1700000000, 0)
	steps := []struct{ advance, lag time.Duration }{
		{0, policy.MaxLag}, {2 * time.Second, 0}, // Batch 1 waits two seconds, then commits.
		{0, policy.MaxLag}, {2 * time.Second, policy.MaxLag}, {time.Second, 0}, // Recovery at the budget boundary is too late.
	}
	probes := 0
	probe := controlledProbeFunc(func(context.Context) (replication.Snapshot, error) {
		if probes >= len(steps) {
			t.Fatal("guard probed after exhausting the run budget")
		}
		step := steps[probes]
		probes++
		now = now.Add(step.advance)
		return replication.Snapshot{Healthy: true, ObservedAt: now, Max: step.lag}, nil
	})
	hooks.BeforeBatch = BeforeBatchGuard(probe, policy, time.Millisecond, func() time.Time { return now })
	writes := 0
	hooks.BeforeStatement = func(_ context.Context, batch ControlledBatch) error {
		if batch.Number != 1 || probes != 2 {
			t.Fatalf("unexpected write guard for batch %d after %d probes", batch.Number, probes)
		}
		writes++
		return nil
	}
	hooks.AfterCommit = func(_ context.Context, receipt ControlledReceipt) error {
		if receipt.Number != 1 || receipt.CommittedRows != 1 {
			t.Fatalf("unexpected receipt: %+v", receipt)
		}
		now = now.Add(time.Minute) // Batch work exceeds MaxWait but consumes none of it.
		return nil
	}
	executor, err := NewControlledExecutor(context.Background(), conn, cfg, hooks)
	if err != nil {
		t.Fatal(err)
	}
	result, err := executor.Run(context.Background())
	if !errors.Is(err, replication.ErrLagYield) || result.Reason != ControlledGuardDenied || result.Phase != "prepare" || result.CommittedRows != 1 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if probes != len(steps) || writes != 1 || state.commits != 1 || len(state.statements) != 1 || !strings.HasPrefix(state.statements[0], "DELETE FROM ") {
		t.Fatalf("probes=%d write guards=%d commits=%d statements=%v", probes, writes, state.commits, state.statements)
	}
}
