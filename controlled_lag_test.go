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
