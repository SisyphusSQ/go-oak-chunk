package oak

import (
	"context"
	"time"

	"github.com/SisyphusSQ/go-oak-chunk/v3/replication"
)

// BeforeBatchGuard constructs a replication gate for the batches of a single
// controlled run. Install it in ControlledHooks.BeforeBatch. The caller owns
// the prober. A nil clock uses time.Now.
func BeforeBatchGuard(p replication.Prober, pol replication.Policy, sampleInterval time.Duration, clock func() time.Time) func(context.Context, ControlledBatch) error {
	var state replication.GateState
	return func(ctx context.Context, _ ControlledBatch) error {
		return state.Wait(ctx, p, pol, sampleInterval, clock)
	}
}
