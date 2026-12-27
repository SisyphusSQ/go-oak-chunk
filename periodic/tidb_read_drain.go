package periodic

import (
	"context"
	"reflect"
	"time"
)

// An explicit, distinct sentinel lets a controller drain a nonlocking
// read without teaching the SDK about application shutdown errors.
type tidbDrainSource interface {
	context.Context
	ReadSelectContext() context.Context
	TiDBReadDrainCause() error
}

// Keep the driver connection usable for release checks if a cooperative
// stop arrives during an automatic read. The original signal still fences
// both sides of the call, independently of AfterFunc scheduling. A hard
// cancellation, the run window and the statement deadline always win.
func tidbReadOperation(ctx context.Context, limit time.Duration) (context.Context, context.CancelFunc, context.Context) {
	parent, ok := ctx.Value(writeParentKey{}).(tidbDrainSource)
	var signal context.Context
	var cause error
	if ok {
		signal, cause = parent.ReadSelectContext(), parent.TiDBReadDrainCause()
	}
	if signal == nil || cause == nil || !reflect.ValueOf(cause).Comparable() || cause == context.Canceled || cause == context.DeadlineExceeded {
		op, cancel := context.WithTimeout(ctx, limit)
		return op, cancel, nil
	}
	end := time.Now().Add(limit)
	if d, ok := ctx.Deadline(); ok && d.Before(end) {
		end = d
	}
	op, cancel := context.WithDeadline(parent, end)
	stop := context.AfterFunc(ctx, func() {
		if ctx.Err() == context.Canceled && context.Cause(signal) == cause && op.Err() == nil {
			timer := time.NewTimer(time.Second)
			defer timer.Stop()
			select {
			case <-op.Done():
				return
			case <-timer.C:
			}
		}
		cancel()
	})
	return op, func() { stop(); cancel() }, signal
}
