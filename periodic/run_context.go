package periodic

import (
	"context"
	"errors"
	"time"
)

// Controllers can opt into canceling speculative reads without stopping an
// admitted write. Keep this capability optional on the existing interfaces.
func (*mysqlRun) SupportsReadDrain() bool          { return true }
func (*mysqlPartitionRun) SupportsReadDrain() bool { return true }
func (*obRun) SupportsReadDrain() bool             { return true }

type writeParentKey struct{}

// Stop, run duration and the window constrain reads, admission and the commit
// fence. Only the caller's hard cancellation and the statement budget should
// interrupt a DELETE or the route proof for its rollback.
func runContexts(parent context.Context, window Window, duration *time.Duration) (context.Context, context.Context, context.CancelFunc) {
	var end time.Time
	if !window.Unlimited {
		end = window.End
	}
	if duration != nil {
		if deadline := time.Now().Add(*duration); end.IsZero() || deadline.Before(end) {
			end = deadline
		}
	}
	// Runner initialization can consume part of the advertised remaining
	// duration. Preserve the controller's absolute deadline at commit.
	var signal context.Context
	if source, ok := parent.(interface{ ReadSelectContext() context.Context }); ok {
		signal = source.ReadSelectContext()
		if signal != nil {
			if deadline, ok := signal.Deadline(); ok && (end.IsZero() || deadline.Before(end)) {
				end = deadline
			}
		}
	}
	ctx := context.WithValue(parent, writeParentKey{}, parent)
	var cancel context.CancelFunc
	if end.IsZero() {
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = context.WithDeadline(ctx, end)
	}
	if signal != nil {
		read, stopReads := context.WithCancel(ctx)
		stop := context.AfterFunc(signal, stopReads)
		if signal.Err() != nil {
			stopReads()
		}
		return ctx, read, func() {
			stop()
			cancel()
		}
	}
	return ctx, ctx, cancel
}

// Start both timers together. Registration, execution and commit admission
// share the original statement budget. An opted-in OBProxy rollback proof
// may finish later under the same hard parent.
func statementContexts(ctx context.Context, budget time.Duration) (context.Context, context.Context, context.CancelFunc) {
	parent, ok := ctx.Value(writeParentKey{}).(context.Context)
	if !ok {
		parent = ctx
	}
	end := time.Now().Add(budget)
	write, stopWrite := context.WithDeadline(parent, end)
	op, stopOp := context.WithDeadline(ctx, end)
	return op, write, func() {
		stopOp()
		stopWrite()
	}
}

// database/sql owns the transaction until Commit or Rollback. Give the
// explicit rollback time to finish before awaitDone can race it. Continue
// passing the original cancellable context to all pre-write operations.
func transactionContext(op context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(op), budget+sessionTimeout)
}

// The controller's read cancellation may win the race with the run timer.
// Recheck the run fence after the read has joined. Keep any diagnostic that
// sessionError attached to cancellation, and never mask rollback failures.
func readStopError(err, fence error) error {
	if fence != ErrWindow && fence != context.DeadlineExceeded {
		return err
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		return fence
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		parts := joined.Unwrap()
		if len(parts) == 2 && (parts[1] == context.Canceled || parts[1] == context.DeadlineExceeded) {
			return errors.Join(parts[0], fence)
		}
	}
	return err
}
