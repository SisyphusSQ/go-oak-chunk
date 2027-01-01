# MySQL integer PRIMARY scans

Use `periodic.PrimaryEngine{}` only for an explicitly approved `periodic.MySQLPrimary` strategy. The table must have an InnoDB PRIMARY consisting of one ascending, full integer column named `id`. Signed keys and the full unsigned BIGINT range are supported. No secondary index is required. The time-index engine rejects this strategy.

## Planning and execution

1. Resolve the UTC cutoff once. Call `engine.Plan(ctx, read, spec, periodic.CountRequest{Cap: 10000, Timeout: 60*time.Second})`. The planner checks the authenticated account and physical table, metadata visibility, trigger and foreign key safety, PK and filter types. Counts stop at cap+1 and run in bounded key intervals under one total deadline. Never approve an unavailable count.
2. Persist and approve the returned plan. Acquire the target lock on a dedicated writer in the [approved session time zone](README.md#执行时区) using `engine.Acquire(ctx, writer, plan.Spec.Target, lockName)`. Bind the returned session, plan digest, lease epoch, run, unit, window and remaining DELETE allowances exactly as for the time-index engine. Persist the writer identity before starting. A preflight count is an observation, not a reservation.
3. Supply the run-scoped lag guard, preparation and write fence through `MySQLHooks`. The controller owns durable storage. Both `Save` and the combined receipt operation must be synchronous and compare the previous checkpoint and active lease. The controller must never use the writer connection inside a callback.

```go
package example

import (
    "context"
    "database/sql"
    "time"

    "github.com/SisyphusSQ/go-oak-chunk/v3/periodic"
)

type Store interface {
    Save(context.Context, periodic.PrimaryEvent) error
    // Commit stores receipt, audit, quota settlement and checkpoint atomically.
    Commit(context.Context, periodic.Receipt, periodic.PrimaryEvent) error
}

func Start(ctx context.Context, writer *sql.Conn, req periodic.MySQLRequest,
    hooks periodic.MySQLHooks, saved *periodic.PrimaryCursor, store Store) (periodic.Runner, error) {
    hooks.AfterCommit = func(op context.Context, r periodic.Receipt) error {
        e, ok := periodic.PrimaryProgress(op)
        if !ok || e.Phase != periodic.PrimaryReceipt || e.Batch != r.Number {
            return periodic.ErrPrimaryCheckpoint
        }
        return store.Commit(op, r, e)
    }
    return (periodic.PrimaryEngine{}).NewRun(ctx, writer, periodic.PrimaryRequest{
        MySQLRequest: req,
        Scan: periodic.PrimaryLimits{Span: 100000, Rows: 500000, Duration: 2*time.Minute},
        Checkpoint: saved,
    }, periodic.PrimaryHooks{MySQLHooks: hooks, Save: store.Save})
}
```

Run the returned runner once with `result, err := runner.Run(ctx)`. Check both the error and the result. Stop and Wait are local. For takeover, independently inspect the previous writer with VerifyStopped and reconcile any pending intent before granting a new lease. Release the lock only on the owning, healthy connection when the transaction outcome is known.

## Read and write deadlines

The planner uses the total timeout supplied in `CountRequest.Timeout`. During execution, each segment read and the optional whole-pass allowance check get up to 60 seconds each. They share the cumulative `Scan.Duration` budget. An earlier parent deadline, run limit or window end takes precedence. Set the driver's socket read timeout above 60 seconds to let the application enforce this limit.

`Remaining.Statement` still limits session validation during setup and the write transaction, including row locks, authorization and DELETE. `Remaining.Receipt` still limits checkpoint and receipt persistence.

## Scan evidence and recovery

* The initial seek freezes an inclusive `High`. Each new seek finds the first visible key strictly beyond `After`, skipping holes. `Span` limits the inclusive numeric interval to 1–100000. The segment query returns one row per inspected id, including nonmatches. Its row limit is the smallest of the interval width, remaining scan rows and current DELETE batch allowance. A full page ends at the last observed key. Short pages cover the remainder of the interval.
* `Scan.Rows` and `Scan.Duration` are cumulative positive ceilings. The engine subtracts `Scanned` and `Elapsed` on resume. These measure visible segment rows and read time, not InnoDB physical I/O or affected rows. Planning counts are separate. Optional `EnforceTotalBudget` rechecks the remaining pass before writing, charges the time to the scan and rejects more matches than `Remaining.Rows` with `ErrPrimaryMaxRows`. The normal per-batch DELETE allowance always applies.
* `PrimaryAdvance` persists a checked interval with zero matching rows and does not consume a batch number. `PrimaryIntent` leaves the previous `After` intact and sets `Pending` before a write. It never grants permission. BeforeStatement must register and authorize that exact batch and can obtain its intent through `PrimaryProgress(ctx)`. Only a known non-write or confirmed rollback can issue `PrimaryRollback`.
* When opted into `MySQLHooks.ReleaseLockWait` / `ReleaseTerminalLockWait` (`SupportsSerialLockWaitRecoveryV1()`), a confirmed rollback on a direct transient MySQL error (`1205`/`1213`/`3024`) settles in strict fail-closed order: for `execute` (`diag.Registered==true`), `ReleaseLockWait` MUST durably close the `BeforeStatement` intent first, and only then does `PrimaryRollback` clear `Pending` without advancing `After`; if `ReleaseLockWait` fails, `Pending` remains true and the runner stops with `ErrReceipt`. For `lock` (`diag.Registered==false`), `PrimaryRollback` runs before `ReleaseLockWait` and no registered batch number is consumed. Retries re-read a fresh segment from the unchanged `After` with halved batch limit under bounded consecutive (3) and total (12) breakers.
* In AfterCommit, obtain `PrimaryReceipt` through `PrimaryProgress(ctx)` and commit its cursor in the **same** metadata transaction as the receipt. There is no second Save for receipts. The last inspected key may exceed the last matching key. Use the event cursor, never `Batch.Next`, to resume. `Result.DurableCursor` is intentionally nil for this strategy.
* `PrimaryYield` marks a soft boundary (`YieldAt`) or a consumed scan allowance. Allowances cannot be replenished without controller approval. A read timeout fails without advancing the unconfirmed interval. An empty table or no remaining keys produces `PrimaryWrap`. The last advance or receipt can also set `Complete` directly.
* Set `MySQLRequest.Resume` to nil. A fresh pass starts with no checkpoint, `NextNumber=1` and `Confirmed=0`. Resume only a trusted durable checkpoint using the same plan digest and run ID, `NextNumber=checkpoint.Number+1`, `Confirmed=checkpoint.Confirmed` and the remaining DELETE budget. An old writer's pending intent, a blocked checkpoint or a completed pass cannot resume. Do not clear those flags to retry. Unknown commit or missing receipt leaves the intent unresolved. Freeze the scope and reconcile it, even if the old writer has stopped.

## Paced scans without a planning count

For a controller that uses a scan checkpoint and does not require a planning count, use
`PlanForScan(ctx, conn, spec, timeout)` and `NewPacedRun(ctx, conn, req, hooks, rowsPerSec)` together.
The plan retains the target, shape and digest checks. Its count has state `not_requested`.
Do not interpret the missing count as zero. The original `NewRun` rejects this state.

The first page can start immediately. The next read waits outside transactions for the visible
keys on the previous page, including misses. The wait honors cancellation. `Scan.Rows` and
`Scan.Duration` include the persisted watermark. For a new tick, add only the new allowance
to the saved counters and keep the same upper key and cutoff. With `EnforceTotalBudget`,
the pre-write verification consumes up to half the remaining read allowance by integer range
width. Failure to prove the whole pass stops before the first write.

For a paced integer scan, a miss can enable a bounded aggregate on the next
interval. Only a proven zero-match interval may advance as a unit. If any key
matches, the original ordered page and per-row write checks still apply.
A mixed interval charges both the aggregate and the page to `Cursor.Scanned`
and read pacing. `VisibleRows` describes the page itself. The probe is skipped
for whole-pass admission, string keys and insufficient remaining read budget.

`IsPrimaryReadRollback(runErr)` recognizes only the direct error from an
unconfirmed rollback of the SELECT-only segment transaction. It still matches
`ErrRollback`. Discard the physical connection and independently verify stop.
Require a joined runner, select phase, NoWrite, NotDue, no open intent and
a complete committed ledger before distinguishing this from a write failure.
Never use this signal to acknowledge an earlier batch or to authorize replay.
