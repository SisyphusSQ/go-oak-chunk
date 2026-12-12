# TiDB periodic cleanup

Use `periodic.TiDBEngine{}` with strategy `periodic.TiDBTuple` on a dedicated caller-owned connection. It shares the SDK's one-shot lifecycle and receipt protocol. All target SQL uses the TiDB dialect.

## Connection and ownership

The controller pins the cluster route, authenticated account and schema. `Target.Resource` must identify the approved cluster. Set `Target.ServerUUID` to `periodic.TiDBClusterIdentity`. This constant identifies the dialect only. The SDK checks the TiDB capability, version, physical table ID, current account digest, schema, connection ID and session settings. It cannot authenticate an external route or renew a controller lease.

Provide an idle connection with UTC (+00:00), autocommit enabled, a 100 MiB query memory quota and OOM cancellation. The account must have visibility of the required catalog and inbound relationships. The SDK rejects unknown metadata. It never sets session variables, takes an advisory lock, reconnects or closes the borrowed connection. The controller must hold a platform lease covering the target and fence the old epoch before transferring ownership.

## Example

```go
package adapter

import (
    "context"
    "database/sql"
    "time"

    "github.com/SisyphusSQ/go-oak-chunk/v3/periodic"
)

func Preview(ctx context.Context, read *sql.Conn, target periodic.Target, cutoff time.Time) (periodic.TiDBPlan, error) {
    return (periodic.TiDBEngine{}).Plan(ctx, read, periodic.Spec{
        Target: target, Strategy: periodic.TiDBTuple,
        TimeColumn: "created_at", CutoffUTC: cutoff,
        Filters: []periodic.Filter{{Field: "tenant_id", Op: "=", ValueType: "integer", Values: []string{"42"}}},
    }, periodic.CountRequest{Cap: 10000, Timeout: 3 * time.Second})
}

// Caller supplies the approved plan, binding and remaining execution budget.
// Save the writer identity durably before returning a runnable handle.
func Prepare(ctx context.Context, writer *sql.Conn, req periodic.TiDBRequest,
    hooks periodic.TiDBHooks, leaseRef string,
    save func(context.Context, periodic.Session) error) (periodic.Runner, error) {
    engine := periodic.TiDBEngine{}
    session, err := engine.Acquire(ctx, writer, req.Plan.Spec.Target, leaseRef)
    if err != nil {
        return nil, err
    }
    if err := save(ctx, session); err != nil {
        return nil, err
    }
    req.Writer = session
    return engine.NewRun(ctx, writer, req, hooks)
}
```

1. Persist the entire preview result, including `HighKey`. Bind the approved digest to the task, run, unit and lease epoch. The high key is an inclusive ceiling fixed at preview time. A nil high key represents an empty table. A bounded count reports exact, at_least or unavailable. Never approve an unavailable count.
2. Supply a non-secret lease reference for `Session.Worker`. For a new run use `NextNumber=1`, zero confirmed rows and no resume cursor. Choose an explicit unlimited window or UTC half-open interval. For a bounded budget provide remaining rows and duration. A nil row budget still enforces a cumulative one-billion-row ceiling. Apply stricter application limits before calling the SDK.
3. Implement all four hooks. `BeforeBatch` prepares each candidate page. `BeforeStatement` must atomically authorize and durably register that exact batch, returning a matching `StatementPermit` with both flags set. `BeforeCommit` rechecks the existing registration, lease and approval without issuing a second registration. `AfterCommit` must atomically persist the receipt, audit, budget and `receipt.Batch.Next`. Use separate metadata connections for hooks.
4. Call `runner.Run(ctx)` once. Inspect the result even on error. `Stop` and `Wait` control local work. After known transaction completion, `engine.Release(ctx, writer, session)` only verifies identity. Quarantine a writer with uncertain transaction or session state.
5. A lost commit or failed rollback after a write freezes the run. A known commit with an unconfirmed receipt requires metadata reconciliation. The SDK never replays a failed transaction, including a conflict. There is no automatic re-registration or resume. A successful stop observation cannot clear an unknown outcome.
6. After fencing the old epoch, use `engine.VerifyStopped(ctx, observer, prior)` on a fresh independent connection on the same cluster with PROCESS visibility. The SDK checks the observer, cluster process list, active transactions and warnings. Unavailable cluster metadata or warnings fail closed. Once stopped and reconciled, restore the same approved plan, `Resume`, `Confirmed` and `NextNumber=Resume.Number+1` with a new writer and epoch. Deduct elapsed time and prior consumption.

## Candidate semantics

Clustered handles use the full ordered primary key. Nonclustered tables use the hidden `_tidb_rowid`. User-defined columns shadowing this handle are rejected. Tuple bounds and ordering use the server's indexed collation. The cursor stores ordered key bytes, batch number and confirmed watermark. Its timestamp stays zero. Each page requires an ordered TiDB scan with a limit. The controller should still bound duration because a selective filter can scan many rows.

DATETIME and TIMESTAMP use an exclusive whole-second UTC cutoff. DATE and binary-collated CHAR or VARCHAR ISO dates use the start of the UTC cutoff day. The ISO path samples up to eight physical rows, then pages handles without a timestamp filter. It checks non-null dates under lock, accepting calendar dates and optional hour/minute, seconds and up to six fractional digits with a space or T separator. Invalid values stop execution. The preflight count is a predicate sample, not full format verification. A page with no eligible rows still receives a zero-row checkpoint. Leave `RequireFullBatch` false to allow such progress. The final DELETE rechecks cutoff, structured filters, locked keys and window.

## Offline regression

Run `go test -race -count=1 ./periodic -run '^TestTiDB'` and `go vet ./periodic`. Tests use scripted connectors. Validate catalog visibility, optimizer output and distributed stop evidence separately on supported deployment versions before enabling a route.
