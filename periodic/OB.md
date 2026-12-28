# OceanBase periodic cleanup

`periodic.OBEngine{}` implements `OBAPI` for OceanBase MySQL-mode user tenants. It has three explicit strategies.

| Strategy | Ordering | Sessions |
|---|---|---|
| `OBPrimary` | Single integer primary key, strict fixed UTC cutoff in the predicate | One |
| `OBTime` | Non-partitioned table time and remaining primary-key columns (1–8 non-null PK cols), backed by a visible ascending BTREE secondary time index | One |
| `OBPartition` | Per-partition (or per-subpartition for two-level tables) time and all remaining primary-key columns, backed by a visible local index | One to eight, up to the number of partitions/subpartitions |

The SDK validates 4.2/4.3 OceanBase version strings and rejects unsupported shapes. Deployment compatibility still requires testing the actual server's catalog and EXPLAIN format. The local tests use scripted drivers only.

## OBProxy writer transactions

On OceanBase 4.x, `oceanbase.GV$OB_PROCESSLIST.PROXY_SESSID` is `bigint(20) unsigned NULL`: direct OBServer sessions return SQL `NULL` (treated as `Proxy: 0` only when the single matching row is present with `COUNT(*) = 1` / `self = 1` and zero warnings), while OBProxy sessions return nonzero unsigned 64-bit values that can exceed `math.MaxInt64`. Negative, non-numeric or missing values are rejected. JSON deserialization of `OBRoute` still requires an explicit `"proxy"` field.

For a writer with a nonzero verified proxy ID the driver must support isolation-aware BeginTx. Before each batch the engine reads the session isolation and requires an idle server session and a clear `ob_proxy_set_trx_executed` marker. It requests the same isolation (READ COMMITTED, REPEATABLE READ or SERIALIZABLE) with a one-transaction `SET TRANSACTION ISOLATION LEVEL` before `START TRANSACTION`. This asks ODP to use the coordinator for the transaction. It changes neither the session default nor proxy configuration. Direct writers retain their original transaction options.

On OB 4.3.5.5 a direct SELECT of the hidden marker can fail with error 4016 after SET TRANSACTION, even after rollback. On the same exclusive connection, use `SHOW PROXYSESSION VARIABLES ALL LIKE 'ob_proxy_set_trx_executed'` to read the current ODP session's system value. Require one exact system variable with session, invisible and read-only flags. Missing support, insufficient access, a user variable, duplicate results or a malformed response fail closed. Do not retry a failed probe with weaker checks.

If a driver panics while the SDK is querying an open transaction, synchronous rollback may wait forever on an internal database/sql lock. The SDK cancels the transaction context on this path. Initialization cannot certify closure, and a dispatched wave freezes even if DELETE was never entered. Quarantine the connection and retain outstanding reservations. Cancellation alone does not prove physical disposal. A connector should contain driver panics before they cross the database/sql boundary and invalidate the affected session.

Callers can check the optional `OBEngine.VerifiesProxyDeleteRoute() bool` method without changing OBAPI. A true result guarantees the post-attempt proxy checks below. Without this capability a failed proxy DELETE and a successful rollback do not establish the original transaction's outcome. Never apply the capability retroactively to older runs.

Both initialization and batch execution check the OBServer process list for the current connection. Require a unique row, no warnings and an idle state before beginning. Require ACTIVE with a nonzero, stable transaction ID inside the transaction. After locking the page, before DELETE and before COMMIT the engine requires the transaction marker, unchanged isolation and a consistent backend. The proxy ID alone cannot authorize a batch. All existing session, catalog, warning, uniqueness and durable registration checks still apply. An unsupported marker or ambiguous binding rejects the batch (`ob_tx_binding`). Every proxy DELETE attempt is followed by route and transaction verification, including statement errors, invalid affected counts and partial batches. The original deadline applies by default. See the bounded rollback proof option below. A failed check (`ob_tx_commit_route`) requires a rollback attempt and freezes the run with an unknown batch outcome, even when rollback returns success. The SDK retains the write and identity error categories. Keep the reservation and reconcile manually. No receipt or cursor is issued for that batch. A failed DELETE can be classified as rolled back only after successful verification and rollback. Discard a connection after ambiguous transaction setup or teardown.

Validate the actual ODP and OB versions with a disposable target before rollout. Check that the marker transitions from 0 to 1 and back to 0 after rollback or commit, with unchanged session isolation. Check the backend through a metadata read on the same transaction. Do not substitute the proxy ID for any of these checks.

## Initializing registered OBProxy writers

Controllers that already hold the exclusive ordered connections and have registered their routes can call `engine.NewBoundRun(ctx, conns, req, hooks)` in place of the separate `Acquire` and `NewRun` calls. Use the exact registered worker, target, backend and nonzero proxy ID for each input. Keep direct connections on the original API.

The initializer checks up to two writers concurrently. Each verifies an idle session first, runs the full live identity and single-view catalog recheck outside the probe transaction, then uses its original isolation level for a short read-only transaction that always requests rollback and independently verifies the transaction marker, session limits, backend and proxy route. A metadata error 4012 permits one retry after confirmed rollback within the original statement deadline. All started probes join before return. On success keep the returned sessions with their live connections. Per-batch checks still run.

On failure pass the original error to `engine.InitializationRejection` before wrapping it. A positive result covers this initialization only. The controller must also prove a fresh live lease, no previous attempt or checkpoint, zero registered batches and physical discard of every borrowed connection. Unknown rollback, cancellation or lost connection cannot authorize the shortcut. Never use this evidence to close a historical run.

## Integration

The controller owns endpoint selection, credentials, lease fencing, approvals, metadata transactions, deadlines across attempts and the connection pool. Use a trusted cluster pin as `Target.Resource`. A tenant number alone cannot identify a cluster. Use `ob-tenant:bound-target:<tenant-id>` for `Target.ServerUUID`. All sessions must use the same authorized account, database and target. A new plan can discover the physical table ID and account digest if omitted. Persist both in the approved plan.

1. On a dedicated preconfigured connection call `engine.Plan(ctx, read, spec, periodic.CountRequest{Cap: 10000, Timeout: 5*time.Second})`. The count is bounded across partitions and distinguishes exact, at_least and unavailable. Never approve a missing digest or an error.
2. After approval obtain the platform lease. On each pinned writer call `engine.Acquire(ctx, conn, plan.Spec.Target, workerID)`. Provide a distinct worker ID for each writer. Persist the ordered session list, plan, binding and initial budgets before starting. No MySQL advisory lock is taken.
3. Invoke the runner with the approved digest and the same ordered connections. A fresh run starts at NextNumber 1 and Confirmed 0. This example assumes the controller already checked the persisted ledger for any outstanding issues.

```go
package adapter

import (
    "context"
    "database/sql"
    "github.com/SisyphusSQ/go-oak-chunk/v3/periodic"
)

type Ledger interface {
    Prepare(context.Context, periodic.Batch) error
    FenceAndRegister(context.Context, periodic.Batch) (periodic.StatementPermit, error)
    CommitAndCheckpoint(context.Context, periodic.Receipt) error
    AuditDeferred(context.Context, periodic.Receipt) error
}

func Execute(ctx context.Context, writers []*sql.Conn, req periodic.OBRequest, ledger Ledger) (periodic.OBResult, error) {
    hooks := periodic.OBHooks{
        BeforeBatch: ledger.Prepare,
        BeforeStatement: ledger.FenceAndRegister,
        AfterCommit: func(op context.Context, r periodic.Receipt) error {
            if periodic.OBReceiptDeferred(op) {
                return ledger.AuditDeferred(op, r)
            }
            return ledger.CommitAndCheckpoint(op, r)
        },
    }
    runner, err := (periodic.OBEngine{}).NewRun(ctx, writers, req, hooks)
    if err != nil {
        return periodic.OBResult{}, err
    }
    return runner.Run(ctx)
}
```

The caller preconfigures the [approved session time zone](README.md#执行时区) (`+00:00` for legacy UTC plans or `+08:00` for Beijing and BIGINT Unix plans), autocommit and foreign keys enabled, query timeout between 1 and 3,000,000 microseconds, transaction and idle timeouts between 1 and 8,000,000 microseconds, and lock timeout between 1 and 1,000,000 microseconds. The SDK never changes these settings. Driver transport deadlines must also bound transaction completion. A failed identity, timeout or rollback check requires isolating the connection before pool reuse.

Supported retention time columns on OceanBase are `DATETIME(0..6)`, `TIMESTAMP(0..6)`, `DATE` (with `""` UTC or `BeijingCalendar` and day-boundary comparison), and `BIGINT` Unix timestamps (`UnixSeconds` or `UnixMilliseconds`, requiring a `+08:00` session and using the positive-only predicate `col > 0 AND col < ?`). `OBPrimary` requires a single integer primary key distinct from the time column. Local tests for all clock modes use scripted drivers only; live OceanBase 4.2/4.3 validation remains required before production rollout.

Catalog checks require visibility of the user tenant, physical table locations, indexed columns, global SELECT and trigger privileges, inbound references and delete triggers. The partition path also needs local index metadata and unique tablet identities via single-view lookups. Two-level subpartitioned tables are supported on `OBPartition` with `OBPlan.Subpartitioned=true`: `Partitions` and `Tablets` are keyed by unique leaf subpartition names, SQL targets each leaf with `PARTITION (\`sp\`)` (OceanBase MySQL mode rejects `SUBPARTITION (\`sp\`)` with error 1064 on CE 4.3.5.2), `EXPLAIN` requires a single `partitions(p<i>sp<j>)` local-index range scan, and `Subpartitioned` is bound into `Shape` and `Digest` only when true so one-level plans remain byte-identical. Unavailable evidence, mixed partitioned/subpartitioned rows, duplicate or colliding subpartition names, nonlocal indexes (unless explicitly selected as an unpartitioned global index via `Spec.ForceIndex`) or an unproven ordered candidate plan stop execution.

## Explicit `Spec.ForceIndex` and unpartitioned global indexes

Callers may set optional `Spec.ForceIndex` (case-sensitive secondary index name) on `MySQLTime`, `MySQLPartition`, `OBTime` and `OBPartition`; `MySQLPrimary`, `OBPrimary`, `TiDBTuple` and `"PRIMARY"` reject it with `ErrPlan`. When empty, index selection, `Plan.Shape`, `Plan.Digest`, SQL shape and checkpoints are unchanged. When set, `Plan()` never trusts the caller: the named index must exist, be visible (`IS_VISIBLE='YES'`), ascending `BTREE`, non-prefix, valid (`COMMENT='VALID'` on OB), satisfy the strategy's column-order rules, pass `EXPLAIN` (no full scan, `filesort`, temp table, `PX` or `EXCHANGE`), and is bound into `Plan.Shape` and `Digest`.

On OceanBase 4.3.5.2, unpartitioned `GLOBAL` indexes are absent from `oceanbase.DBA_PART_INDEXES` and appear in `oceanbase.DBA_OB_TABLE_LOCATIONS` with `TABLE_TYPE='INDEX'`, `DATA_TABLE_ID=<base_id>`, `PARTITION_NAME` and `SUBPARTITION_NAME` as SQL `NULL` or literal `"NULL"`, and a single `TABLET_ID`, while partitioned `GLOBAL` indexes appear in `DBA_PART_INDEXES` with `LOCALITY='GLOBAL'` and multiple index partition rows in `DBA_OB_TABLE_LOCATIONS`. Because OB silently ignores `FORCE INDEX` on a global index when `PARTITION (...)` is present, an explicitly requested unpartitioned `GLOBAL` index on `OBPartition` sets `OBPlan.GlobalIndex = true`, scans the whole table without `PARTITION (...)` using a single writer and single cursor key `""`, binds the global index's `IndexID`, its `TABLET_ID` and the base table's partition/tablet digest into `Plan.Shape`, and requires `is_global_index=true` `TABLE RANGE SCAN` with no `is_global_index=false`, `PX`, `EXCHANGE`, `SORT` or full scan. Partitioned `GLOBAL` indexes are rejected (`ErrStructure`). All OBProxy route binding and unknown-commit freeze guarantees remain in force.

A bounded precheck still consumes the cost of inspecting every partition or subpartition. Full identity and catalog recheck run on the exclusive writer connection immediately before opening each short write transaction (with its own statement budget), while the write transaction still verifies page pinning, lightweight session parameters, physical table ID, safety constraints (privileges, delete triggers and inbound foreign-key references, pre-warmed by the pre-transaction check), transaction binding and route consistency before DELETE and before COMMIT.

## Batches and recovery

By default each wave reserves a shared row budget before parallel reads. Each writer holds at most one partition batch. The global rate applies to affected rows across the wave, with an initial burst of at most one wave. The engine does not read the next wave until all in-flight transactions and callbacks finish. Use a non-nil remaining row or duration pointer for a hard limit. Zero exhausts that budget, nil means explicitly unlimited. The statement batch ceiling is 1,000 rows (100 on the ordinary unlimited-window path). The optional candidate timeout defaults to one minute for partition reads and the statement timeout for ordinary reads.

### Independent partition progress

For `OBPartition` with both atomic wave hooks, opt in before calling either `NewRun` or `NewBoundRun`. Keep the individual receipt callback for failure settlement. Existing callers continue to use waves.

```go
req = engine.WithIndependentPartitions(req, func(phase string, elapsed time.Duration) {
    // Update bounded in-memory statistics. The callback runs synchronously.
})
```

One coordinator reserves the remaining row budget before starting each read. Each writer has at most one page in flight, and a partition cannot occupy more than one writer. Readers and transaction preparation proceed independently. A writer that has a pinned and verified transaction can receive a batch number and a permit while another partition is still reading. The coordinator rejects duplicate backends across outstanding and new transactions. The original time, session, identity, transaction route and pre-commit checks still apply.

Callbacks remain serialized. The registration hook receives the currently ready subset in issue order. The receipt hook receives a contiguous committed prefix, which may span several registrations or cover only part of one. Its partition order can differ from the plan order. A durable prefix frees the associated slots immediately. A later commit waiting for an earlier receipt cannot advance its checkpoint. On failure, admission stops and local operations join. Known commits after a gap produce only deferred evidence. A confirmed lock-wait retry still requires a durable release, a fresh page and a new authorization.

When enabled, the transaction age guard applies to each newly registered subset before dispatch. An expired subset stops admission and rolls back without issuing DELETE. The coordinator joins earlier writes and settles their receipts first. An unresolved earlier receipt also freezes the expired reservations. When earlier writers also exhaust their pre-commit budget, both sets of receipts consume one shared refresh. On a second exhaustion the settled pre-commit failure remains primary after the no-write receipts. A later stop still permits verified prefix rollbacks and committed siblings to settle in issue order. A successful refresh always rereads the candidates under a new permit.

One rate bucket covers all writers. It holds at most one batch per writer and refills at the configured aggregate row rate. Reserve capacity for the actual candidate count before opening a transaction. Dispatched attempts spend that capacity even for short deletes or rollbacks. Hard row budgets account for acknowledged rows and all outstanding reservations. Only durable settlement frees an issued reservation.

The observer receives no SQL, bindings, keys or partition identifiers. Timing spans can overlap. The names and observation units are fixed.

| Phase | Observation |
| --- | --- |
| `candidate` | One candidate read, including any required EXPLAIN, empty page or failure |
| `throttle` | Time actually spent waiting for aggregate capacity before preparation |
| `prepare` | One transaction setup, including due catalog checks and route pinning |
| `permit` | One atomic approval and registration callback for a ready subset |
| `delete` | One DELETE execution attempt |
| `commit` | One transaction COMMIT attempt |
| `catalog_wait` | Follower time waiting for the run-wide catalog refresh, included in `begin_wait` |
| `receipt_wait` | Writer completion until collection in issue order, before the receipt callback |
| `receipt_order` | Writer completion until all earlier writers have also finished |
| `receipt_coordinator` | Complete prefix until collection, including any grouping wait in that interval |
| `receipt_permit_overlap`, `receipt_previous_overlap` | Overlap of coordinator wait with the last registration and the last two receipt groups respectively |
| `receipt` | One commit receipt or deferred evidence callback |

### Optional independent partition capabilities (V1)

Existing callers retain the shared one-refresh policy. A fresh or validly
resumed executor can opt in once before Run, after installing both atomic wave
hooks, ReleaseAgedBatch and SetCommitBudgetRelease. Use 2–8 writers with a
validated cursor state (NextNumber 1 with zero Confirmed and empty Resume, or a
reconciled resumed checkpoint). Consumers can probe
`OBEngine.SupportsResumedPartitionRecoveryV1() bool` before enabling resumed
recovery or unbounded-total recovery. Treat refusal of any required capability
as a configuration error and discard the runner.

```go
type recoveryV1 interface {
    SetPartitionRecoveryV1(periodic.OBConfirmRecovery, func(context.Context, []periodic.Batch) error) bool
}
v1, ok := runner.(recoveryV1)
if !ok || !v1.SetPartitionRecoveryV1(confirmDurableDrain, undoLocalHolds) {
    return errors.New("partition recovery V1 unavailable")
}
```

With recovery V1, a reader that has reserved rate capacity returns to the
coordinator before transaction preparation. The coordinator completes its
current receipt and permit callbacks, then checks for queued events and
a contiguous set of completed writes awaiting receipts before granting preparation.
This keeps the wait outside BEGIN and the statement deadline. Earlier writes can
continue in parallel. The original run deadline,
row reservation and rate hold still apply. No batch number or provisional
hold exists at this point. A verified restart discards these pages and
rereads them from durable cursors.
An already prepared transaction can still wait for later callbacks.

BeforeBatch can acquire a provisional local hold. Until BeforeStatementWave
starts, undoLocalHolds must balance exactly the ordered holds presented after
verified rollback. A registration attempt permanently spends its numbers.
A failed undo or confirm (including panic or expired context) returns
ErrOBRecoveryUnconfirmed, Frozen and Unconfirmed. Do not replay or manufacture
a pending reservation. Wait for all writers and reconcile the original ledger.

confirmDurableDrain receives the one-based per-runner event (unbounded), stop
reason, ordered batches, aligned effects, confirmed rows and next batch number.
Verify each against the actual permits and successful receipts, including
committed siblings. NoWrite and RolledBack release reservations without
advancing cursors. Empty reason proposes a restart. A nonempty reason
(`"consecutive"`) stops after settlement once 3 consecutive recovery cycles
occur without committing a new batch; any committed batch (in a flush or
settled drain) resets the consecutive streak to 0. Fixed total and rolling-rate
caps are removed. A drain spans at most one batch per slot, including the final
event. Backoff takes 250, 500 or 1000 ms after closing all transactions.
Cancellation can still prevent a proposed restart. Never retry ambiguous
transactions, joined errors or receipt gaps.

SetPartitionCoalescingV1 independently polls a bounded snapshot of ready events
after a receipt flush. SetPartitionDiagnosticV1 observes redacted categories
and optional durations. The oldest transaction and earliest deadline can refer
to different slots. A diagnostic number with registered=false is not a permit.
InitializationBindingReason gives a redacted reason on the original init error.
These observers do not authorize execution or affect recovery.

### Bounded grouping and preparation observations

After installing both recovery and coalescing, a fresh run may opt into
`SetPartitionGroupingV1() bool` before Run. Hooks still execute serially.
With a positive catalog interval, a due catalog check returns to the
coordinator for another grant before opening a transaction. The original
rate and row reservations remain held. If the check has expired at the
second grant, repeat the original inline check once on the same writer.
A zero interval retains the original per-turn check.

After grouping, `SetPartitionCatalogSharingV1() bool` optionally coalesces
simultaneous initial checks on the same run with a positive interval. The
coordinator publishes a successful check's start time. Followers wait
without opening a transaction or starting a statement timer. Every turn
returns for admission and checks expiry independently. A stale result
requires the same one-time inline fallback as above. Failure closes
admission and releases waiters without publishing freshness. No backend
proof, route check or transaction is transferred. On a safety cache miss
the pinned transaction still verifies the table. Bare name predicates
allow filtering, binary predicates enforce exact names and all locations
must agree on one non-null ID. Sampling remains disabled for this lookup.

For each issued turn, `receipt_order` plus `receipt_coordinator` equals
`receipt_wait` before rounding. Use the maximum writer finish time up
through this batch, including prior groups. Timing does not imply a
successful commit or durable receipt. The overlap observations are lower
bounds from recent intervals. Do not add overlaps or phase percentiles.

A fresh runner with catalog sharing and burst grouping may opt into
`SetPartitionEventReceptionV1() bool` before Run. While a registration
or receipt hook blocks, one receiver can accept already launched turns,
park readers and publish catalog results. It cannot issue numbers, grant
BEGIN, call observers or hooks, advance a cursor or authorize SQL. The
coordinator joins the receiver even on failure, before acting on the
result. Only the original registration prefix gets permits. After a
durable receipt the coordinator may refill free slots before registration
of a different prepared group. Those reads still obey row and rate
reservations, and park before BEGIN. A waiting prepared peer has priority
over opening another transaction. Transaction deadlines are unchanged.

With this option, the original receipt timings are retained. The suffixes
`_normal` and `_drain` on `receipt_wait`, `receipt_order` and
`receipt_coordinator` split samples at collection, not at commit. Drain
includes a prefix collected after an observed stop, deadline, failure
or while joining for recovery. It does not prove an operator pause.
`receipt_receive_normal` and `receipt_receive_drain` measure writer
completion to event reception within the wait. `receipt_drain_join`
measures the overlap of coordinator wait with joining in-flight work
including speculative rollback. A prefix settled before the join has
zero overlap. `receipt_normal` and `receipt_drain` measure the receipt
callbacks per call, including failures and deferred evidence. These
are not extra costs. An event accepted earlier can still wait for a
serial hook. Compare total queue and total receipt wait as well.

After event reception, `SetPartitionPacingV1() bool` schedules at most two
predicted cold preparations at once. Parked readers retain row and rate
reservations before BEGIN. The last backend is a scheduling hint only.
A proxy change can still make a warm prediction cold. The transaction
checks its actual backend with unchanged cache lifetime and timeouts.
The first callback of each type uses a 96 ms cost estimate for grouping.
After that the observed cost must reach 64 ms. The grace period is 1/8
of the estimate, capped at 20 ms from the oldest completion (see the
V4 sparse-wave exception below). The same
headroom, receipt prefix, stop and deadline rules apply.

`SetPartitionPacingV2() bool` is optional after V1 and before Run. It
limits outstanding partitions to four before candidate reads, including
cold checks. It stops refilling behind a completed follower while the
first writer is outstanding. On a settled prefix with DELETE time at
least 2250 ms or a completion gap of at least 750 ms it halves admission
width down to two. A recoverable 4012 also reduces width. After eight
times the current width in clean receipts, width grows by one up to
the smaller of four and the configured writer count. This leaves
in-flight transactions and all existing deadlines unchanged.

After V2 and before Run, `SetPartitionPacingV3() bool` opts into adaptive
partition admission. Each independent run starts at the smaller of four
and the bound writer count. Each group of eight times the current width
in consecutive clean, acknowledged batches increases admission by one,
up to the bound writer count (at most eight). For eight writers the steps
require 32, 40, 48 and 56 clean receipts respectively. Drain receipts do
not raise concurrency. No warm-up credit carries over to a new runner.

At most four preparations run concurrently even after warm-up. This cap
applies before BEGIN, including predicted cache hits, since a proxy may
rotate to a cold backend. Completed preparations release this capacity
without waiting for DELETE. A single blocking head reduces admission
only once even when delayed followers are collected in later groups.
Those late groups do not earn clean credit.

The V2 slow DELETE and ordering thresholds still apply. V3 includes
time spent waiting for earlier writers across receipt groups. A verified
retry after a 1205 lock wait also halves admission, as for a recovered
4012 or transaction budget restart. Halving rounds down, with a floor of
two, and clears the progress counter. Outstanding work keeps its slots.
All partitions still share the original row and rate budgets. Retry
eligibility, rollback evidence, ordered receipts and stop rules are unchanged.
Callers without V3 keep the V2 ceiling.

After V3 and before Run, optionally call
`SetPartitionPacingV4(targetRowsPerSec int64) bool` once. It requires a
positive target, e.g. 4200. The lesser of that goal and the approved rate
guides admission. The original shared limiter still enforces the rate.
The target is neither a throughput guarantee nor a new rate limit.
Without V4, V3 keeps its clean-count policy.

V4 starts at up to four and retains the V3 writer ceiling of eight.
When a follower completes before the head, V4 may use a free slot for
one speculative page per blocking head. This requires a gap shorter
than 750 ms, no observed slow follower and no hard recovery in progress.
The page consumes the normal row and rate reservations. It parks before
BEGIN until the gap closes and the prefix settles. No batch number or
permit is issued for a parked page. A drain still discards these reads.

A fresh V4 run with no prior number, rows or cursor can report
`probe_candidate` on its first four-slot window, then once more at
five only after that step. Check once per eligible width after 10 s
and at least three acknowledged batches per slot. At least 75% must
be full first pages at the standard batch size taking at least 1 s
to read. The next wave must
still have a full width of partitions without cursors. Require mean
candidate time at least 1.5 s and twice mean DELETE, positive throughput
below 60% of goal, no rate wait, mean active calls at most 60% of width,
mean DELETE below 1125 ms and p95 below 1650 ms. At five also require
a 10% gain without a relative latency rise. Growth is one slot per
step. Recovery, pressure, cooldown and rechecks are ineligible. No
extra connection, query or reservation is made outside the new width.

Otherwise each window needs eight times the current width in acknowledged
batches and normally at least 30 seconds. An upward probe below seven slots
and below the writer ceiling has one early check after 15 seconds.
The check requires at least 10% gain, throughput below 90% of the
configured target, mean DELETE below 1125 ms and p95 below 1650 ms.
Neither latency metric may show the relative cost rise defined below.
It applies only when average active calls at DELETE start are at most
75% of width with no throttle wait. A regular climb from four to five
can use this same early check at 90% to below 100% of target if the
target is below the approved rate, mean is below 562.5 ms and p95
below 1125 ms. Always measure a retry to five or six, including
a recovery from four, for the full 30 seconds before probing higher.
A below-target 5 to 6 probe can also pass
the early check from 90% up to (but excluding) 110% of target if
p95 is below 1125 ms and both the measured rate and target are
below the approved rate. All other gain, latency and utilization
checks still apply. Never shorten a baseline, recovery, confirmation,
pressure or cooldown window. A failed early check keeps
the original 30-second measurement. Divide actual affected rows by elapsed time
including scheduling and receipts. Track mean DELETE duration and
nearest-rank p95 rounded up to 25 ms. Each width starts measuring at
its first clean receipt. Windows include the opening receipt group and
exclude the closing group. At the same width that group opens the next
window. A late group from a prior width restarts sampling. Slow writes
and ordering gaps still apply across windows.

- At four and five, the following exceptions require measured mean
  DELETE below 562.5 ms, p95 below 1125 ms, average active calls at
  most 75% of width and no throttle wait in each qualifying window.
  For `retry_probe` these limits apply to the window authorizing
  the retry. The failed probe and any preceding cooldown sample
  use the separate spare capacity limits below.
  - After meeting the goal at five, allow one `hold_latency` on two
    consecutive degradations if the first reaches 85% of goal and the
    second rebounds by at least 3% to at least 90% of goal without
    a relative cost rise. A third degradation drops to four.
  - Only after sustained pressure at a proven five, retry five with
    `recover_probe` if the first four-slot cooldown window misses
    the goal but reaches 90%. Also allow 85% to below 90% in that
    first window when active calls at dispatch average at most two,
    mean DELETE is below 450 ms and p95 is below 825 ms. Keep the
    low-load and no-throttle checks. Otherwise two qualifying misses can
    recover on a 3% gain to at least 85% without a relative cost rise.
    Measure the new probe against the last four-slot window. A failed
    probe gets the ordinary cooldown. A target hit stays at four.
  - After a failed ordinary probe to five or six, a low-load window
    at the lower width can retry once (`retry_probe`). The failed
    sample must have reached 80% of goal with spare capacity (at most
    75% active, no throttle, mean below 1125 ms and p95 below 1650 ms).
    Require at most 60% active on retry, at least 85% of goal, retention
    of 90% of the failed rate and a relative DELETE cost improvement
    without a relative rise in the other metric. The first cooldown
    window may qualify directly. If it misses with positive throughput
    and spare capacity, the second must also gain 3% over the first
    without a cost rise. Take the latest lower-width sample as reference.
    A target hit cancels the retry. Failed retries, confirmations,
    rechecks and above-goal probes get the full cooldown.
  - After climbing from four to five, allow one `probe_headroom` to
    six on two consecutive regular target hits below both 110% of
    target and the approved rate. Exclude probe evaluation, pressure,
    cooldown and recovery. Require no relative cost rise. Returning
    from six does not rearm this exception.
- Otherwise hold at target except for one step from six to seven
  (`probe_headroom`) when the extra early-check conditions above
  hold at either the early or regular boundary. Compare either headroom
  probe against its original reference even if it meets the target.
  Back off immediately at mean DELETE of 1125 ms or p95 of 1800 ms
  or higher. Otherwise require the same gain and bounded confirmation
  rules as a below-target probe. A target hit alone cannot pass this
  comparison, including on recheck. A successful headroom probe holds
  its new width without immediately probing another slot.
  Only when the approved rate is the goal, allow 3%
  headroom for discrete token bucket refills. This does not change
  reported throughput. After meeting the goal, allow a single ordinary
  miss before probing one additional slot. Never increase with zero
  progress or p95 at or above 1800 ms.
- Below target, undo a probe unless it improves throughput by at least
  3%, or 5% if DELETE cost rises. A cost rise means at least 10% and
  25 ms for the mean, or 20% and 50 ms for p95. With no such rise and
  p95 below 1125 ms, a 1.5% to under 3% gain gets one more window at
  that width. Both windows must independently clear 1.5% against the
  original reference for this exception. A normal gain or target hit
  still qualifies on its own. A failed confirmation backs off as usual.
- At a stable width (goal or ceiling), hold on degradation (a miss
  with loss over 5% and a cost rise). Above four, remove one slot on
  two consecutive degradations, subject to the bounded hold below.
  Keep a stable baseline at the ceiling
  through gradual slowdowns. After a soft reduction, record target
  hits during two full cooldown windows. At six or seven, the second
  window may probe one slot higher (`recover_probe`) if both are
  below goal but at least 90% of it and the second gains at least 3%
  without a relative cost rise. Both require mean below 1125 ms, p95
  below 1650 ms, average active calls at most 75% of width and no
  throttle wait. Apply the normal probe checks against the second
  window. The four-slot exception is described above.
- At seven or eight slots, a clean window with at least 90% of the
  effective goal, mean DELETE below 1125 ms and p95 below 1800 ms can
  delay a latency-based reduction for a bounded recheck.
  - On the first costly probe result, require the pre-probe rate to
    have reached 90% too and reject a throughput loss greater than 5%
    immediately. Otherwise hold (`probe_hold_latency`) and recheck against that
    original rate and latency. Require the normal 3% or 5% gain or a
    target hit. Never combine this with small-gain confirmation.
  - At a width that reached the goal, hold on the second consecutive
    degradation (`hold_latency`). A third normally reduces width.
    Allow one last hold (`hold_steady`) only if the second and third
    windows both reach 95% of goal, have spare capacity as above,
    and the third loses at most 2% against the second without a
    relative cost rise. A fourth consecutive degradation backs off.
    Neither a probe nor a ceiling alone qualifies for this extra hold.
- At six slots that previously reached the goal, allow the same
  single `hold_latency` on a second degradation at 90% of goal
  or better with mean below 1125 ms, p95 below 1650 ms, average active
  calls at most 75% of width and no throttle wait. A narrower exception
  covers a second dip at 88% to below 90% of goal. The first must have
  reached 95% of goal and the second must retain 90% of the first.
  Require both windows to have the same spare capacity and no throttle
  wait, with measured mean below 750 ms and p95 below 1125 ms.
  A third consecutive degradation still backs off.
- On a below-goal probe from five to six with rising DELETE cost, allow
  one `probe_hold_latency` recheck if five reached 95% of goal, the loss
  is at most 5% and the six-slot window passes the tighter latency and
  spare capacity checks above. From 85% to below 95% of goal, require
  the same checks and no throughput loss. Compare against the original five-slot
  sample. Existing gains eligible for `probe_recheck` keep that reason.
  Never extend a confirmation, a recheck or an above-goal probe.
- A failed probe at six or more slots can also get a single recheck
  (`probe_recheck`) under the same low concurrency and zero throttle
  conditions as the early check. Require at least 1.5% gain or, at
  seven or eight slots, both rates at or above 90% of the effective
  goal with at most 5% loss. Mean DELETE must be below 1200 ms and p95
  below 1650 ms. The existing near-goal latency hold also applies
  to low-utilization probes with equal or better latency (mean below
  1125 ms and p95 below 1800 ms). The same recheck applies whether
  latency rose or the gain was simply too small.
  Keep the original reference and require a normal gain
  or target hit next. All probe holds share one allowance, use the
  shorter grouping wait and preserve the approved rate and time budgets.
- Before probing eight, seven may spend one extra window grouping
  permits (`hold_seven`) when the permit groups are fragmented as
  defined below, throughput reaches 85% of goal, mean DELETE is below
  1125 ms and p95 below 1650 ms. Only a baseline or accepted initial
  gain qualifies. This one-shot hold never establishes a target reference
  or grants an ordinary miss.
  Failed probes, rechecks, confirmations and target holds keep their
  existing rules.
- Two consecutive unthrottled windows at eight with positive throughput
  below 90% of goal, mean DELETE at least 1125 ms and p95 at least
  1650 ms step back to seven (`ceiling_latency`) with normal cooldown.
  This also covers a consistently expensive ceiling without a fast
  reference. An accepted probe counts as the first window. The same
  high-cost conditions at seven block an upward probe
  (`probe_blocked_latency`) until they clear. A failed probe still
  backs off immediately.
- Hard pressure takes priority. Keep V3 halving and discard feedback
  history immediately. Never count drain receipts toward growth.
- A single slow permit can consume the transaction budget before any
  DELETE in the released suffix. After durable no-write release and
  controller confirmation, `permit_budget` reduces width by one above
  four slots. The latest registration must take at least 500 ms,
  account for at least half of every affected transaction's age and
  explain at least one direct shortfall with over 100 ms to spare.
  All must have positive time left. A sibling with sufficient budget
  must have rolled back at the same wave guard (peer_budget) or
  followed the immediately preceding refused dispatch in that wave.
  If registration alone cannot explain every member, `ledger_budget`
  allows the same one-slot reduction only for a registration of at
  least 150 ms. For each member separately, add only measured overlap
  with prior serial permit and receipt callbacks after preparation.
  The combined delay must satisfy the same 500 ms minimum, half-age
  and 100 ms margin tests. Never count an entire queue wait or borrow
  a peer's timing.
  Check receipt gaps only between committed writers. An early
  no-write rollback has no commit receipt. Keep all rollback, guard,
  cache invalidation, backoff and recovery limits. Use normal hard
  backoff on another incident before a full window, during pressure
  or cooldown, on slow DELETE, commit receipt gaps, timeouts,
  post-write failures or ambiguous timing.
  A failed confirmation still stops the run.

For a sparse prefix (one or two ready permits or contiguous receipts)
and estimated callback cost at least 96 ms, V4 allows up to 1/4 of
that cost, capped at 40 ms from the oldest completion. This includes
the initial 96 ms estimate. Only extend the wait above four slots
or at the approved ceiling. Keep the original grace while establishing
a four-slot baseline with room to grow, during recovery below it,
during cooldown or degradation, and until the first complete window
after a hard reduction.

Two further optimizations use those same width and pressure gates.

- When a single unthrottled candidate is ready and a peer is still
  reading or reserving rate, wait before BEGIN for at most 1/12 of
  the cheaper of the last permit and receipt callbacks, capped at
  10 ms from readiness. Both calls must have taken at least 96 ms.
  Skip gap reads, catalog rechecks, active preparations, ready hooks
  and receipt gaps. The first event ends the wait. This delay is
  included in `begin_wait`. With fragmented permit groups as defined
  below, at least six slots and a last permit of at least 150 ms,
  refill free read slots after settlement before granting BEGIN to
  one or two waiting readers. Allow up to 1/6 of the cheaper callback,
  capped at 25 ms from the oldest readiness. If the measured candidate
  mean exceeds this grace but fits within 1/3 of the cheaper callback
  and 45 ms, allow the mean plus 5 ms within those same bounds.
  The oldest readiness still anchors the timer, and any event ends it.
  At five slots, after ten batches, skip the wait unless a lone
  reader has fragmented permits or receipts, the last permit cost
  at least 150 ms and the last receipt cost at least 96 ms. Allow
  refill before BEGIN only if the measured candidate mean fits
  within 1/5 of receipt cost and 25 ms. Wait for at most the mean
  plus 3 ms within both bounds. If both hooks are fragmented,
  allow up to 1/4 of receipt cost and 35 ms, still subject to
  the mean plus 3 ms. A pair proceeds immediately.
  At five or six slots with spare capacity and no throttle wait,
  if the last registration took at least 150 ms and measured reads
  average at most 1/4 of that cost, leave ordinary speculative reads
  to the next fill after registration. Explicit reader alignment
  above still takes priority. At six, when a contiguous committed prefix
  is ready for settlement, defer filling free slots until it
  settles if the last receipt cost at least 96 ms and measured reads
  average at most 1/4 of that cost. Use the same spare capacity and
  no-throttle checks. At four and five, also defer these short reads
  for a fragmented hook (registration or settlement respectively),
  even in soft cooldown. At seven or eight, require fragmentation in
  that specific hook, positive acknowledged throughput below target
  in the current window, no cooldown, mean BEGIN wait at least 120 ms,
  mean DELETE below 1125 ms and p95 below 1650 ms. These deferrals
  only change speculative read timing.
  Keep the original grace in cooldown and at four below the ceiling.
  Skip during pressure or hard recovery. Never wait for a missing receipt. Recompute
  credit and width at refill. Always verify the pinned transaction
  before registration and recheck binding before DELETE.
- For a sparse permit or receipt group, allow up to 1/3 of callback
  cost, capped at 50 ms, when that hook averages at most two batches
  per group in the window. Require at least twice the width in
  acknowledged batches, average BEGIN wait of at least 80 ms,
  average active calls at most 75% of width and no throttle wait.
  At five, a lone receipt can use 2/5 of the last measured callback
  cost within the same cap if no BEGIN or permit is waiting. At six,
  allow this only if the last permit also cost at least 150 ms.
  The second receipt restores the 1/3 cap from the original anchor.
  At five, revert to the original permit grace as soon as two permits
  can share a call while a reader is waiting for BEGIN.

When a third peer joins, shorten the permit or receipt deadline
to the original grace, never restarting it. Wait only for already
launched peers. The entire permit wait must fit alongside write reserve,
callback cost and 100 ms headroom. A stop, drain, unrelated event or tight peer still
ends collection. The row budget, dispatch order and receipt rules do
not change.

At the tail, V4 can place shorter candidate pages first within one
ready set before assigning batch numbers or obtaining local holds.
This avoids placing a fast follower behind a larger DELETE when cost
scales with page size. Equal sizes retain their order. Require standard
read limits, a measured permit cost and the same transaction headroom
as for grouping. Skip in cooldown, pressure or hard recovery. Never
reorder numbered batches. A short page still needs durable settlement
and a subsequent read to establish exhaustion.

### V4 window logs

Look for `ob_pacing_v4` at INFO in the configured GOC logger or the Go
standard logger when GOC logging is unconfigured. Task and run IDs
are limited to 1–20 ASCII digits and otherwise replaced with a dash.
No SQL, keys, connection details or raw errors are included.

- `window` is the per-execution event sequence. `complete=true` marks a
  decision window. `width`, `next` and `limit` are admission slots.
  `delete_active_at_start_avg` and `delete_active_at_start_peak` measure
  concurrent DELETE calls at dispatch, including the current call,
  sampled on the acknowledged batches even without OnPhaseTiming.
- Compare `rows_per_sec` from confirmed `rows` and elapsed time with
  `target_rps`. DELETE mean and histogram p95 are in microseconds.
  Divide `batches` by `permit_groups` or `receipt_groups` for the
  grouping factor. A permit spanning two windows counts once in each.
- Stage fields ending in `_mean_us` average microseconds over the same
  committed batches, counting a shared operation once per participant.
  `candidate` and `throttle` measure selection and rate waits.
  `begin_wait` includes catalog waiting and time parked behind an
  earlier receipt after a speculative read. A parked page suppresses
  additional receipt grouping waits. Compare `gap_read_batches` with
  `receipt_groups` and `settlement_mean_us` to assess the trade-off.
  `prepare`
  covers transaction preparation. `queue` runs from prepared to registration
  start. `permit`, `precheck` and `gate` measure registration, write checks
  and ordered dispatch. After DELETE, `post_delete_proof` and `commit`
  measure route proof and commit. `receipt_order` waits for earlier writers,
  `receipt_coordinator` for collection and `settlement` measures the
  settlement call for the whole prefix. Times overlap between batches.
  `gap_read_batches` counts sampled batches read ahead during a gap.
  Zero batches yield zero means. Compare whole runs by final confirmed
  rows divided by full elapsed time, including warm-up and drain.
- `reason` identifies a probe, confirmation, hold or reduction. Hard
  reductions and a nonempty final partial window use `complete=false`.
  The triggering prefix is excluded from clean samples. `trigger_us`
  records the slow DELETE, receipt gap or recovered statement duration
  when available. For `permit_budget` it records registration duration.
  For `ledger_budget` it records the largest credited combined delay.
  For a lock-wait drain it records the longest eligible lock wait.
  Partial windows shorter than 1 ms report zero rate. Use only complete
  windows to assess sustained throughput. Partial and warm-up samples
  are not run totals.
- Output is asynchronous and best effort. Sort by window within a run.
  A process with 32 outstanding log writes drops new records instead of
  blocking transactions. Run and Wait do not flush logs, so a process
  exit may lose the tail. A sink failure cannot authorize a retry.

With timing enabled, `prepare_table_solo` and `prepare_table_parallel`
split table checks by overlap with another table check in this run.
`delete_active_1`, `delete_active_2_4` and `delete_active_5_plus` count
concurrent calls at dispatch including this DELETE. `delete_with_table`
and `delete_without_table` split by overlap with any table check during
execution. These are client intervals and cannot establish lock contention.
Each split reuses the same stage duration.

Under the original grouping policy, for a lone ready permit or receipt, the coordinator can collect a peer
already in flight if the preceding callback of the same kind took at
least 64 ms. The grace period is 1/32 of that cost, capped at 5 ms from
the first completion. The first new event ends the wait. A permit also
requires headroom for the estimated callback cost, write reserve, grace
period and 100 ms. Receipt grouping requires no prepared, preparing or
parked readers. Never advance past a missing receipt. All normal checks
remain mandatory. Runs without this capability retain nonblocking collection.

After grouping, `SetPartitionBurstGroupingV1() bool` optionally collects
several ready transactions or consecutive receipts within the same window.
Use one timer anchored to the oldest completion. Never restart it on
arrival. Stop waiting if any ready transaction lacks headroom, a receipt
gap is observed, a stop is requested or no peer remains. Hooks still run
serially. This changes neither dispatch budgets nor recovery eligibility.

With phase observations enabled, `OBEngine.PartitionStatementV1(ctx)`
returns `table` only on the pinned identity query and `delete` only on
the independent DELETE call. An empty value covers all other statements,
including catalog checks. Driver integrations can split prepare and execute
without parsing SQL. Exclude driver.ErrSkip before prepared fallback.
`prepare_table_miss`, `prepare_table_expired` and `prepare_table_disabled`
are subsets of `prepare_table` by backend safety cache state. Likewise
`delete_cached` and `delete_checked` split DELETE attempts by whether this
turn hit the safety cache or revalidated in its transaction. These are not
additional work or evidence of authorization.

`permit_group_wait` and `receipt_group_wait` are per-group observations
that overlap queue or receipt wait. The `prepare` duration excludes both
admission waits (`begin_wait` sums those waits). Preparation substeps are
`prepare_catalog`, `prepare_isolation`, `prepare_begin`, `prepare_pin`,
`prepare_binding`, `prepare_session`, `prepare_table`, `prepare_safety`
and `prepare_recheck`. Only executed steps are reported, including a
failing step. A repeated catalog check contributes to the same turn.
No observer runs on a writer goroutine.

### Per-writer observations

Before Run, install `SetPartitionWriteDiagnosticV1(OBWriteDiagnosticV1) bool` on an independent runner. The coordinator calls it once per successfully registered batch in issue order before receipt processing. Its parameters are batch, one-based slot, point, reason, DELETE error kind, point and DELETE server numbers, rollback failure flag and an owned duration map. Consume bounded samples without blocking. Callback panics are isolated. No observation authorizes release or replay.

- `beginWait` measures waiting for preparation after rate reservation. The phase callback calls this `begin_wait`. It is absent without the pre-BEGIN handoff. Candidate and throttle observations survive a drain. Preparation failures retain the wait measured at entry to preparation.
- `queue` spans completed preparation to the start of registration. It consists of `queueReceive` (until coordinator receipt), `queueReady` (until admission starts) and `queueIssue` (assignment and BeforeBatch). Phase keys are `queue_receive`, `queue_ready` and `queue_issue`. The portions overlapping synchronous receipt settlement or earlier registration appear as `receiptOverlap` and `permitOverlap` (`queue_receipt_overlap` and `queue_permit_overlap`). Do not add overlaps to queue. A single callback can overlap multiple writers.
- Pre-DELETE budget observations include the actual `reserve` and queue breakdown. The phase callback also reports `queue`, `precheck` and `gate` for registered writers that reached those stages.
- `queue`, `permit`, `permitLeft`, `precheck`, `gate`, `age`, `limit`, `remaining` and `reserve` describe registration, dispatch and the effective fence.
- `delete`, `route`, `read`, `warnings`, `binding`, `afterProof`, `hardLeft` and `commit` describe the write, proof and commit. Remaining times may be negative. The hard write deadline can outlive the run window. Durations alone cannot establish whether a stage was reached.
- Points distinguish registration, precheck, dispatch, DELETE, route read, warnings, comparison, transaction binding, final proof fence, commit admission, COMMIT and rollback. A rollback failure can coexist with the original route error. Numeric codes are per writer. Driver messages, routes, markers, SQL and keys are excluded.

### Shared safety contract

Callbacks are serialized. BeforeStatement must atomically reserve the proposed limit, register the number and recheck the current lease, cutoff, approval, cancellation and window. Return a matching StatementPermit only after durable registration and authorization. Preparation alone never allows writing. Each short transaction rechecks the pinned identity, safety constraints and table/index/tablet shape, then applies the original filters and window to the exact candidate keys. No transaction is retried internally.

For high-throughput partition runs, callers may optionally set `OBRequest.CatalogRecheckInterval` (up to 1 minute) to bound how often full catalog checks, per-backend session/safety checks, and per-partition EXPLAIN checks repeat across waves (while always retaining per-transaction page pinning, OBProxy transaction binding/route probes, and immediate full rechecks on any unverified backend rotation). Callers may also supply `OBHooks.BeforeStatementWave` and `OBHooks.AfterCommitWave` to prepare writer transactions in parallel and settle a clean wave's registrations and commit receipts in one atomic callback per phase; any partial-wave failure falls back to per-batch `AfterCommit` and `OBReceiptDeferred`.

The user table ID lookup and the privilege, trigger and foreign key probe use the OceanBase [`DYNAMIC_SAMPLING(0)` hint](https://www.oceanbase.com/docs/common-oceanbase-database-1000000002911539) on these two metadata statements only. With OB CE 4.3.5.6 and ODP 4.3.6.1, generating a fresh plan for the privilege probe could clear the explicit transaction marker. The table ID lookup uses the same precaution. The hint changes no session defaults or identity checks. A missing marker or inconsistent route still stops admission before a DELETE.

Persist ordinary receipts atomically with their audit, quota settlement and partition checkpoint. The empty string is the OBPrimary partition key. The cursor key vector is in PRIMARY ordinal order. Keep the complete cursor map and contiguous confirmed watermark. A new runner must use only reconciled durable state and the original cutoff, with already consumed time and row allowances deducted.

A failed wave stops new dispatch and drains existing work. The controller must reject new claims while any registration remains unresolved. Use the following rules even if the process exits before returning a result.

- Pending lists issued batches that need reconciliation. Dispositions records each effect and receipt status. For a prepared or authorized peer that never wrote, release a reservation only after confirming no write and reconciling the registration under the correct epoch. For an explicit rollback, verify its outcome before releasing the reservation.
- `Dispositions[number].Delete` reports local elapsed time between transaction acquisition and DELETE, time in ExecContext, and a fixed failure kind. Only a typed server error from that call supplies ErrorNumber. An empty kind gives no DELETE error evidence. Match the exact batch when diagnosing a peer stop. A route probe may have a different StructureErrorNumber. Keep using the effect, receipt and freeze gates for reconciliation.
- Set `OBHooks.RecoverDeleteTimeout` only if both installed lock-wait callbacks also accept 4012. With atomic partition hooks, an isolated direct server 4012 at DELETE uses the same bounded retry and terminal settlement as 1205. Both share one retry budget. Route and transaction checks, acknowledged rollback, joined peers and durable release remain mandatory. Wrapped errors, lost replies, ambiguous rollback and COMMIT errors cannot use this path. The option defaults to false.
- V2 with both release callbacks allows simultaneous direct 4012 rollbacks on distinct partitions. Validate all peers and the entire retry budget before releasing in issue order. Charge one retry per rolled-back partition. Use the longest applicable backoff and a new authorization per page. Mixed 1205/4012 failures and exhausted budgets only qualify for terminal settlement. The timing observation `delete_retry_4012` reports the next DELETE attempt per released partition. Releasing a reservation alone does not produce this observation.
- After installing recovery V1, pacing V2 and both lock-wait hooks, a runner can opt in with `SetPartitionMixedRecoveryV1(OBConfirmRecovery) bool`. The separate callback shares the recovery event sequence. It receives confirmed commits and at least one verified direct 4012 rollback, followed by a contiguous registered NoWrite suffix stopped by the permit or dispatch budget. Each partition appears once. Check the complete ordered evidence against successful receipts and watermarks. A peer stop alone, 1205, a commit-budget rollback, a gap or an exhausted limit disallows mixed recovery. Successful recovery charges each 4012 partition and one budget restart, waits once for the longer backoff, and selects fresh candidates. Only timed-out partitions shrink their page size. Older callers keep the conservative stop.
- `ReleaseLockWait` is optional. It applies to atomic partition waves with both wave hooks. All writers must have joined, with one direct MySQL 1205 DELETE failure (or the opted-in 4012 cases above), verified rollback and any remaining active writers committed. In issue order, the controller must durably record each commit and release the original reservation for the rollback. An error, panic or lost release acknowledgement freezes progress. An unresolved earlier receipt blocks the release.
- Only after settlement may the loop read a new page from the prior committed cursor. The original batch number is spent. The loop backs off for 250 ms, then 500 ms on the second consecutive conflict in a partition. It halves the affected page limit (minimum one), doubles it after each ten successful batches up to the configured limit, and refreshes checks and permissions. Limits are consecutive no-progress circuit breakers: two consecutive retries per partition without a commit on that partition, and three consecutive recovery cycles across the runner without committing any batch (both reset to zero on committed progress, with no fixed lifetime total cap).
- A caller using `ReleaseLockWait` may also supply `ReleaseTerminalLockWait` for a wave that has exhausted either retry limit or contains multiple direct 1205 rollbacks. Every active writer must have committed or completed a verified 1205 or opted-in 4012 rollback. Persist each rollback with the same checks as a retry release and each commit in issue order. If every receipt succeeds, the run stops with `ErrWrite`, `RolledBack` and `Durable`. `Last` identifies the first rollback. Only the committed partitions advance. A successful callback alone cannot establish that later receipts succeeded. With no terminal hook or a different failure, the existing failure path applies. Cursor and takeover checks still apply.
- A commit or rollback with uncertain outcome freezes the scope. A failed receipt after a known commit also freezes it. Retain reservations and do not repeat DELETE. A missing receipt requires a ledger read and reconciliation.
- For a failed Tx.Commit, use the pending batch number to read its own OBDisposition.Commit. It reports a sanitized category, the server error number where available, time from successful BeginTx to Commit, and time spent in Commit. An empty category means no such observation. Timing includes client and network delays. Even an error numbered 1205 or 6002 at commit leaves the outcome unknown.
- ReleaseAgedBatch is optional on atomic partition runs (both wave hooks, fresh or validly resumed). Check the oldest BEGIN and earliest deadline at registration, then check each slot after its own binding and route checks, immediately before DELETE. Remaining time is the minimum across the client statement, run window, transaction and idle limits. Reserve 40% of the tightest observed session/statement limit at startup. Increase the reserve to the peak combined DELETE, proof and commit duration of the last 64 verified writes plus the existing commit margin, capped at 80% of the limit. The check refuses equality. No estimate can rule out a new latency spike after dispatch.
- Before Run, independent controllers with Recovery V1 and Pacing V2 can opt in with `SetPartitionDeleteBudgetV1() bool`. This raises the initial reserve to 55%. The rolling peak adds 10% of the tightest limit, up to 500 ms, still capped at 80% overall. Time spent on cold checks, registration and dispatch reduces the remaining budget.
- At dispatch, take that same margin off the remaining time for the DELETE query hint. Round down in 50 ms steps and never raise the lowest observed session query limit. Refuse a missing limit or a stale permit before sending SQL. The client DELETE deadline leaves half the margin for proof and rollback. The original deadline still applies to COMMIT admission. The hint can arrive late or be ignored.
- A late success cannot proceed to COMMIT. An exact client deadline error qualifies for budget rollback only when the child deadline actually elapsed and the original proxy, backend and transaction binding still verify. Early, wrapped and transport errors do not qualify. The ordinary commit-budget receipt and recovery confirmation must succeed before reselection. A direct server 4012 follows the existing lock-wait policy. No diagnostic or timeout alone proves rollback.
- After installing Delete Budget V1 and Mixed Recovery V1, an independent proxy runner may opt in with `SetPartitionRollbackProofV1(OBConfirmRecovery) bool`. The caller must use a 5 s statement budget. With verified 8 s transaction and idle limits, the single post-DELETE proof may finish up to 2 s beyond the statement deadline, leaving at least 1 s for rollback. The proof must start before the original deadline. Caller cancellation and any earlier hard deadline still apply. Only this proof gets the extra time. A late result requires a successful rollback before the session limit. Never repeat a failed query, reissue the same batch, or allow a late COMMIT.
- The new callback attests an ordered group containing a direct DELETE 4012 rollback and a commit-budget rollback or a verified NoWrite suffix. It can include confirmed commits. If the timeout interrupts a concurrent registration, the coordinator must finish that registration and receive an explicit rollback for every permit in the unsent suffix. A peer stop alone is insufficient. Budget-only suffixes on a nonterminal 4012 still use Mixed Recovery V1. Require a distinct partition per batch, all receipts, the same recovery sequence, and exact confirmed and issued watermarks. A restart uses both retry budgets and one backoff. On exhaustion each 4012 must have a terminal receipt, budget rollbacks keep their ordinary receipts, and the callback receives `limit="terminal"`. Stop with `ErrWrite` and the first terminal 4012. Missing evidence, a failed probe, transport loss or an uncertain rollback still fences recovery.
- Only the dispatch decisions are ordered. Prechecks and writes may overlap. After a refusal, the affected batch and subsequent permits form a no-write suffix. Verify all rollbacks and settle the earlier receipts first. Record each no-write receipt in issue order, without advancing its cursor. A lost acknowledgement freezes the gap and suffix. Without the recovery V1 extension, allow one fresh selection with a new permit and batch number. A second fully acknowledged no-write refusal returns ErrOBTransactionBudget with guard / NoWrite / Durable. Existing earlier commit-budget failures keep their own disposition.
- Independent writers back off 250 ms before a single refresh or use the bounded V1 backoff. After budget recovery, halve active slots down to two or the original width if smaller, except for the V4 permit-only case above. Without V4, add one slot after eight acknowledged batches per active slot up to the pacing ceiling. V4 uses feedback windows for growth. Neither row limits nor rate limits increase.
- Independent controllers can install `SetPartitionDispatchGuardV1() bool` before Run to guard attempts without ReleaseAgedBatch, including takeover. This mode stops on refusal and leaves reservations for reconciliation. It cannot authorize recovery.

- After DELETE, verify the registered backend and any proxy binding before accepting any outcome. The coordinator reports this time as `post_delete_route`. Before COMMIT the writer checks the remaining transaction, idle and statement budgets including BEGIN latency and the operation deadline. It rolls back when no more than 10% of the tightest limit (capped at 100 ms) remains. Lost connection, unverified route, failed rollback and ambiguous commit all keep the reservation frozen.
- Before Run, an atomic partition controller may opt in via the runner's `SetCommitBudgetRelease(func(context.Context, Batch, bool) error) bool` method. Persist a verified rollback receipt in issue order without advancing the cursor. The final argument signals a terminal release. Acknowledged rollbacks share the single refresh with the pre-DELETE guard. Refresh reads new candidates, renews permits and preserves the batch size. A second expiration after DELETE returns `ErrOBCommitBudget` with RolledBack and Durable only after all receipts succeed. Without this callback the caller must reconcile the rollback before continuing.
- A known peer commit beyond an earlier gap is audited with OBReceiptDeferred(ctx) true. Its callback receives no usable checkpoint and the prior confirmed count. Save only the batch evidence and actual affected rows. Deferred contains the full evidence for subsequent reconciliation. Neither global nor partition progress can cross the gap. Never resume directly from Pending, Deferred or a frozen result.
- Stop cancels local work. Wait joins local workers and callbacks. VerifyStopped uses a fresh observer and the complete Prior to check tenant-wide process visibility, warnings and identity. Only a fresh stopped result under an independently fenced lease can support takeover. Session disappearance alone cannot prove a prior transaction's disposition.

## Offline checks

```sh
GO_OAK_CHUNK_INTEGRATION_TEST=0 GOPROXY=off GOWORK=off go test -mod=readonly -race -count=1 ./periodic -run '^TestOB'
GO_OAK_CHUNK_INTEGRATION_TEST=0 GOPROXY=off GOWORK=off go vet -mod=readonly ./periodic
```

For OBPartition, each CHAR or VARCHAR primary-key component may declare up to 1024 bytes. Binary components retain the 512-byte limit. For OBTime (non-partitioned secondary time index), 1–8 non-null primary-key columns are supported with 512 bytes per CHAR/VARCHAR/BINARY/VARBINARY component and 2048 bytes total across non-integer primary-key components (aligned with MySQLTime). Cursor and DELETE bindings must fit both the declared octet length and character width. OBPrimary still requires one integer key.

After the run finishes, the optional method
`PartitionRecoveryStatsV1() (int, bool, bool, bool)` returns actual restarts
(unbounded) and the total, rolling-window and consecutive limit flags,
respectively. The total and rolling-window flags are always false now that only
the consecutive no-progress limit applies. A confirmed drain interrupted during
backoff counts as a confirmation only. Before completion all values are zero.

## Time-budget drain

An OBPartition runner optionally implements `SetPartitionDrainDeadlineV1(time.Time) bool`. Register a nonzero absolute admission cutoff once before Run. Choose an instant early enough to finish outstanding statements, persist receipts and close the writer set. Both wave and independent coordinators stop admitting new work at a dispatch boundary. A wave already in admission may finish. Rate waits can end early. Speculative reads join and unissued prepared transactions roll back without spending a number. The window, statement deadlines, cancellation and hard execution limit remain in force.

A joined time-budget exit requires Run to return a nil error, `ControlledBudgetReached` and phase `ob_time_budget`, followed by a successful Wait. Exhaustion, a row limit, and a time limit have distinct meanings. The caller must reconcile every issued number against durable receipts and establish stop for the original writer set before releasing ownership. A historical timeout supplies no such evidence.
