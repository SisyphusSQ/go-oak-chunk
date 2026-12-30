# TiDB periodic cleanup

Use `periodic.TiDBEngine{}` with strategy `periodic.TiDBTuple` on a dedicated caller-owned connection. It shares the SDK's one-shot lifecycle and receipt protocol. All target SQL uses the TiDB dialect.

## Connection and ownership

The controller pins the cluster route, authenticated account and schema. `Target.Resource` must identify the approved cluster. Set `Target.ServerUUID` to `periodic.TiDBClusterIdentity`. This constant identifies the dialect only. The SDK checks the TiDB capability, version, physical table ID, current account digest, schema, connection ID and session settings. It cannot authenticate an external route or renew a controller lease.

Provide an idle connection with the approved session time zone, autocommit enabled, a 100 MiB query memory quota and OOM cancellation. Empty `Target.TimeRule` requires UTC (+00:00). Beijing and Unix (`UnixSeconds` / `UnixMilliseconds`) rules require +08:00. The account must have visibility of the required catalog and inbound relationships. The SDK rejects unknown metadata. It never sets session variables, takes an advisory lock, reconnects or closes the borrowed connection. The controller must hold a platform lease covering the target and fence the old epoch before transferring ownership.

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
5. A lost commit or failed rollback after a write freezes the run. A known commit with an unconfirmed receipt requires metadata reconciliation. Even when `tx.Commit` returns a server error, `Result.Diagnostic` records only the sanitized `BatchDiagnostic` (phase/kind/number/timings, never raw SQL or driver text) while `Effect` stays `unknown` with no retry. By default the SDK never replays a failed transaction. Opting into `TiDBHooks.ReleaseLockWait` / `ReleaseTerminalLockWait` (`SupportsSerialLockWaitRecoveryV1()`) admits bounded in-runner backoff and batch halving (consecutive 3, total 12) strictly after a confirmed rollback on direct pre-commit server errors (`1205`/`1213`/`3024`/`9007`/`8022`/`8028`), requiring synchronous closure of registered intents (`diag.Registered==true`), fresh candidate reads, and full `tidbRecheck` before any retry. A successful stop observation cannot clear an unknown outcome.
6. After fencing the old epoch, use `engine.VerifyStopped(ctx, observer, prior)` on a fresh independent connection on the same cluster with PROCESS visibility. The SDK checks the observer, cluster process list, active transactions and warnings. Unavailable cluster metadata or warnings fail closed. Once stopped and reconciled, restore the same approved plan, `Resume`, `Confirmed` and `NextNumber=Resume.Number+1` with a new writer and epoch. Deduct elapsed time and prior consumption.

### Expired commit fence after DELETE

A controller with a read-only `BeforeCommit` fence may supply
`TiDBHooks.ReleaseGuardTimeout`. This separate, optional callback covers
only a local statement deadline observed at that fence after DELETE
completed and before any attempt to COMMIT. A successful explicit ROLLBACK
is mandatory. The callback receives the registered batch and a diagnostic
with phase `guard`, kind `deadline` and no server error number. Recheck
ownership and durably record the rollback against that exact intent.
Do not advance the checkpoint or the confirmed count. A callback error,
timeout or panic leaves an unconfirmed receipt and stops the runner.

Once per runner, a successful release permits a new selection on the
same session with a new batch number. It uses the existing serial retry
limits and batch reduction, adding 1–100 ms of jitter. All admission,
locking, row validation and commit checks run again. The SDK reserves
time for the release, backoff and another statement inside the original
deadline. Cancellation, window closure, a wrapped or joined error, a
denial, a missing rollback response or any attempted COMMIT cannot use
this path. Existing lock-wait callbacks receive no new diagnostics.

## Candidate semantics

Clustered handles use the full ordered primary key. Nonclustered tables use the hidden `_tidb_rowid`. User-defined columns shadowing this handle are rejected. Tuple bounds and ordering use the server's indexed collation. The cursor stores ordered key bytes, batch number and confirmed watermark. Its timestamp stays zero. Each page requires an ordered TiDB scan with a limit. The controller should still bound duration because a selective filter can scan many rows.

On TiDB 7.1.5, consecutive single-key statements can reuse an earlier hidden handle. The locking read and delete each use `IGNORE_PLAN_CACHE()` when addressing one hidden handle. A multi-key read can still require the hint on its delete if only one row passes the locked date check. All keys remain bound parameters. The grant checks, predicates, window, transaction limits and receipt rules are unchanged.

DATETIME and TIMESTAMP use an exclusive whole-second cutoff. TIMESTAMP follows the session time zone. For DATETIME, `Beijing` selects Beijing wall time and `BeijingUTCDatetime` selects UTC wall time. `BeijingCalendar` refuses an ambiguous DATETIME. DATE and binary-collated CHAR or VARCHAR ISO dates use the start of the cutoff day in the approved calendar. The stored cutoff instant remains UTC. `UnixSeconds` and `UnixMilliseconds` require a non-generated `BIGINT` column, a positive cutoff (whole seconds or whole milliseconds respectively), no `Spec.TiDBScan` and no additional filter on the time column; both candidate scans and final DELETE enforce `time_col > 0 AND time_col < cutoff`, preserving zero, negative values and NULL.

By default the ISO path samples up to eight physical rows, then pages handles without a timestamp filter. It checks non-null dates under lock, accepting calendar dates and optional hour/minute, seconds and up to six fractional digits with a space or T separator. Encountering an invalid value stops execution. Leave `RequireFullBatch` false to allow zero-row progress. The final DELETE rechecks cutoff, structured filters, locked keys and window.

## Paced ISO scans

For a single integer clustered primary key and an ISO date column, opt in at preview time. This example uses the budgets tested on a disposable TiDB 8.5.2 instance. Choose limits appropriate for the approved target and load.

```go
spec.TiDBScan = &periodic.TiDBScan{
    GroupIndex: "auto", AllowPrimary: true,
    MaxGroups: 16, ProbeTimeout: 5 * time.Second,
    PageRows: 5000, RowsPerSec: 10000, RequestsPerSec: 50,
}
plan, err := (periodic.TiDBEngine{}).Plan(ctx, read, spec,
    periodic.CountRequest{Cap: 1, Timeout: 10 * time.Second})
```

- Use an empty `GroupIndex` for primary scanning, including tasks that must inspect every non-null ISO value. A grouped scan can miss invalid values outside its index ranges. Sampling cannot establish full-column validity.
- By default, `"auto"` discovers a visible nonunique ascending BTREE on four complete VARCHAR columns ordered by group, date and two suffixes. The supported collations are `utf8mb4_bin`, `utf8_bin` and `ascii_bin`. The pinned session must also demonstrate PAD SPACE equality and binary ordering for each distinct collation. This check covers trailing ASCII spaces, case and tabs. The SDK repeats it with structural checks, preserves the original parameter and checkpoint bytes and trims trailing ASCII spaces only for local comparison and EXPLAIN matching. A failed comparison or NULL result makes the index ineligible before binding and stops a bound run. The implicit final sort key is the clustered handle. A specific index name restricts selection to that index. Grouped admission requires no additional filters.
- Preview fixes `HighKey` once, jumps between groups with ordered single-row seeks and stops at the first group beyond `MaxGroups`. NULL forms a separate group before non-null values, including the empty string. Each group page uses the same ordered index range for counting and execution. The first and subsequent pages require a limited EXPLAIN plan with an ordered range on the selected index. By default, continuations must start at the full prior key, even when many rows share a date. Additional sorts, TopN, full scans and incomplete cursor bounds fail admission.
- Only `AllowPrimary` permits pre-bind fallback for `index_ineligible`, `group_limit` or `index_plan`. Inspect `plan.Fallback` and `plan.Index`. Session, permission, query and timeout failures stop preview. A primary preview evaluates a bounded physical prefix, including filter flags when present. `PlanWithISOPrefix` may further reduce this prefix. A capped count is a lower bound. `at_least=0` still scans. Only an empty table or an exact grouped zero from this run can finish immediately.
- Group discovery and page counts are separate reads. `exact=0` means all discovered ranges returned no eligible rows within this run's ceiling. The statements have no common snapshot. A concurrent insert, group move or date backfill can fall behind an earlier read, even below `HighKey`. Execution rechecks identity and structure and skips the candidate scan for this result. Start a new preview from the beginning on the next scheduled run to cover these changes. Never reuse a zero count across runs.
- Persist the entire plan. Its digest binds the chosen strategy, schema, physical index, high key, cutoff, scan settings and count result. Keep `ScanStats` for observation only. A nil `Spec.TiDBScan` preserves legacy digests and the request-level `ISOScanRows` behavior. When opted in, `PageRows` controls the primary read page and caps grouped pages. The deletion batch and remaining row budget independently bound admitted candidates.
- Grouped checkpoints store six non-empty byte slices. The phase and ordinal (`row/N` or `end/N`) precede group, date, two suffixes and the decimal handle. A zero tag means NULL, a one tag precedes non-null bytes, and the end marker uses zero for absent fields and handle. Store these bytes unchanged. A group ends only after an empty page and a durable zero-row receipt. Reaching the maximum handle in a grouped page can still leave smaller handles at later dates or suffixes. Each candidate batch locks primary keys and rechecks the group and date. Index or access-plan drift during a run stops execution. A new run checks backfills behind the last checkpoint and above the previous high key.
- Scan pacing counts sample, high-key, seek, count and candidate requests, including EXPLAIN and empty pages. It runs outside transactions and respects cancellation and the enclosing deadline. A slow request increases spacing up to eightfold. Fast data reads reduce the penalty gradually. A timeout stops the operation. The first page can be read immediately. The independent deletion throttle still applies. `plan.ScanStats` and the optional synchronous `TiDBHooks.OnScan` report cumulative scan statistics for preview and execution respectively. Rows are logical results returned to the SDK. Storage keys examined, schema and identity checks, locks, callbacks and writes are outside these scan counters.

### Optional group and date prefix

For an ISO table with a clustered integer handle, set
`TiDBScan.GroupDatePrefix` and choose `GroupIndex` on a **new** plan.
The SDK accepts a visible ascending nonunique BTREE with two to sixteen
complete columns. The first two must be the group and date, both
`VARCHAR` using `utf8mb4_bin`. Additional columns participate in the
structure check but do not determine the cursor. The SDK verifies the
session's binary ordering and handling of trailing spaces. The plan
binds these semantics, the physical index and its full definition.

The ordered range includes the group, the original cutoff, the immutable
handle ceiling and, after a receipt, the **inclusive** last date. Each
page must pass EXPLAIN. A sort, a full scan or a missing range boundary
fails this check. A date may span several pages. After a successful
delete and durable receipt, the next query can find other rows at that
same date. Do not use the handle as a tie breaker. Both suffix slots in
the six-part cursor must carry the zero tag. A repeated boundary handle
in the next page fails closed. Only an empty range ends a group.
A full preview page can return a lower bound below the requested count
cap because preview never consumes the rows. A fresh run is still
required to cover backfills behind the cursor.

For a **new** preview, optionally set `TiDBPreview.AllowDateIndex` with
`TiDBScan.GroupDatePrefix`. When no eligible group/date index is found,
the same catalog read can instead select a visible ascending BTREE on
the date alone or the date followed by up to fifteen complete columns.
This option accepts unique and nonunique indexes. The first column must
be the ISO `VARCHAR` with `utf8mb4_bin` collation. The same restrictions
on filters, the handle and the connection apply. Use
`plan.UsesDateIndex()` to identify this path. Its single ordered range
requires no distinct group seeks and never emits a group-end receipt.
The six-part checkpoint has phase `row/1` and the zero tag for group
and both suffixes. It binds the last date and handle. Every page uses
the fixed ceiling and exclusive cutoff. Ties resume inclusively after
a durable receipt. Primary-key locks and date checks remain mandatory.
Only an empty range proves exhaustion. The index identity, uniqueness
and full column definition are part of the plan digest. A changed
index or unsafe execution plan stops a bound run. Versions without
this option cannot resume a date-leading plan. Leave the option off
until all workers can read it.

`TiDBScan.SampleFromHigh` independently selects the eight highest
handles for the ISO sample. This can avoid old deleted ranges at the low
end of the primary key. The physical row limit is applied before removing
NULL dates. Sampling remains a format check. Every candidate and each
locked row still require date validation. Neither switch changes the
write, commit or receipt protocol. Both default to false and are omitted
from older plan encodings. Resume with the entire original plan.

### Diagnosing an existence check

`TiDBPlan.CountProbe()` returns the last admission stage observed when
trying an optional unordered query and the peak client read latency at
that stage. `bounds`, `unverified` and `shape` precede the session
check. `concurrency`, `discovery`, `pressure` and `plan` identify later
checks. `single` and `multi` indicate selection of the corresponding
query, including when that read subsequently fails. An empty stage means
there is no observation. This in-memory diagnostic includes no SQL or
keys, is excluded from the serialized plan and cannot authorize a read.

### Combining date metadata checks

`TiDBRequest.CombineDateChecks` is disabled by default. On a fresh
continued date-prefix scan with `TiDBEngine.CompactChecks`, the guard
inside each transaction can fetch the table engine, handle kind, physical
ID, privilege visibility, foreign key and trigger checks, and the session
ordering probe in one SELECT. This takes four round trips instead of six
on a server exposing `TIDB_PK_TYPE`. An unknown-column response still
requires a complete check with the legacy sharding field.

The separate session, column and index checks still run on the same
connection for each batch. The guard rejects missing or inconsistent
results before issuing DML. No result crosses a transaction boundary.
Planning, resumption, row validation and controller authorization use
their existing checks.

### Rotating old date ranges

For recurring ISO cleanup, set `TiDBPreview.History` to an initially empty
`TiDBHistory` with cap one and grouped date prefixes enabled. The option
disables primary fallback. Only a single discovered group with a group/date
prefix, or a date-leading index with `AllowDateIndex`, and no extra filters
select a window. Other eligible index shapes keep their regular counting and
execution paths.

The hot range covers the newest expired day. The cold range works back
from an absolute exclusive date, 14 days at a time for the first year,
then widening at increasing ages. After ten years a final open-ended
range includes all older dates. A cold miss moves the next frontier.
A cold hit keeps it until a new read finds it empty. A hot hit gives
the cold range priority next time. After a timeout the controller can
set `Narrow` to retry a day at the same frontier. Every sweep wraps,
so late inserts behind a receipt or a completed range are revisited.
This requires continuing successful schedules. Sustained backlog and
read failures can delay another sweep.

A positive plan binds `DateWindow` into its digest. Preserve the full
plan for takeover and finish these checkpoints before downgrading.
A `window_empty` count has no executable writer and says nothing about
unvisited dates. Publish `DateWindow.Next` only on successful settlement
under the same task, table and rule. Discard failed previews and use
the original checkpoint on resume. Never report global exhaustion
from a windowed plan.

### Dense date ties

`TiDBRequest.UseDateReadAhead` defaults to false. It applies only to a
fresh continued scan on a date index or a grouped date prefix. After a
full batch at one date has a matching durable receipt, the next inclusive
read can request two batches in one ordered query. The expanded LIMIT
must pass the same plan checks. Both batches together must fit the page
size, one second of both configured row rates and the remaining row
allowance. The limiter charges for everything read, including discarded
rows.

With a date window the expanded read may instead include up to eight
whole batches, capped at 5,000 rows, the page size, a second of scan
rate, two seconds of write rate and the remaining allowance.

Only full extra batches at the same group and date as the previous lower
bound can be reused. The buffer expires two seconds from the start of that page
read. Consumption requires an exact match on the current run, plan,
cursor, batch number and confirmed rows. A pressure penalty, release,
partial receipt, changed position or cancellation discards the tail.
The tail is private to one serial run. It never proves exhaustion and
never advances a checkpoint. The next SQL read still includes the tied
date. Each batch requires its own admission, transaction, schema checks,
row locks, date validation, commit checks and acknowledgement. A missing
acknowledgement cannot authorize a second batch.

### Sizing the preview deadline

An optional `TiDBScan.PrimaryReadTimeout` sets a per-query limit for the
eight-row ISO sample, primary preview prefix and nonlocking ISO primary
pages. Use whole milliseconds up to five seconds. Zero preserves the
existing three-second server hint and legacy plan encoding. A shorter
preview deadline or execution statement budget still wins. Group queries,
high-key reads, locking reads and writes keep their existing limits. The
plan digest binds a nonzero value. Use the original serialized plan when
resuming. Upgrade readers before enabling the option on new plans.

For 16 distinct non-null groups in a nullable column with no eligible rows, the fixture uses 36 requests for discovery (a NULL miss, 16 hits and a final miss, each with EXPLAIN), 32 for group pages and two for sampling and the high key. At 50 requests per second, the limiter model gives the following elapsed times. Request latency includes preparation and all network round trips for a logical request.

| Per request | Group discovery | All 70 scan requests |
| --- | --- | --- |
| 1 ms | 0.72 s | 1.381 s |
| 60 ms | 2.16 s | 4.2 s |
| 100 ms | 3.6 s | 7 s |
| 140 ms | 5.04 s | 9.8 s |

The last row exceeds the five-second probe deadline. It shows the modeled cost without cancellation. A real timeout stops preview. The example allows ten seconds for the complete preview, including session, catalog and collation checks. The five-second discovery budget shares that deadline. Each paced preview request defaults to a separate limit of at most three seconds. The optional primary read budget above applies only to nonlocking primary reads. Earlier caller deadlines and connection timeouts still apply. Measure actual request latency before choosing limits.

For a fresh grouped plan with `TiDBScan.ProbeTimeout` set to five seconds,
`TiDBPreview.GroupDiscoveryTimeout` optionally replaces that aggregate
discovery limit. Use whole milliseconds up to ten seconds. Zero keeps the
original setting. A custom shorter probe limit cannot be overridden.
The total count deadline and any earlier caller deadline still cap all
work, including paced waits, catalog checks and counting. For example,
with a ten-second count budget, three seconds spent on earlier checks
leave at most seven seconds for discovery and counting combined.
Per-request timeouts, the group limit, ordered range checks and serialized
plan stay unchanged. A timeout aborts the preview even after some groups
were found.

For a slow initial group/date lookup, set `TiDBPreview.ExtendFirstGroupSeek`
with `ProbeHighGroup` and `ProbeGroupDate`. This opts the first non-NULL
ordered group/date seek into `FirstGroupReadTimeout` (up to eight seconds).
It requires a five-second `GroupReadTimeout` and a `GroupDiscoveryTimeout`
at least as long as the first read. Both the query hint and the client
deadline use the selected limit. Shorter caller, count and discovery
deadlines still apply. The option defaults to false and adds no requests.
The NULL probe, a group-only fallback, execution and resume retain their
original limits. Strict successors use the normal limit unless the separate
progress option below applies. A read error stops the preview.

### Checking the earliest date during group discovery

For a fresh preview with `GroupDatePrefix`, opt in with
`TiDBPreview.ProbeGroupDate`. The default is off. On an eligible
group/date index, an ordered seek reads the group and its earliest date
together. When that date is valid and on or after the cutoff, even the
unrestricted group has no matching date at that read. The high-key
subset must also be empty. Preview still checks the page plan with
`EXPLAIN` and can omit that group's first page read. It still enumerates
the entire domain and enforces the group limit before counting.

An unsuitable ordered plan permits a return to the ordinary seek.
A read error stops preview. A NULL or malformed first date, a group
selected from a hint instead of the returned row, or an earlier date
keeps the regular bounded page read. A date-leading index has no group
probe. Individual reads share the original preview deadline.

This observation is local to a single seek. Concurrent inserts can
change the result after a read. An executing scan reads the groups and
pages again, including those that had no matching dates during preview.
The observation never enters the plan digest, receipts or checkpoints.
Row locks and validation before deletion are unchanged.

### Optional probe for a common group

Set `TiDBPreview.ProbeHighGroup` only for fresh high-end ISO previews with
`GroupDatePrefix`, `SampleFromHigh`, a group index and a positive
`HighReadTimeout`. The default is off. On an eligible group/date
index the ceiling read also returns a possible grouping value. Only
a single simple nonempty value across the returned rows is eligible.
The verified-sample path still reads just one handle and does not
inspect the date again. This adds no catalog query.

The first non-NULL seek can exclude the observed value while checking
both remaining ranges in ascending order. An unsuitable EXPLAIN
uses the ordinary seek. A read error stops the scan. A smaller group
takes precedence. An empty complement saves one EXPLAIN and one seek
during preview. NULL still has its own probe. The chosen range still
requires its normal date and handle checks, even if the group vanished.
The same in-memory plan can repeat the probe at execution and always
checks successors after a group ends. The hint is absent from JSON,
the plan digest and checkpoints. A resumed scan uses ordinary seeks.
Neither the statement budgets nor the locked row checks change.

## Narrowing a fresh ceiling seek

For a verified ISO preview with one clustered integer handle, a positive
`HighReadTimeout` and `SampleFromHigh`, the optional
`TiDBPreview.HighKeyHint` accepts a canonical decimal handle from a prior
observation. A bound parameter restricts the descending lookup to handles
at least that large. This can reduce distributed task construction on
large tables. A nonempty suffix has the same maximum as the whole table.
The ceiling always comes from the current read, including when a newer
row has appeared. No date predicate is applied to the lookup.

An empty suffix triggers a full lookup under the same high-read deadline
and limiter. A read error, cancellation or inconsistent result stops the
preview. Missing, invalid and inapplicable hints retain the original
lookup. A cold preview still reads the full high-end sample once.
The hint is absent from plans and receipts and never sets a lower bound
on candidate rows. A resumed run retains its original signed ceiling.

## Partitioning the first seek on a fresh multi-group scan

The default is off. With `ProbeHighGroup` and a verified ISO sample, a caller
that already validated a completed run and its confirmed first-group cursor
can set `preview.FirstGroup = oldPlan.FirstGroupHint(cursor)`. The old group
is only a split point. The method returns nil for a single group, a later
group, a group-end cursor, a mismatched digest or unsuitable text. A changed
target, schema fingerprint, index or column discards the hint. Never use it
as a substitute for current metadata, ownership or sample evidence.

The reader checks NULL independently. It probes the whole interval from
the empty string up to, but excluding, the split point. The ordered range
must match EXPLAIN exactly. A newly inserted earlier group wins. If the
interval is empty, the reader probes the hinted group as a candidate and
continues with strict successors. A vanished group may consume an empty
probe and one group slot. It cannot hide a later group or increase the
group limit. The ordinary plan fallback still applies if eligibility fails.
An explanation error, read error or cancellation aborts the probe.

The hint is in memory only. It does not change the plan digest, persisted
cursor, recovery path, timeouts or locked row checks. A new execution on
the original plan repeats discovery. Serialized plans and resumed scans
do not recover this hint.

### Checking for one match near a confirmed date

With `ProbeHighGroup` and the verified `FirstGroup` above, a fresh preview
can opt into `ProbeFirstDate` with a count cap of one. The hint carries
a date if a previous preview scan took at least 250 ms or the previous
run confirmed more than one configured scan page of rows in the first
group. A fast probe near the last receipt can otherwise hide the cost
of scanning a long deleted prefix. A fast preview with at most one
page of confirmed work adds no request. After full group discovery,
the first group must match the hint. The reader checks the
ordinary entry plan and an ordered subset starting inclusively at the
confirmed date. Both use the new high key and exclusive cutoff. One
validated match proves `at_least 1`. The continuation plan still needs
its own check. A clean miss or an unsuitable subset plan requires the
ordinary page. Read errors, deadlines and cancellation stop the preview.
The optional check costs one additional EXPLAIN on a hit and one extra
page read on a miss. It can avoid scanning a long deleted prefix twice.
Execution always searches the full group again, including earlier dates.
No row or date from the probe becomes a checkpoint or a write permit.

For a verified previous plan with exactly one group, use
`preview.FirstGroup = oldPlan.SingleGroupDateHint(cursor)` together with
`ProbeFirstDate`. The same receipt, latency or page-count threshold and
fresh ISO verification requirements apply. This opt-in keeps the ordinary
group discovery queries. It cannot supply a split to a later group.
Only a matching first group may use the inclusive date probe. A newly
inserted earlier group is checked first. A clean miss still needs the full
range. The execution reads from the beginning and validates every row.

If the confirmed cursor is the end of group one, there is no row date.
After authenticating the completed run, plan and receipt, the controller
can instead supply `oldPlan.SingleGroupEndHint(cursor)`. This requires
one group, a one-row lower bound, and more than one page of confirmed
work. On the next calendar day only, a fresh ISO verification, a matching
high group and an ordered complement seek that finds no other group
allow a probe from the old cutoff up to the new cutoff. A hit proves only
existence. A miss requires the full date range, including older inserts.
An error aborts preview. There is no narrow date probe on the same day or after a gap.

### Full-range existence checks after a single group ends

`TiDBPreview.UnorderedSingleGroupCount` is off by default. It requires
`ProbeFirstDate` and `UseRemainingGroupBudget` (count cap one, ten-second
preview). Supply a verified `SingleGroupEndHint` as above. For an unchanged
ISO cutoff only, the high group, physical target, shape, time column and
index must still match. A fresh, ordered complement seek must rule out
other groups. A missing or stale hint retains the normal path.

The complete ordered entry plan is checked first. The preview can then
drop ordering from a single covering `LIMIT 1` read. It keeps the full
group equality, exclusive cutoff and inclusive high key. Two extra
requests check the pinned session's `tidb_distsql_scan_concurrency` and
the exact alternative plan. They share the existing deadline and request
limiter. A value outside 1–15, a slow scan signal, or an ineligible plan
retains the ordered read. A failed settings query, failed EXPLAIN or
interrupted read ends the preview. No session setting changes.

Dropping ordering can use more storage workers and CPU, particularly for
a range with many deleted keys. The ceiling above applies to the session
setting for regular scan workers. The database can schedule additional
small tasks. Check resource headroom before enabling this option.

Only a successful full-range miss can yield an exact zero here. A hit
requires a valid date and handle and an ordered continuation plan. It
proves a lower bound of one. The returned row never becomes a resume
point. Execution starts with the ordinary ordered page, under the same
limits, and revalidates locked rows before deletion.

### One full existence check after a planning timeout

`TiDBPreview.UnorderedFirstRangeCount` is disabled by default. Only set
it after the caller verifies an earlier timeout during planning with no
target writes. The SDK still requires a fresh ISO proof for the physical
table and shape, no extra filters, a single integer handle, count cap one,
`ProbeHighGroup`, `ProbeFirstDate` and `UseRemainingGroupBudget`. A
date-leading index additionally requires `ProbeDateIndex` and
`UseRemainingDateIndexBudget`. A grouped index requires fresh proof of
a single group. A date subset, a continuation or a partial result cannot
select the alternative read.

`UnorderedGroupSetCount` is a second, independent opt-in requiring
`UnorderedFirstRangeCount`. It applies only to TiDB 7.1.5 and 8.5.2.
With a simple high group and no first-group hint, descending ordered
index seeks enumerate the current group keys. Each seek has a strictly
smaller upper bound. A nullable key also requires an empty NULL seek.
Only a final empty interval and presence of the high group establish
coverage. Invalid or incomplete discovery never supplies a partial list.
One group uses the single-range path. For two through eight groups the
SDK verifies each ordered entry plan and the exact list of disjoint
index ranges for a single covering `IN (...) LIMIT 1` read. The original
index, strict date cutoff and inclusive handle ceiling remain in force.

Both options share the regular ten-second preview budget, request
limiter, pressure checks and existing 1–15 scan concurrency guard. A
plan mismatch or pressure signal keeps ordered queries. Errors and
cancellation do not authorize an empty result. A hit must validate the
group, date, handle and ordered continuation plan. It never selects the
execution start position. The executor rediscovers groups in order,
reads from the beginning and revalidates locked rows. Neither option
changes session settings, DML, checkpoints or recovery rules.

Removing an ordering constraint can increase CPU even on a miss.
Benchmark full misses and early hits separately. Include discovery,
EXPLAIN, the concurrency query and storage CPU in deployment decisions.

### Previewing a date-leading index

For an admitted date-leading index, set `AllowDateIndex`, `ProbeHighGroup`,
`ProbeFirstDate` and `ProbeDateIndex` together with the explicit
`FirstGroupReadTimeout` described below. This gives the first nonlocking
date page the same bounded read budget as the first grouped page.
The default date-leading SQL hint is still three seconds.

With a verified ISO sample, set `preview.FirstGroup = oldPlan.DateIndexHint(cursor)`
only after verifying the prior plan, binding and receipt. The prior plan must
have used a single date range and either spent at least 250 ms on a scan
request or confirmed more than one page. The hint applies only to an
existence check with a count cap of one. A change in table identity, shape
or index discards it. The full entry plan is checked first. A matching
subset can prove a positive lower bound. A miss requires the full page
and an error stops the preview. The execution still starts from the
earliest eligible date, including any late inserts. The comparison remains
inclusive at equal dates. Neither the probe nor the read budget survives
serialization.

For an index led by the date, `TiDBRequest.UseProbedDateIndexReadTimeout`
opts into a single twelve-second nonlocking full read after a successful
fresh probe. It requires `UseContinuedDateIndexReadTimeout` and all its
fresh-plan checks, including a one-row lower bound. The allowance is
consumed on the first attempt, even on a short parent deadline. A clean
miss, an ordinary count, a serialized plan or a resume cannot use it.
Row locks, writes, receipts and the overall run deadline are unchanged.

For the same date-leading subset hit, opt in separately with
`TiDBRequest.UseExtendedDateIndexReadTimeout` and a verified
`TiDBPreview.UseRemainingDateIndexBudget` preview. With sufficient
lease and parent headroom the first ordered read may use fourteen
seconds when two preview seconds remain, or eighteen seconds when six
remain. The combined deadline is still twelve seconds after the
original ten-second preview deadline. A grouped-index option alone
does not enable this. The full read starts at the beginning, including
rows before the probe. No extra attempts are made.

## Offline regression

Run `go test -race -count=1 ./periodic -run '^TestTiDB'` and `go vet ./periodic`. Tests use scripted connectors by default. To include an isolated local instance, set `GOC_TEST_TIDB_BINARY` to the absolute path of a local `tidb-server` executable. The local tests launch disposable unistore instances on loopback with private sockets and temporary data directories. They exercise real EXPLAIN plans, deep-page EXPLAIN ANALYZE, NULL handling, escaped and multibyte bounds, a serialized maximum-handle checkpoint resumed on a fresh connection, a 58,500-row sparse fixture and a Beijing day boundary. The stop test also opens an ephemeral loopback status port for the cluster views. It requires an active result while the writer is connected and a clean stop proof after disconnect with the default driver settings. Validate catalog visibility, optimizer output and distributed stop evidence separately on supported deployment versions before enabling a route.

### Reusing an ISO sample across fresh plans

`PlanWithPreview` accepts an optional controller verifier. For example, use
the following settings on new plans with an approved high-end scan.

```go
engine := periodic.TiDBEngine{CompactChecks: true}
spec.TiDBScan.SampleFromHigh = true
spec.TiDBScan.GroupReadTimeout = 5 * time.Second // per seek, requires a group index
spec.TiDBScan.ProbeTimeout = 5 * time.Second
plan, err := engine.PlanWithPreview(ctx, conn, spec,
    periodic.CountRequest{Cap: 1, Timeout: 10 * time.Second},
    periodic.TiDBPreview{
        PrefixRows: 256,
        HighReadTimeout: 8 * time.Second,
        GroupDiscoveryTimeout: 10 * time.Second,
        VerifyISO: verifySample,
    })
```

The controller supplies `verifySample(context.Context, periodic.TiDBISOCheck)
(bool, error)`. Bind a successful inspection to the task, approved route,
physical table ID, schema and table, complete schema fingerprint, retention
column and rule, and filters. Compare the freshly observed fields against
that binding. The shape hash covers plan columns only. Connection ID
identifies the current observation. The controller must enforce its own
approval, schema and task boundaries. A moving daily cutoff, schedule or
throughput change alone does not invalidate the sample. Return false on a
miss and an error on an unreadable or conflicting proof. Only store new
evidence after successful validation. Keep it separate from writer and
receipt state. Never derive a hit from a user flag or from an empty count.

A verified hit skips only the eight-row format sample. The high key,
bounded count and group discovery are rebuilt for each fresh plan. A miss
with a positive high-read budget and a high-end single integer scan reads
the top eight handles and their dates in one query, including a NULL date
on the highest handle. Other misses retain the normal sampling order.
With `VerifyISO`, the optional synchronous `AfterISOSample` hook can
record a successful miss-path inspection before counting or group discovery.
It runs after the sample has been consumed and closed, including the empty
case. A hit skips the hook. Bind the record to the verified identity and
policy, check the current schema and ownership again, and return an error
on any uncertainty. The hook receives the enclosing preview context.
A later error still invalidates the entire plan. Only the sample evidence
can be reused. Never treat it as a high key, candidate count or write permit.

The preview includes any verifier work in its original deadline. Use
whole milliseconds up to eight seconds for the ceiling and five seconds
for each group seek. The enclosing probe, statement and run deadlines
still apply. The group setting is part of new plan digests. Resume with
the original plan and upgrade readers first.

`CompactChecks` combines session and memory-policy checks and shares the
physical ID and handle kind within one validation on one connection.
No observation carries over to another validation. Each write still
requires the locked date checks, metadata checks and controller fences.
The zero values preserve the existing query paths and encoding.

### Initial date pages and graceful shutdown

A new grouped plan with `GroupDatePrefix` can set
`spec.TiDBScan.FirstPageReadTimeout = 5 * time.Second`. Each group starts
with a nonlocking date page that may scan an empty historical range.
Use a positive whole number of milliseconds up to five seconds. Zero
preserves the original encoding, three-second SQL hint and caller budget.
The preview deadline still bounds the entire plan. During execution the
shorter statement limit wins. Continuations, EXPLAIN budgets, row locks and DELETE keep their previous
limits. A date-leading scan needs the separate opt-in described above. Keep a serialized
plan unchanged when resuming it.

For an expensive first group, a caller that configured a five-second
`FirstPageReadTimeout` can explicitly set
`TiDBPreview.FirstGroupReadTimeout` to a whole number of milliseconds
above five seconds and up to eight seconds. The total preview deadline
still applies. This option covers only the first nonlocking page of
group one or the single date range with `ProbeDateIndex` enabled.
To give the initial full read the same allowance during
execution, supply the original in-memory plan, a five-second statement
limit and `TiDBRequest.UseFreshGroupReadTimeout`. Execution with a shorter
limit, a serialized plan or a checkpoint keeps the ordinary limits.
The run deadline, window, cancellation, row locks, write and receipt
budgets remain in force. All new options default to off.

A full page can spend most of its time scanning deleted versions even
when no eligible row remains. For a fresh one-row preview with successful
ISO evidence reuse, `TiDBPreview.UseRemainingGroupBudget` can use the
remaining count time for this one ordered read. It requires
`ExtendFirstGroupSeek`, an eight-second `FirstGroupReadTimeout` and
ten seconds each for `GroupDiscoveryTimeout` and `CountRequest.Timeout`.
Only the first full group/date page can use the extra time. Its SQL hint
is set when building the page and its context shares the original
deadline, including time already spent on discovery, EXPLAIN, pacing
and any narrow date probe. The feature adds no requests or retries.

For a date-leading index, set `TiDBPreview.UseRemainingDateIndexBudget`
in addition to `ProbeDateIndex` and `UseRemainingGroupBudget`. This
separate option covers the first full ordered existence check under
the same verified preview conditions. A clean subset miss still requires
that full read. Neither a timeout nor an invalid range proves an empty
table. Cold samples, narrow probes and subsequent pages keep their limits.

### Strict successors after empty groups

With a fresh grouped date plan, `TiDBRequest.UseSuccessorReadBudget`
can share three additional seconds across nonlocking strict successor
lookups. It requires `UseFreshGroupReadTimeout` and
`UseContinuedGroupReadTimeout`, a fresh eight-second preview, a
one-row lower bound, and five-second group, first-page and statement
budgets. The feature is off by default. A restored plan, a resumed run,
a date-leading index or a shorter statement budget cannot opt in.

Only consecutive acknowledged group ends with zero confirmed rows
qualify. The preview group count caps the eligible ordinals, never the
scan. These lookups normally cover the full strict range in order. Any time
over five seconds, including pacing and EXPLAIN, is charged against the
shared allowance. Only whole seconds can extend a query. No lookup
gets more than eight seconds, or an extension beyond the run deadline.
This option alone does not retry or skip a group, change a cursor, or extend
the time allowed for a page, EXPLAIN, locking read, write or receipt.

A controller can also set `TiDBRequest.UseSuccessorSplits` to use
fresh boundaries after a positive `ProbeLaterGroup` preview. This
requires the strict successor budget and a complete, ascending list
of simple group names from this in-memory plan. The names never
enter a serialized plan or cursor. Only the observed predecessor with
the same ordinal and a durable zero-row prefix can use a split.

An ordered seek first checks the open interval between the current
group and the suggested next group. An intervening value wins.
Otherwise read the full page at the split, including its original
date and handle bounds. A vanished split can consume an empty
acknowledgement. Subsequent seeks still cover newly appearing groups.
Only an unsuitable EXPLAIN before a read can fall back to an ordinary
seek. A read error, unexpected result or missing acknowledgement ends
the attempt. The group cap, shared time allowance and write checks
stay unchanged. The option defaults to off.

With `UseSuccessorSplits` enabled, `TiDBRequest.ShareSuccessorPageBudget`
can spend the remaining whole seconds of that same allowance on one
ordered read. The fresh preview must have found an eligible row in this
later group. Execution must reach the same group at the same ordinal
through matching strict seeks and acknowledged empty groups. The page
starts at the beginning of the group with its original cutoff and high
key. Pacing and plan checks count against the page deadline. Each
EXPLAIN retains its own five-second ceiling.

This option defaults to off. It adds no queries or retries. A changed
boundary, a positive receipt, a released batch, a short deadline or a
restored plan cannot extend the page. Continuations, locking reads,
deletes and receipts keep their existing limits. No page can take
more than eight seconds from this allowance.

A successful date probe or successor probe leaves the cost of reading
the whole first group unknown. A controller with enough lease headroom may set
`TiDBRequest.UseProbedGroupReadTimeout` together with
`UseFreshGroupReadTimeout`. This allows at most twelve seconds on one
nonlocking SELECT, starting at the beginning of the matching group. It
requires an eight-second preview setting, a verified in-memory first-group
hint, a successful subset hit with a count cap of one, the first batch
with no confirmed rows, and at least twelve seconds left on the read
context. An earlier group, a probe miss, a date-only index, a checkpoint
or a repeated read after a lock conflict cannot use the allowance.
The option adds no queries or retries. It does not extend the preview,
EXPLAIN, lock, write, acknowledgement or run deadlines. Cancellation and
the normal guard checks still apply. A timed-out read ends the attempt.

With sufficient lease headroom, a controller can additionally enable
`TiDBRequest.ShareGroupPreviewBudget` and `UseContinuedGroupReadTimeout`.
The same single ordered group read may use fourteen seconds if the
original verified `UseRemainingGroupBudget` preview has at least two
seconds left and the run allows it. This extended read also ends no
later than twelve seconds after the original preview deadline. Planning,
admission and pacing consume that time. The deadline is private to the
in-memory plan. A date-leading index requires its own opt-in described
above. The budget-sharing options default to off.

`TiDBRequest.UseExtendedGroupReadTimeout` is also off by default. It
requires the same verified group hit and `ShareGroupPreviewBudget`.
When at least six seconds of the preview and eighteen seconds of the
read context remain, the one ordered nonlocking read can use up to
eighteen seconds. With less headroom the existing fourteen- or
twelve-second rules still apply. The joint deadline remains twelve
seconds after the original preview deadline. Reserve sufficient lease
headroom before enabling this option. It adds no query, retry or time
to the locked read, DELETE or COMMIT.

For a grouped date prefix, `TiDBPlan.ProgressGroupHint` can retain a split
after more than one page of confirmed work. Supply a verified plan and
cursor from a completed run. The end of group one supplies its own split.
For a later group, also pass the first-group hint from the preceding
verified run on the same target, shape and index. Verify both bindings
and receipts before use. A mismatch yields no hint. Pass the result as
`TiDBPreview.FirstGroup`. It carries no date or continuation position.
Discovery checks NULL, every earlier value, the split and its successors,
including when the old group disappeared.

For consecutive later positions, call `TiDBPlan.GroupProgress` on each
verified completed plan and receipt. An end of the first group provides
a split through `FirstGroupHint(nil)`. A later position needs the preceding
split. Start with a verified first-group row or end and apply each
position's `FirstGroupHint` in chronological order. Bound any history
lookup. Discard the chain on a missing or incompatible link. These
in-memory values cannot be restored from JSON.

With `TiDBPreview.ProbeProgress`, a matching progress split and a count
cap of one, an ordered successor seek can select the clustered handle
alongside the group and date. A valid date before the current cutoff
and a handle within the fresh ceiling can prove a lower bound of one.
Discovery still checks the full group limit, page plans through the
matching group and a real continuation plan. Without a qualifying
row the ordinary count is required. A failed read ends the attempt.
The option is off by default and requires `ExtendFirstGroupSeek` and
an eight-second `FirstGroupReadTimeout`. Execution always starts at
the beginning, including earlier groups and rows inserted after preview.
The separate opt-in for one twelve-second read still requires the same
first group and fresh run. No observed row is passed to the writer.

For a slow first successor lookup, `TiDBPreview.ExtendProgressSeek` lets
the ordered seek immediately after a verified first-group split share the
eight-second read limit. This option defaults to false and requires
`ProbeProgress`. It applies only to the group, date and handle projection.
A missing or changed split, an earlier group, an unsuitable plan and
later successors get no extra time. The SQL hint and client limit change
together. Earlier caller, count and discovery deadlines still apply.
No request is added or retried. Execution and resume are unchanged.

Separately, `TiDBPreview.UseProgressTailBudget` lets a later ordered
group/date seek use up to eight seconds of the **remaining** discovery
time. This requires `ExtendProgressSeek`, `UseRemainingGroupBudget`,
successful ISO verification and a fresh eligible successor inside the
high key. The SQL hint rounds the available time down to 100 ms steps
when extending a seek. The enclosing ten-second preview limit still
applies to all requests together. Each remaining group must be visited
and the group cap checked before accepting the one-row lower bound.
Without a hit, normal discovery limits still apply.

With `TiDBPreview.ReverseProgressTail`, the same verified preview can
check the remaining groups from the high end of the index. This avoids
walking the oldest entries of every group when only the group count
is needed. It is off by default and requires `UseProgressTailBudget`.

A fresh qualifying successor or a hit in the first group's date subset
is required. For a matching multi-group first-row hint the subset probe
moves before tail discovery. A miss still requires normal ascending
discovery and an unrestricted first page. Historical positions alone
never prove existence or emptiness.

After a hit, each descending seek checks the open interval strictly
above the hit and below the previous maximum. A final empty interval
is required. Every group counts against the same cap. An unsuitable
first reverse EXPLAIN leaves discovery in ascending order. A read error,
a changed reverse plan after a read, or an out-of-order result stops
the preview. The same limiter, outer deadlines, first-page checks and
continuation check still apply. Execution always re-reads candidates in
ascending order and validates their dates under lock.

When several older groups have long deleted prefixes, a preview may
time out before finding a successor. `TiDBPreview.ProbeLaterGroup` is
off by default and requires `ReverseProgressTail`. It uses only a
verified later name alongside the matching first split. A receipt at
the first or second group keeps the normal path without an extra
lookup. No date, row handle or ordinal is carried over. NULL and
earlier groups still win.

After matching the first split, check every remaining group from the
high end, including the final empty interval, under the same cap and
discovery deadline. Reconstruct their ascending order from these fresh
reads. If the later name is still present, try one bounded, nonlocking
read of the latest date below the current cutoff in that group. Check
the current ceiling **after** limiting to one row to keep the inner
range ordered. A newer handle is a miss. Only an exact descending
index range without a sort can be used for the probe.

A valid hit proves only a lower bound of one. Check the ordinary page
plans through the hit and a real continuation. An absent group, a miss
or an unsuitable date probe plan requires the ordinary count across the
freshly discovered groups. A read error stops the preview. On a hit the
additional cost is one EXPLAIN and one SELECT in place of relying on a
projected successor. Execution still starts at the beginning.

`TiDBRequest.UseContinuedGroupReadTimeout` lets nonlocking continuation
pages of a fresh grouped date scan use a five-second SQL hint within
the existing five-second statement limit. It requires
`UseFreshGroupReadTimeout`, an in-memory eight-second first-group preview,
five-second `GroupReadTimeout` and `FirstPageReadTimeout`, a positive
count capped at one, and a fresh first batch without a checkpoint or
confirmed rows. The default SQL hint remains three seconds. A shorter
parent deadline wins. Interrupted reads stop without retry. The option
changes no predicates, pacing, exclusions, row locks or write budgets.

A date-leading index requires its own opt-in,
`TiDBRequest.UseContinuedDateIndexReadTimeout`, under the same limits.
Both the fresh preview and the structural recheck must use the
date-leading index. Neither option modifies the first page or enables
the other. A checkpoint retains the original continuation policy.

A controller supplying `ReadSelectContext() context.Context` can also
implement `TiDBReadDrainCause() error`. Return a stable, distinct comparable
shutdown sentinel and use it as the exact cancellation cause of the read
signal. Keep the parent cancelable for a hard stop. On this signal, an
automatic TiDB read already in the driver has up to one second to return
within the existing deadlines. Its result cannot advance the cursor or
start another batch. A joined error or a different cancellation has no
grace period. A useful session still requires the normal release checks.
A drain signal alone provides no evidence of a stopped writer or a commit.
