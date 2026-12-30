# Controlled DELETE SDK

`NewControlledExecutor(ctx, conn, config, hooks)` is an opt-in API for embedding
applications which own approval, scheduling, credentials and database sessions.
It does not use the ordinary executor's connection discovery, retry, strategy
selection, progress goroutines or logging.

## Caller responsibilities

- Supply one dedicated `*sql.Conn` with its default schema selected and session
  time zone explicitly set to `+00:00`. Keep a table advisory lock on this same
  physical connection until execution has stopped. Do not concurrently use it.
- Construction reads `information_schema` and rejects anything other than an
  InnoDB table whose only primary key is the integer column `id` and whose
  cutoff column is `datetime` or `timestamp`. The caller still owns the advisory
  lock, approval and any access plan. The API does not certify those.
- Perform bounded read-only prechecks separately. This API has no dry-run mode;
  calling `Run` is an actual DELETE operation. Ordinary executor dry-run behavior
  is a separate contract and must not replace an application precheck.
- Construct the typed plan from approved fields. Identifiers are restricted to
  ASCII identifiers of at most 64 characters. The cutoff must be a nonzero,
  whole-second UTC timestamp; batch size is 1–1000, total rows 1–1000000, rate
  1–10000 rows/sec, duration at most one hour, statement timeout at most five
  seconds. The time column cannot be `id`. The cutoff comparison is strict:
  `TimeColumn < CutoffUTC`. Rows equal to that UTC second are kept.

## Execution contract

An optional synchronous `BeforeBatch` hook runs after selecting each nonempty
chunk, using the overall run context for audit preparation and metadata waits.
Preparation failure or cancellation stops before the write guard. It grants no
authority to write: the required `BeforeStatement` still runs afterward, sharing
one statement deadline with the DELETE. Callers must revalidate current approval
and lease there; a slow preparation must never supply a cached authorization.
Omitting `BeforeBatch` preserves the existing execution sequence.

The executor selects an ascending primary-key chunk on the borrowed connection,
closes the rows, synchronously calls `BeforeStatement`, and executes one
transaction with one DELETE restricted to those ids and the same cutoff. Values
and limits are bound parameters. The cutoff is bound as a UTC datetime literal
so the driver location cannot move the comparison onto another wall clock.
Both the candidate read and the DELETE use that exclusive `<` bound.
Each statement's limit is the smaller of batch size and remaining row budget.
Signed BIGINT and unsigned BIGINT ids are
supported. Candidate and affected-row streams are validated.

After a successful COMMIT, the cumulative committed count is updated before
calling `AfterCommit` synchronously. An error in either hook stops the run; a
receipt error does not undo the committed count and stays `failed`, because
that batch is already committed. A guard error that is the statement context's
cancel or deadline is `canceled` or `timeout`, not `guard_denied`. The DELETE
is committed only when the affected-row count equals
the selected id count. A smaller count is rolled back and the run stops as
`failed` without moving the keyset cursor. Limits are enforced before
DML, not by treating a post-commit counter as a hard budget. When committed
rows reach that budget, Run returns `budget_reached` and a nil error without
waiting out the rate limit. Between batches, pacing spaces batch starts by
`affected rows / RowsPerSec`. Candidate selection, hooks and transaction time
count toward that interval. A three-row batch at ten rows per second that
takes 200 ms waits about 100 ms after its receipt. If the work fills the
interval, the next batch can start immediately. Canceling the run or calling
`Stop()` interrupts a pending wait. The caller must independently renew and
check its execution lease during waits and queries. Hooks should finish
within their supplied context; approval checks happen at the statement boundary
and cannot revoke a transaction already committed.

No DML, COMMIT or ROLLBACK is automatically retried. Errors expose a fixed phase
and reason without raw driver errors, SQL, bound values or connection material.
A statement-context deadline or cancel, including one returned by the guard
hook, is `timeout` or `canceled`. `sql.ErrTxDone` from a DELETE ROLLBACK means the
transaction was already finished by a rollback, so it is not `outcome_unknown`.
An unconfirmed COMMIT, a ROLLBACK that itself fails, and unexpected panics carry
`OutcomeUnknown`. `CommittedRows` is the acknowledged count, not proof that an
unknown transaction had no effect.

`Run` returns `exhausted`, `budget_reached`, `guard_denied`, `canceled`, `timeout`,
`failed` or `outcome_unknown`. Budget exhaustion is not proof that no matching
rows remain. Each executor can run only once. Construct a new one for each run.

## Replication lag guard

Install `oak.BeforeBatchGuard` only in `ControlledHooks.BeforeBatch`. A replica
can take several samples to recover. `BeforeBatch` uses the run deadline for
that wait. Keep approval and lease checks in `BeforeStatement`, which shares
the DELETE's short deadline. If there is already a preparation hook, call both
hooks in sequence and propagate the first error.

Pass `replication.NewProber` a caller-owned `DialFunc`. It must honor its
context and return a dedicated `*sql.Conn` for the requested endpoint. The
prober releases each borrowed replica connection after probing. The caller
owns the connection pools, credentials and driver logging policy. Use a
silent or redacting driver logger and give endpoints public aliases that are
safe to include in metrics. If `Config.Discover` is enabled, supply a separate
primary connection for discovery. The caller retains ownership of that
connection. The prober refreshes the replica list on each probe.

The default source reads replication status. A stopped thread, missing or
NULL lag, failed probe, or too few healthy replicas closes the gate. By
default all channels are checked and the largest lag is used. Set
`Config.Channel` to check only the named channel. For `SourceHeartbeat`,
use a pt-heartbeat table with the `ts` and `server_id` columns and run
pt-heartbeat with `--utc`. Configure `HeartbeatTable` with its SQL identifier.
For each selected channel the prober binds its `Source_Server_Id` or
`Master_Server_Id` as the heartbeat row's `server_id`.

A sample at or above `MaxLag` pauses execution. The gate resumes when a
fresh, healthy sample is at or below `ResumeLag`. Expired or future-dated
samples are unavailable. `OnUnavailable` chooses whether to wait for a new
sample or yield the run. `MaxWait` limits cumulative gate waiting across all
batches in one run. Time spent doing batch work is excluded. Construct a new
guard for each run. When it yields, `Run` reports `guard_denied` in the
`prepare` phase and `errors.Is(err, replication.ErrLagYield)` is true.

## Stop and resource ownership

`Stop()` requests cancellation. `Wait(ctx)` waits until the synchronous Run has
returned, including synchronous hooks. If a dependency ignores cancellation,
Wait can time out; this must not be reported as a completed stop. No background
producer or writer is created by this API.

The executor never closes the caller's connection or pool and never reconnects.
After local completion the caller must close/discard the physical writing
connection and verify server-side termination where required. Local Run/Wait
completion does not prove server termination after a transport failure. Retain
active ownership and block recovery when this proof is unavailable.

## Deterministic verification

`go test -race . -run TestControlled -count=1` uses a synthetic database/sql
driver; it opens no network connections. It covers strict remaining budgets,
numeric keyset cursors, exclusive cutoff literals under a non-UTC driver
location, InnoDB integer-primary-key admission, partial-delete rollback,
statement timeout versus guard denial, confirmed rollback versus unknown commit,
bound SQL, signed/unsigned ids, synchronous guard/receipt errors, replay
rejection, Stop/Wait and sanitized panic handling. Real MySQL acceptance is separate.

### MySQL 周期清理的有界扫描

调用方在已获批准的 `periodic.MySQLPrimary` 任务上显式设置 `Spec.BoundedScan = true`，用 `PrimaryEngine.PlanForScan` 得到计划。若还需要有上限的候选计数，可改用 `PrimaryEngine.Plan`。执行时使用同一份计划和摘要调用 `NewPacedRun`，设置扫描行数、时长和速率，以及独立的删除预算。未开启该选项的任务保留原有整型 `id` 扫描和游标格式。

- 目标需有单列主键。支持整数、最多 512 字节的 `CHAR`、`VARCHAR`、`BINARY` 或 `VARBINARY`。字符列限 ASCII、UTF-8 系列字符集。
- 对非空日期时间列，优先使用完整、可见、升序的 BTREE 二级索引。时间列前允许 1 至 3 个非空且可编码的前缀列，后面可显式带主键。所有过滤列都需被覆盖。多个索引符合时，先选前缀列较少的，再按索引名排序。其余情况按主键分页。通过 `Plan.Index` 和 `Plan.ScanOrder` 查看实际选择。
- 例如 `(tenant_id, created_at)` 的 InnoDB 叶子含隐式主键 `id`，按 `(tenant_id, created_at, id)` 升序读取，不要求指定租户。时间和附加条件在页内判断，未命中也计入扫描量。一个周期可能读完整个索引。每页检查执行计划，遇到无法保证有界读取的计划时停止。
- 每轮固定含端点的高水位，续扫从上次位置之后开始，比较由 MySQL 按列排序规则执行。扫描期间插到已扫范围内或移入这一范围的记录留待下一轮检查。删除按主键再次校验清理条件，`RequireFullBatch` 开启时，数量不符会回滚本批。
- `mysql.bounded.v1` 的 `High` 和 `After` 是不透明字符串。应在受信任的存储中原样保存完整游标和回执，避免写进日志。用 `ValidBoundedPosition` 检测损坏，恢复时仍需核对运行标识、计划和提交结果。禁止导入数字游标、在同一轮切换索引，或自动重放结果未知的批次。

### OceanBase 写入前的身份校验

`OBResult.StructureStage` 区分首次路由读取失败（`ob_route_read`）、后端与会话不一致（`ob_backend_mismatch`）、代理变化（`ob_proxy_changed`）、直连后端变化（`ob_backend_changed`）、同一轮并发写入复用后端（`ob_backend_duplicate`）以及登记后事务路由读取失败或变化（`ob_tx_route_read`、`ob_tx_route_changed`）。旧版的 `ob_writer_mismatch` 仍可能出现在历史记录中。路由读取仅保留驱动错误编号。以上失败均拒绝本批写入，不能据此判断其他批次是否提交。

事务内驱动查询发生 panic 时，取消事务上下文，禁止在异常展开期间同步回滚。初始化不出具已关闭证明，批次阶段保留未决预留并冻结。正常失败仍须确认回滚，回滚 panic 视为结果未知。调用方应在驱动接口内拦截 panic 并隔离受损连接，不能仅凭上下文取消认定连接已停止。

调用方通过可选方法 `OBEngine.VerifiesProxyDeleteRoute() bool` 检测代理 DELETE 失败后的事务复核能力。保留原有 OBAPI 接口。方法缺失或返回 false 时，调用方不能据此自动核销代理失败批次。多个分区的结果均未知时，保留首个未知结果的 Last 和 Phase，后续路由失败通过 PeerFailureBatch、PeerFailureStage 和匹配的 StructureErrorNumber 报告。

代理写入尝试结束后，即使 DELETE 报错、受影响行数读取失败或与预期不符，也须在原语句时限内复核后端、代理会话和原事务绑定。复核失败时记录 ob_tx_commit_route，尝试回滚，批次结果保持 Unknown，整轮 Frozen。即使回滚返回成功也须保留该批预留并人工核对。并发批次按发放顺序核账，较早已确认的提交保留原水位，缺口之后的提交只登记延迟回执，禁止重放 DELETE。

对于从第 1 批开始的新运行，调用方应等待 Run 和 Wait 结束，核对 NextNumber、Pending、Dispositions、回执和持久化登记。仅当唯一分配的首批在登记前拒绝、无写入、无回滚异常、无未决结果且所有连接已安全关闭时，才可据此结束本轮失败。不得将该判据用于接管旧运行。

初始化时，`OBEngine.InitializationIdentityFailure(err)` 仅用于解释 Acquire 或 NewRun 返回的错误，返回安全阶段、驱动编号及身份拒绝是否已确认。路由探测回滚异常必须保留 ErrRollback，取消、超时和结果未知均不能作为已确认的拒绝。调用方还须独立验证本次为新运行、未调用 Run、未登记批次、无提交或待核结果、连接已安全关闭。已成功 Acquire 后由调用方拒绝登记路由的情形由调用方单独判断。旧版 SDK 缺少该方法时，初始化失败保持待核对。
