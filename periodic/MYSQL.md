# MySQL 时间索引执行器联调

使用 `github.com/SisyphusSQ/go-oak-chunk/v3/periodic` 中的 `periodic.MySQLEngine{}`。入口方法与包级 NewRun 相互独立。

## 最短调用路径

1. 调用方从授权配置取得可信实例 UUID、资源标识、库表和固定 UTC 整秒截止。Plan 借用只读连接。持久化 Plan，核对策略、上限和采样结果，审批后才将 Plan.Digest 绑定到本次 run。不能在执行时临时把收到的任意摘要当作批准值。
2. 独占一条已选库、无活动事务、没有临时表遮蔽、autocommit=1、时区符合[计划规则](README.md#执行时区)的写连接。调用 Acquire 并持久化返回的完整 Session（含物理 TableID、AccountDigest、ConnectionID 和 LockName）。已有同连接目标锁时不要递归加锁，可传已核实的同结构 Session，由 NewRun 再查锁。
3. 按以下示例创建单次 Runner。准备和延迟检查都在目标事务外。BeforeStatement 在目标事务内锁定候选后调用一次，调用方在元库复核审批、租约、门禁样本时效、余额与证据，完成登记和授权。仅在事务明确成功时返回 `periodic.StatementPermit{Batch: b.ControlledBatch, Registered: true, Authorized: true}, nil`。不在目标事务内重采样。回调不能复用写连接。
4. 调用 `result, err := runner.Run(ctx)`。即使 err 非空也检查 Effect、Ack、LastReceipt 和 DurableCursor。先记录异常、确认事务已经结束，再用独立的收尾上下文调用 Release。未知提交、锁操作不明或 ErrRollback 时隔离物理连接并对账，不能简单将连接放回池中。

```go
package adapter

import (
    "context"
    "database/sql"
    "time"

    oak "github.com/SisyphusSQ/go-oak-chunk/v3"
    "github.com/SisyphusSQ/go-oak-chunk/v3/periodic"
)

type Controller interface {
    Prepare(context.Context, periodic.Batch) error
    FenceAndRegister(context.Context, periodic.Batch) (periodic.StatementPermit, error)
    PersistAtomically(context.Context, periodic.Receipt) error
}

func Preview(ctx context.Context, read *sql.Conn, t periodic.Target, cutoff time.Time) (periodic.Plan, error) {
    return (periodic.MySQLEngine{}).Plan(ctx, read, periodic.Spec{
        Strategy: periodic.MySQLTime, Target: t, TimeColumn: "created_at",
        CutoffUTC: cutoff, RequireFullBatch: true,
        Filters: []periodic.Filter{{Field: "tenant_id", Op: "=", ValueType: "integer", Values: []string{"42"}}},
    }, periodic.CountRequest{Cap: 10000, Timeout: 3*time.Second})
}

func PrepareWriter(ctx context.Context, writer *sql.Conn, approved periodic.Plan, lockName string) (periodic.Session, error) {
    return (periodic.MySQLEngine{}).Acquire(ctx, writer, approved.Spec.Target, lockName)
}

// Call after persisting the session, validating policy and reserving allowance.
// req.Binding includes TaskID, RunID, UnitID, Epoch and ApprovedDigest.
func Open(ctx context.Context, writer *sql.Conn, req periodic.MySQLRequest, c Controller,
    lag func(context.Context, oak.ControlledBatch) error) (periodic.Runner, error) {
    return (periodic.MySQLEngine{}).NewRun(ctx, writer, req, periodic.MySQLHooks{
        LagGuard: lag, BeforeBatch: c.Prepare,
        BeforeStatement: c.FenceAndRegister, AfterCommit: c.PersistAtomically,
    })
}

func Observe(ctx context.Context, observer *sql.Conn, old periodic.Prior) (periodic.Proof, error) {
    return (periodic.MySQLEngine{}).VerifyStopped(ctx, observer, old)
}
```

## 请求和水位

|MySQLRequest 字段|填值与拒绝条件|
|---|---|
|Plan、Writer|使用预检和持锁所得值。首次预检可省略 Target.TableID、AccountDigest。执行时必须一致。Plan.Count 为 exact 或 at_least；计数失败返回 unavailable 和错误，摘要清空。采样不参与计划摘要。|
|Binding|任务、运行、单元标识不能为空，Epoch 正数。ApprovedDigest 必须与复核计划一致。调用方校验审批版本及额度，保存 EvidenceRef 对应的证明。|
|Lag|复用 [原门禁约束](README.md)。有副本时 required，每个非空候选批一次 LagGuard，可传每个 run 新建的 oak.BeforeBatchGuard。confirmed_empty 必须明确允许、清单查询成功且确认为空，LagGuard 留空。三项业务回调始终必填。|
|Window|普通模式用 Window{Unlimited:true}，起止均为零。窗口模式提供 UTC [Start,End)，在执行端和 DELETE 的 UTC_TIMESTAMP(6) 谓词双重检查。已发出的提交可能晚于窗口返回。|
|Remaining|例：Limits{BatchSize:100, RowsPerSec:500, Rows:&rows, Duration:&remaining, Statement:3*time.Second, Receipt:2*time.Second}。Rows 和 Duration 为扣除已确认和预留之后的剩余额度，指针为零值表示耗尽，nil 仅用于已获不限授权。批量 1..5000、速率 1..10000、有限行数最多 100 万、有限时长最多 1 小时、Statement 正值且不超过 5 秒，Receipt 必须正值。普通模式由调用方继续执行其更小的批量与授权上限。|
|NextNumber、Confirmed、Resume|首次为 1、0、nil。AfterCommit 在一个元库事务内持久化回执、审计、额度和 Receipt.Batch.Next。续跑用已确认游标 c、c.Number+1、c.Confirmed，保留原 RunID、Digest、截止和未消化的限速等待，重新核定 epoch。不能从候选 Batch.Next 或未确认回执续跑。|

## 故障判定与能力边界

- 目标版本准入覆盖 MySQL 5.6.x、5.7.x、8.0.x 的非分区 InnoDB 基表，时间索引策略支持 1 至 8 列非空、非生成的主键。整型可含无符号类型，char/varchar（utf8mb4、utf8、utf8mb3、ascii）和 binary/varbinary 每列最多 512 字节，合计最多 2048 字节。非 Unix 时间列 datetime/timestamp/date 可参与复合主键。主键扫描仍仅接受单列整型 id。
- 时间索引和主键扫描在 MySQL 5.6/5.7 使用 `INNODB_SYS_TABLES` 核对物理表，检查六列索引元数据。外键目录查询产生警告时拒绝执行。5.6 的写连接须独占，持锁期间不能再申请其他命名锁。
- 时间索引计划允许 CHAR、VARCHAR、VARBINARY 的合法空串，游标用非 nil 的零长度字节切片表示，序列化为 Base64 空串。SQL NULL、缺失分量及整型空串仍拒绝。固定长度 BINARY 必须保留填充后的全部字节。
- 复合键游标保存 PRIMARY 顺序的全部列。续读按时间和去除时间列、等值前缀列后的剩余主键排序，显式索引后缀须依次匹配该序列的开头。按完整主键元组加锁、删除，每批主键参数最多 40000 个。使用可见完整升序 BTREE，时间列前缀须由非空等值固定，能按时间和 PK 顺序推进。拒绝破坏排序的中间列、filesort、临时表、不可证实的访问路径。每次按 (time, PK) 续读，同时间行按原列排序规则处理。
- 依赖可见的 InnoDB 物理表目录、全局 SELECT 和目标 TRIGGER 权限证据，拒绝部分撤销、删除触发器或可能产生副作用的入站外键。计划采用固定 UTC 截止及最多 10 项 AND 过滤，IN 最多 100 值。计数限定 cap+1，结合 EXPLAIN、服务端时间提示和上下文超时。限匹配条数不保证实际扫描条数。
- 调用方若要求部分命中回滚时在 Spec 设 RequireFullBatch=true。false 提交真实影响数（含 0），回执确认后按最后候选推进，下一周期重新从头扫描。该选择参与审批摘要。禁止执行时临时切换。
- 失败时 no_write 表示未发 DELETE，rolled_back 表示已确认回滚。unknown 表示无法确认回滚或提交，冻结且不重放。committed + unconfirmed 表示已提交但回执未确认，只能回读和核对元库。CommittedRows、ConfirmedRows 包含入参水位，Batches 仅计本次明确提交的批数，NextNumber 报告下一个未使用的已登记批次号。空读、下一批失败时 Effect 反映当次尝试，以累计水位和 DurableCursor 为准。
- 目标写事务阶段（`lock`、`execute`、`rows_affected`、`commit`）失败时，`Result.Diagnostic` 返回脱敏后的结构化 `BatchDiagnostic`（仅含阶段、类别、协议错误号、是否已登记及耗时，不含原始 SQL、主键值或驱动文本）。`commit` 失败即使带服务器错误号也始终保持 `Effect=unknown` 且绝不重试。
- 可选回调 `MySQLHooks.ReleaseLockWait` / `ReleaseTerminalLockWait`（可通过 `SupportsSerialLockWaitRecoveryV1()` 探测）允许在确认回滚的直连 MySQL 瞬时错误（`1205`/`1213`/`3024`）时，先由调用方同步闭合该批预留（`diag.Registered==true` 时写入无游标推进的释放记录并推进 `NextNumber`；`diag.Registered==false` 表示 `lock` 阶段未登记 intent），再执行单批减半与有界退避重读（连续 3 次、单轮总计 12 次熔断；稳定提交 10 批后逐步恢复批量）。任何回调失败、panic、回滚失败或上下文取消均立即中止且不重试。
- Stop 幂等且仅请求本地取消，Wait 只确认本地退出。用独立连接及持久化的 Prior{Binding: oldBinding, Writers: []periodic.Session{oldWriter}} 验证。只有没有错误且 Proof.State 为 stopped 才具有停止证据。active、inconclusive 均禁止接管。调用方另须证明清单完整、旧 epoch 被封、目标互斥和证据时效，执行接管 CAS。停止证据不能消除未知提交。
- SDK 不申请凭据、不重连、不自动回退或重试，不修改调用方元库。常规单测使用模拟驱动。如需额外验证，可在装有 mysqld 5.7 的本机执行以下命令。测试仅使用私有临时数据目录和 Unix 套接字，关闭网络监听，不接受外部 DSN。

```sh
go test -count=1 -tags goc_mysql_local -run '^TestIsolatedMySQL$' -v ./periodic
```

### DATE 日历日

MySQLTime 和 MySQLPrimary 支持非生成 `DATE` 列。仅接受空 `TimeRule`（按 UTC 日历日）或 `periodic.BeijingCalendar`（按北京时间日历日，会话 `+08:00`），拒绝 `Beijing`、`BeijingUTCDatetime`、`Unix*` 以及针对同一列的附加过滤。所有计数、读取与删除使用 `date_col < 'YYYY-MM-DD'`，边界取批准时区下的截止日历日，等于或晚于该日以及 `NULL` 均保留。游标 `Cursor.TimeUTC` 保存对应的 UTC 零点整日；若 `DATE` 列位于复合主键中，对应主键分量保存 `YYYY-MM-DD`。

### BIGINT Unix 时间

仅 MySQLTime 和 MySQLPrimary 可配置 `spec.Target.TimeRule = periodic.UnixSeconds` 或 `periodic.UnixMilliseconds`。会话仍须为 +08:00。调用者冻结 UTC 时刻并显式声明单位，不能根据行值推断。仅接受非生成 BIGINT，不允许叠加对同一列的日期过滤。所有计数、读取和删除均使用 `ts > 0 AND ts < ?`，参数为 int64 的 Unix() 或 UnixMilli()。规划时拒绝未知时间规则和非正 Unix 截止值。0、负数、NULL 以及边界值保留。

时间索引计划与游标版本为 `mysql.time.unix.v1`。Cursor.TimeRule 与计划相同，UnixTime 为无前导零的正十进制字符串，TimeUTC 为零值。按时间数值和主键续读。持久化时仅存一种时间表示，并原子保存回执、游标、运行及目标身份。主键扫描仍只在 PrimaryCursor 中记录主键进度，计划摘要覆盖完整 Target 和截止时刻。旧版时间游标保持原版本。变更单位必须重新审批、规划，不能复用旧游标。

验收使用 `go test -tags goc_mysql_local ./periodic -run Unix -count=1`，由测试启动禁用网络的临时 MySQL，覆盖两种单位、两种策略、等值翻页、提交后恢复、保留值与结构漂移。

## 存储生成列过滤

MySQL 时间索引策略使用主键定位行时，附加条件可以引用整数类型的 `STORED GENERATED` 列。例如，按时间清理历史数据时，可以再要求状态标记等于 0。候选查询、行锁复核和删除都保留原过滤条件。时间列、行定位键及虚拟生成列仍受原有限制。

计划将生成表达式的 SHA-256 纳入结构摘要。写事务取得表的元数据锁后重新计算计划，表达式缺失、类型不符或摘要变化均会中止执行。普通列沿用原摘要格式。此能力不改变主键区间扫描、分区或唯一键执行器的准入条件。
