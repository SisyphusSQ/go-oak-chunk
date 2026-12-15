# 周期清理 SDK

| 清理策略 | 入口 | 接入说明 |
|---|---|---|
| MySQL 时间索引 | MySQLEngine | [时间与主键联合游标](MYSQL.md) |
| MySQL 主键 | PrimaryEngine | [扫描上界和空段进度](PRIMARY.md) |
| TiDB | TiDBEngine | [复合键和提交前复核](TIDB.md) |
| OceanBase | OBEngine | [分区写入与回执缺口](OB.md) |

## 执行时区

四种引擎均将 `Target.TimeRule` 纳入计划摘要。调用方应先设置所有读、写、分区和观察连接的会话时区及驱动解析位置，再调用 SDK。会话不符或规则未知时拒绝执行。旧计划不含此字段，仍按 UTC 接管。

| 规则 | 会话时区 | 时间列语义 |
| --- | --- | --- |
| 空 | `+00:00` | 保留旧 UTC 规则 |
| `BeijingCalendar` | `+08:00` | DATE 和 ISO 字符串按北京日历比较，TIMESTAMP 按瞬间比较。拒绝未声明写入时区的 DATETIME |
| `Beijing` | `+08:00` | DATETIME 按确认的北京时间写入值比较 |
| `BeijingUTCDatetime` | `+08:00` | DATETIME 按确认的 UTC 写入值比较，驱动按 UTC 解析该列 |

规则不扩展各引擎支持的列类型。调用方按批准时区计算一次截止时间并将整秒瞬间写入 `CutoffUTC`。日期取该时区的日历日，严格小于截止值才可清理。时间游标的 `TimeUTC` 与窗口起止仍保存绝对时间。窗口为左闭右开，写入前使用数据库 UTC 时钟守卫。接管必须复用原计划、时区、窗口与截止值。

## 升级与回退

由调用方显式选择策略。创建执行记录时固定引擎版本、计划、截止时间和初始额度。接管时先独立确认旧执行已停止，再按原策略和已确认断点恢复。提交结果未知或回执未确认时冻结执行，先对账，禁止自动重放。OceanBase 回调发现 `OBReceiptDeferred(ctx)` 时仅记审计，不能推进断点。

回退时先暂停新任务分配，保留可处理既有记录的原版本。只对新任务恢复已验证的旧策略。移除旧入口前需核清在途记录、未决回执及恢复依赖，并验证各目标库上的权限和执行计划。

## 整数 id 受控入口

根包及旧 ControlledHooks 不变。

包级函数 periodic.NewRun 借用已持目标锁的专用 UTC 连接，复用 ControlledExecutor 的 InnoDB、整数 id 键集、时间列严格小于固定截止、批量与速率限制。该入口按 id 扫描，不接收过滤和外部断点。

## 调用

以下为可编译的调用方适配示例。Controller 由调用方实现，绑定单次执行、目标、审批及租约。先校验生产策略已启用、清单查询成功且完整，持久化对应 EvidenceRef 后才可构造 admission。查询异常或策略缺失不得用空清单替代。GOC 校验组合，证据真实性由调用方负责。

```go
package adapter

import (
    "context"
    "database/sql"
    "time"

    oak "github.com/SisyphusSQ/go-oak-chunk/v3"
    "github.com/SisyphusSQ/go-oak-chunk/v3/periodic"
    "github.com/SisyphusSQ/go-oak-chunk/v3/replication"
)

type Controller interface {
    Prepare(context.Context, oak.ControlledBatch) error
    FenceAndRegister(context.Context, oak.ControlledBatch) (periodic.StatementPermit, error)
    PersistAtomically(context.Context, oak.ControlledReceipt) error
}

func Start(ctx context.Context, conn *sql.Conn, cfg oak.ControlledConfig,
    admission periodic.LagAdmission, c Controller, p replication.Prober,
    policy replication.Policy, interval time.Duration) (*oak.ControlledExecutor, error) {
    h := periodic.Hooks{
        BeforeBatch: c.Prepare,
        BeforeStatement: c.FenceAndRegister,
        AfterCommit: c.PersistAtomically,
    }
    if admission.Mode == periodic.LagRequired {
        if p == nil || interval <= 0 || policy.Validate() != nil {
            return nil, periodic.ErrLagGuard
        }
        h.LagGuard = oak.BeforeBatchGuard(p, policy, interval, time.Now)
    }
    return periodic.NewRun(ctx, conn, periodic.Request{Config: cfg, Lag: admission}, h)
}
```

- 有副本时用 `periodic.LagAdmission{Mode: periodic.LagRequired, PolicyEnabled: true, InventoryVerified: true, ReplicaCount: n, EvidenceRef: ref}`，n 必须为正数。每次 Run 独享一个 LagGuard，每个非空候选批只进入一次，内部可多次采样。原 prepare 不能再次等待延迟。
- 仅当策略明确允许、查询成功且副本数确认为零，用 `periodic.LagAdmission{Mode: periodic.LagConfirmedEmpty, PolicyEnabled: true, InventoryVerified: true, ReplicaCount: 0, AllowEmpty: true, EvidenceRef: ref}`，LagGuard 必须为空。两种模式的三个控制回调都必填。
- 成功创建后调用 `result, err := run.Run(ctx)` 一次。候选读 → 延迟门禁（免检时跳过）→ BeforeBatch 准备 → BeforeStatement 合并登记与写前授权 → 目标事务 DELETE 和 Commit → AfterCommit 回执。每批只有一条 DELETE。首版 BeforeStatement 在目标 BeginTx 前调用，沿用同一个语句期限。调用方在元库事务中复核租约、审批、证据、窗口和额度，登记本批，事务确认后才返回 `periodic.StatementPermit{Batch: b, Registered: true, Authorized: true}, nil`。不可预填成功值。结果不明要返回错误并回读元库。GOC 比较批号、上限及累计水位，不能独立证明元库实际落盘，跨 run 的隔离由调用方保证。
- 错误时也要读取 result。创建失败用 errors.Is 区分 ErrLagMode、ErrLagGuard、ErrPolicy、ErrInventory、ErrEvidence、ErrLagConflict、ErrEmptyDenied 及缺失回调。运行时未获完整许可为 guard_denied / guard，具体原因由控制方脱敏记录。errors.Is(err, replication.ErrLagYield) 表示本次让出，保留已提交水位。Stop 请求取消，Wait 只等本地退出。暂停后的采样恢复发生在同一 Run 内，终止后不能重复 Run。
- AfterCommit 使用独立 StatementTimeout 收尾。Phase 为 receipt 时已知目标提交，停止发批并对账。OutcomeUnknown 为真时冻结并核对，禁止重放。完整审计和断点由调用方原子持久化。

## 本地验证

关闭真库集成开关，使用 Go 1.26.1。TestAdmissionRejectsBeforeIO、TestModeConflicts 断言拒绝时连接读写均为零。TestBatchOrder、TestIncompletePermitNeverWrites 对照两种模式的逐批时序和水位。TestRecoveryThenYield、TestUnavailableProbe 与根包 TestControlledLag 系列验证延迟门禁与累计等待上限。TestDeniedAndUncertain、TestStopDuringLag、TestCancelledGuardCannotPrepare、TestStopAtCommitStillReceipts 覆盖零写、未知、回执和停止。策略取值和持久化由调用方验证。

```sh
export GO_OAK_CHUNK_INTEGRATION_TEST=0 GOWORK=off GOPROXY=off
go test -mod=readonly -count=1 ./...
go test -mod=readonly -race -count=1 -cover -v ./periodic . ./replication
go vet -mod=readonly ./periodic
```
