### v3.11.31(20261221)

- OB 独立分区提供可选的事务绑定与预算诊断、连续回执后收集就绪批次及 V1 有界恢复。旧调用者保留一次恢复。启用条件和回执约束见 [OB.md](periodic/OB.md#optional-independent-partition-capabilities-v1)。

### v3.11.6(20261218)

#### fix

1. OceanBase 分区清理支持声明长度最多 1024 字节的 CHAR 和 VARCHAR 主键列，可处理 utf8mb4 的 varchar(200) 联合主键。二进制键仍限 512 字节，MySQL 和 OceanBase 单整数主键策略保持原有校验。
2. 新增 `OBEngine.PartitionTextKeyLimit()` 供调用方在执行前核对字节上限。补充多字节联合主键的分页、删除、断点恢复及非法游标测试。

### v3.11.5(20261218)

#### fix

1. OBProxy 写入在 DELETE 报错、受影响行数读取失败或不符合预期时，仍在原时限内复核路由和事务绑定。无法确认时保留批次预留并冻结进度，即使回滚返回成功也不重放。
2. 并发分区保留首个未知结果，另行报告后续路由异常的批号、阶段和错误码。驱动 panic 时避免在异常展开期间同步回滚，调用方仍须隔离受损连接。
3. 新增可选能力检查 `OBEngine.VerifiesProxyDeleteRoute()`，供调用方识别上述复核逻辑。旧运行不得追溯使用该能力。

### v3.11.4(20261217)

#### fix

1. 拆分 OceanBase 跨视图目录查询，将重型元信息复查移至写事务之前，保留事务内路由与身份校验。

### v3.11.3(20261217)

#### fix

1. 修复 OceanBase 4.3.5.5 在设置事务隔离级别后直接查询隐藏标记返回 4016 的问题。改从当前 OBProxy 会话读取同一标记，缺失、重复或来源异常时拒绝写入。
2. 初始化、批次写入及提交前同时检查 OBServer 的活动事务 ID、状态、隔离级别和后端。事务变更或标记丢失时拒绝继续，回滚不明时冻结进度。直连路径保持原有行为。

### v3.11.2(20261217)

#### fix

1. 已登记的 OBProxy 写连接可通过 `NewBoundRun` 在同一探测事务中核验身份、路由和清理计划，每组最多两个连接。保留每批写入前和提交前的事务校验。
2. 新增 `InitializationRejection` 返回失败阶段、连接序号、错误码和耗时。仅在回滚确认后对指定元数据读取的 4012 超时重试一次。回滚不明、连接丢失或取消时禁止凭此认定安全结束。

### v3.11.1(20261217)

#### fix

1. OceanBase 经 OBProxy 执行周期清理时，为每批写事务显式沿用当前隔离级别，避免事务内元数据查询换路造成后端身份不一致。直连路径保持原有行为。
2. 检查事务特征标记、隔离级别与写入路由。写前无法确认绑定时拒绝执行，提交前复核失败时回滚，回滚结果未知时冻结进度。新增诊断阶段 `ob_tx_binding` 与 `ob_tx_commit_route`。

### v3.11.0(20261216)

#### feat

1. `MySQLTime` 和 `MySQLPrimary` 周期清理支持显式声明 BIGINT Unix 秒/毫秒时间规则（`unix-seconds-v1`、`unix-milliseconds-v1`），仅接受非生成 BIGINT 列，统一使用正数区间 `ts > 0 AND ts < ?`，保留 0、负数、NULL 及边界值。
2. 时间索引计划与游标新增 `mysql.time.unix.v1` 版本（`UnixTime` 为无前导零正十进制字符串，`TimeUTC` 为零值），规划时拒绝未知时间规则与非正 Unix 截止值；旧版时间游标保持兼容。

### v3.10.1(20261216)

#### fix

1. OceanBase 路由探测回滚失败时保留 ErrRollback，避免误判为已确认的身份拒绝。驱动先返回的取消、超时和提交结果未知也会保留。
2. 区分代理会话变化、后端冲突和事务内路由变化。初始化身份校验提供脱敏阶段和驱动错误号，使用方仍需独立确认执行器未启动、没有历史进度且连接已安全关闭。

### v3.10.0(20261215)

#### feat

1. 周期清理 SDK 新增可选的 `Target.TimeRule`。MySQL 时间索引和主键扫描、TiDB、OceanBase 支持北京时间日历与明确声明的 DATETIME 存储时区。未设置规则的计划继续使用 UTC，旧版摘要保持兼容。
2. TiDB 的 `Spec.TiDBScan` 支持对符合条件的 ISO 日期列按已有索引分组扫描，限定探测组数、读取页大小和请求速率。仅在绑定计划前允许按配置回退至受控主键扫描。已绑定计划的结构、排序语义或访问路径变化时停止。
3. 消费方需校验会话时区，持久化完整计划及游标，按原策略和截止值接管。分组计数由多次读取得到，不能保证并发写入下的同一快照。每轮需重新规划并检查回补。启用新规则前先升级所有可能接管的执行端。

### v3.9.4(20261214)

#### fix

1. OceanBase 写手绑定独占连接，在事务内锁定目标后串行登记实际后端，写前再次核对路由。代理身份重复、连接替换、视图缺项或告警均拒绝写入。代理会话缺席不能单独证明写手已停止。
2. 消费者必须同步升级。保留原作用域身份，在 pending cursor 保存写手槽位及事务路由（backend、proxy，直连显式为零）。按 OBDisposition.BeforeGuard 区分登记前拒绝，仅在已登记且有未写或已回滚证明时释放预留。未知提交、回滚失败或回执缺口须冻结对账。旧版消费者不得接管新断点。

### v3.9.3(20261213)

#### fix

1. OceanBase 事务内身份复核区分查询失败与校验不符，仅传递对应批次的检查阶段和数字错误码，保留原校验条件及未知提交优先级。

### v3.9.2(20261213)

#### fix

1. OceanBase 注册回调前被拦截的批次保留 prepare 阶段，避免无预留批次阻止同波安全释放。区分同伴停止与跨阶段失败，未知提交仍优先冻结。

### v3.9.1(20261213)

#### fix

1. OceanBase 并发批次遇到同波停止时，结构诊断优先标识同波内实际结构失败的批次与子阶段。保留原错误选择、回执、回滚与未知提交保护。

### v3.9.0(20261213)

#### feature

1. TiDB 周期清理可选有界 ISO 日期预检和扫描。单整数聚簇主键支持独立的扫描页和删除批量。未扫到高键时，零命中仅作为下界。只读空页保留准入和断点回执，命中行仍在事务内复核。
2. OceanBase 批次在删除前失败时，提供所选失败批次的脱敏结构子阶段，保留原有阶段和恢复语义。

#### test

1. 覆盖稀疏与密集日期、预检下界、日期变化、回执失败、旧路径恢复和 OceanBase 同波停止。

### v3.8.1(20261212)

#### performance

1. 优化 MySQL 周期清理的列元数据查询。时间索引与主键扫描均按目标库表限定目录查询范围，保留每批身份、结构、权限及锁校验。

#### test

1. 补充 OceanBase 未决批次与延迟回执、TiDB 复合游标接管、MySQL 主键空段扫描预算的恢复回归测试。

### v3.8.0(20261212)

#### feature

1. 新增 `periodic` SDK，支持 MySQL 时间索引和主键分段清理、TiDB 复合键及 OceanBase 分区多连接清理。每种策略独立选择，旧接口保持兼容。
2. 新入口显式校验门禁，区分批次登记、逐条授权和提交回执。提交结果未知或回执未确认时停止推进，调用方须先对账。
3. 新增本机隔离 MySQL 测试。TiDB 和 OceanBase 通过模拟驱动验证，接入前需核对目标版本、权限及执行计划。

### v3.7.0(20261207)

#### feature

1. 新增公共包 `replication`，支持按端点或自动发现探测从库、按通道读取复制状态或 pt-heartbeat，并通过 `oak.BeforeBatchGuard` 在批前按延迟高低水位暂停、恢复或让出执行。
2. 受控清理按相邻批次开始时间执行 `RowsPerSec` 限速。选取、门禁、事务和回执耗时计入间隔，行预算满时立即返回。

#### bugFix

1. 旧延迟检查器按 MySQL 8.0.22 分界选择发现和状态语句，兼容新旧状态列名、从库上报端口及多通道最大延迟。探测失败时调用方停止执行，日志与返回错误均脱敏。删除任务入口的完整配置 Debug 日志，避免记录连接凭据。

#### breaking / 兼容说明

1. 旧延迟检查器遇到 NULL、缺列、复制线程停止或探测失败时，默认停止放行。原先依赖异常从库被忽略的任务可能因此停止。
2. 受控执行器的复制门禁按需接入 `BeforeBatch`，`BeforeStatement` 继续负责写前授权。调用方提供探测连接与凭据。

#### test

1. 合成驱动覆盖 MySQL 5.7、8.0.21、8.0.22 及 8.4 的状态解析、异常端点和多通道，补充样本有效期、滞回、等待取消与让出、旧检查器脱敏及受控批次 pacing 回归测试。

### v3.6.0(20261114)
#### feature:
1. 受控清理增加可选同步 `BeforeBatch`：使用整轮截止时间完成审计和元数据准备，避免锁等待与准备操作耗尽 SQL 语句预算。准备失败或整轮取消时停止，不执行 DELETE。
2. `BeforeStatement` 仍为必需门禁，并与随后的 DELETE 共用原语句截止时间；准备回调不授予写权限，不改变原有未配置回调时的行为。

#### test:
1. 覆盖慢准备、多批次顺序、准备拒绝/取消、最终门禁超时零写入；沿用已有预算、未知结果、事务回滚与停止检查。

### v3.5.1(20261021)
#### bugFix:
1. 受控清理的截止时间改为绑定 UTC 日期时间字面量，避免驱动按 DSN `loc` 改写 `time.Time` 后，在 `time_zone=+00:00` 会话里删错时间范围
2. 行预算已经删满后不再进入速率等待；这段等待被取消或超时时不再把成功跑完报成 `canceled`/`timeout`，而是返回 `budget_reached` 且无错误
3. `NewControlledExecutor` 构造时只接受 InnoDB、单一整数主键 `id`、截止列为 datetime/timestamp 的表；本批影响行数少于候选 id 时回滚并停止，不推进键集游标
4. 语句超时和取消（含 guard 返回的 context 错误）记为 `timeout`/`canceled`；DELETE 回滚得到 `sql.ErrTxDone` 不再标成结果未知。截止比较明确为严格小于（等于该 UTC 整秒的行保留）

#### test:
1. 合成驱动覆盖 UTC 截止字面量与非 UTC `loc`、数值键集游标、非法表形状拒绝、部分删除、超时/取消分类和已确认回滚

### v3.5.0(20261020)
#### feature:
1. 新增可选受控清理 SDK `NewControlledExecutor`：借用调用方持锁的单个 `sql.Conn`，按整数主键串行选取候选并分批 DELETE；不创建连接、不自动发现从库、不自动重试，不改变原有 `NewExecutor` 行为。
2. 必需的同步 `BeforeStatement` / `AfterCommit` hooks 支持调用方在每批写入前校验审批与租约、提交后记录累计结果；固定 UTC 截止时间、剩余行额度、行速率、整体和语句时限共同约束执行。
3. 增加取消与本地退出等待、提交/回滚结果不明标记和错误脱敏；连接关闭、服务端停止证明、元数据准入及业务审批仍由调用方负责。
   - 受控入口无 dry-run，调用 `Run` 会实际删除；使用前须完成独立只读预检。详见 `doc/design/controlled-sdk.md`。

#### test:
1. 使用无网络合成 SQL driver 覆盖严格预算、signed/unsigned BIGINT 参数、门禁时限、提交回执、未知结果不重试、取消/等待与 panic 脱敏；不代表真实 MySQL 验收。

### v3.4.2(20260920)
#### feature:
1. 新增 `--no-progress-bar` 纯日志模式，关闭终端进度显示，保留正常运行及失败日志；优先于 `--print-progress` 和 TOML 中的 `print_progress = true`，与参数顺序无关
   - 显式设置 `--no-progress-bar=false` 时保留原有进度设置，不改变退出码和大表确认行为

#### bugFix:
1. 修复终端初始化失败后调用 `screen.Fini()` 导致 `close of nil channel` panic 的问题；仅在初始化成功后清理，避免无害的 ERROR 日志掩盖实际执行失败原因
   - 补充初始化失败/成功的生命周期回归测试，以及 CLI/TOML 进度参数优先级测试

### v3.4.1(20260915)
#### bugFix:
1. 修复 TiDB parser 解析 `SHOW CREATE TABLE` 时，非主键列使用 `utf16` 字符集或相关排序规则导致 `Unknown character set`、表结构预检失败的问题；在包初始化阶段注册 parser 已有的 UTF-16 字符集元数据，字符比较仍由数据库执行（`mysql/charset.go`）
   - 补充混合字符集、字符集名称大小写、显式排序规则、主键识别、生成 DML 和未知字符集拒绝测试（`mysql/charset_test.go`）

### v3.4.0(20260826)
#### feature:
1. CLI 与 SDK 支持从单表 `UPDATE`/`DELETE` 的全限定 `schema.table` 推断目标库，省略 `--database`/`Config.Database` 时会统一使用并回填 SQL schema

#### bugFix:
1. UPDATE 执行模板按 SQL 词法边界提取并原样保留 `SET` 赋值文本，AST 继续负责语句与目标结构校验；避免 schema 或表名包含 `set` 时被截断，也避免 AST Restore 改写操作符和字符串字面量
2. 不再在 Writer 初始化阶段全局删除 SQL 中的分号，避免 `SET` 字符串字面量里的分号被移除

#### note:
1. `--database`/`Config.Database` 与 SQL schema 同时提供时必须逐字一致（包括大小写），不一致会在建立数据库连接前失败；已有依赖“配置库覆盖 SQL schema”的调用需要统一两处库名

### v3.3.0(20260603)
#### feature:
1. 新增 TiDB 专属清理策略 `--tidb-rowid`（SDK `WithTiDBRowID`）：按 TiDB 隐藏行句柄 `_tidb_rowid` 分块 DELETE，让**无主键/唯一键**的 TiDB 非聚簇（NONCLUSTERED）表也能高效分批清理（`mysql/tidb_rowid_strategy.go`）
   - 采用 seek 游标（`WHERE _tidb_rowid > cursor ORDER BY _tidb_rowid LIMIT n`）+ `_tidb_rowid IN (...)` 删除，对 `SHARD_ROW_ID_BITS`/`AUTO_RANDOM` 造成的稀疏 rowid 健壮；游标只在 DELETE 提交后前移，始终复用冻结后的 WHERE
   - 运行时通过 `information_schema.tables.TIDB_PK_TYPE` 校验适用性，CLUSTERED 表清晰报错（老版本回退到 `_tidb_rowid` 探测）
   - 仅 DELETE；显式开关，不改 TiDB 默认行为（默认仍走 RangeStrategy）；与覆盖快路径/分区并发/`--force-chunking-column` 互斥
   - 复用既有 NOW() 冻结、`--max-rows`/`--max-duration-ms` 护栏、`--rows-per-sec`/sleep/lag 限流、重试机制
2. `internal/retry` 错误分类补充 TiDB 写冲突可重试码：`9007`（write conflict）、`8022`（commit 可安全重试）、`8028`（info schema changed）

### v3.2.0(20260602)
#### feature:
1. NOW() 冻结：执行前将 SQL 中的 `NOW()`/`CURRENT_TIMESTAMP` 等时间函数固化为单一时刻，保证长任务跨 chunk 的时间边界一致；冻结时间来自 DB session，查询数据库当前时间或还原冻结 literal 失败时会直接终止任务，不再降级使用原始 WHERE（`mysql/freeze.go`）
2. OceanBase 错误分类 + 指数退避重试：区分可重试/不可重试错误，仅在事务尚未产生行变更时安全重试（`internal/retry`）
3. 解析器升级：由 soar+pingcap 迁移到 `tidb/parser`，并抽出 `ChunkStrategy` 策略接口，为多策略/并发预留扩展点
4. 覆盖索引两阶段快路径（仅 DELETE）：先按覆盖索引 SELECT 候选主键、再按主键 `IN` 删除，避免回表；新增 `--select-order-by`/`--select-index`/`--select-cursor`（`OBCoveringStrategy`）
5. EXPLAIN 预检：执行前预估影响行数，大表触发确认；新增 `--preflight-threshold`/`--yes`（`internal/preflight`）
6. dry-run：`--dry-run` 只打印样例 SELECT/DELETE，不实际执行
7. 全局行速率限流：`--rows-per-sec` 在令牌桶（`--sleep`）与从库延迟（`--max-lag`）之外，叠加一个按行的全局速率上限（`0`=不限，`task/rows_limiter.go`）
8. 执行上限统一生效：`--max-rows`/`--max-duration-ms` 现对 range/covering/partition 三种策略均生效，达到即干净停止（移除 P2 仅快路径可用的临时限制）
9. OceanBase 分区并行 DELETE：`--partition-concurrency` 自动发现表分区并以 ≤N 个 worker 并行删除，每个 worker 独占分区与游标、按 `PARTITION(...)` 限定范围；限速器全局共享、从库延迟暂停对所有 worker 一起生效（`OBPartitionStrategy`）
10. SDK 侧新增 `WithOBCovering`/`WithPreflight`/`WithDryRun`/`WithMaxRows`/`WithMaxDuration`/`WithRowsPerSec`/`WithPartitionConcurrency` 选项

#### optimization:
1. 分区路径 `--max-rows` 精确生效：提交前在锁内按剩余额度预留并裁剪批次，多 worker 合计不超过、零超删
2. 分区名作为标识符注入 SELECT/DELETE 时做反引号转义（防御性硬化）
3. 连接池上限随 `--partition-concurrency` 调整，始终保留 +2 连接余量（`max(10, 并发数+2)`），避免高并发抢连接
4. 补全 CLI/SDK 文档参数表与默认值，新增 8 工人并发竞态（`-race`）测试

#### bugFix:
1. 修复覆盖索引/分区 DELETE 路径每个 chunk 后误用「睡眠令牌桶」做行级限流：原 `Bucket.Wait(affected)` 把删除行数当毫秒数等待（桶为 1 token=1ms），导致 `--sleep 0 --rows-per-sec 0` 时仍每 1000 行 chunk 隐式 sleep ~1 秒，多 worker 共享桶更将整表吞吐压到 ~1000 行/秒。现移除该调用，行级限流统一交给 `--rows-per-sec`（`0`=不限速、跑满速），新增回归测试断言 sleep=0 时不产生行数级等待

### v3.1.0(20260415)
#### bugFix:
1. 修复 OceanBase 场景下仅靠兼容 DDL 无法识别全局唯一键的问题；现在会额外通过 `SHOW INDEX` 发现主键/唯一键候选
2. 修复 `forced_chunking_column` 在 OceanBase 下无法命中兼容 DDL 中缺失的真实唯一键的问题，如 `uk_order_code(order_code)`

#### optimization:
1. `forced_chunking_column` 输入会自动忽略逗号两侧空格，复合键配置更稳健

### v3.0.1(20250309)
#### feature:
1. 在 getInfoFromTable 中通过 `select version()` 识别数据源类型（MySQL/TiDB/OceanBase）
2. OceanBase 场景下在 SHOW CREATE TABLE 前执行 `SET SESSION _show_ddl_in_compat_mode = true`，获取 MySQL 兼容 DDL

#### optimization:
1. 获取表结构阶段改为固定连接流程（Conn），确保会话变量与 SHOW CREATE TABLE 在同一连接执行
2. writer_get_info_test 合并至 writer_test

---

### v3.0.0(20250308)
#### feature:
1. 新增使用文档入口：CLI 使用手册[`doc/design/cli-usage.md`](doc/design/cli-usage.md)、SDK 使用手册[`doc/design/sdk-usage.md`](doc/design/sdk-usage.md)
2. 模块路径统一为 `github.com/SisyphusSQ/go-oak-chunk/v3`，便于通过 go get 拉取与发布
3. 新增 SDK 模式：根包 `oak` 暴露 `Executor`，支持 `NewExecutor`、`Run`、`Stop`、`UpdateSleep`、`UpdateMaxLag`、`GetStatus`，便于以库形式嵌入业务
4. 新增 `RateLimiter` 组件，封装令牌桶及 Sleep/MaxLag/Correct/NoConsiderLag，支持运行时动态调整
5. 新增 `log.NewFromSugaredLogger`，支持 SDK 侧注入已有 `*zap.SugaredLogger`
6. 新增 `NewSlaveCheckerWithContext`、`CheckVersionContext`，启动链路支持 context 取消
7. 项目结构调整：CLI 入口移至 `cmd/go-oak-chunk/main.go`，根包名改为 `oak`

#### optimization:
1. 全局 import 与 go.mod 模块路径更新为 `github.com/SisyphusSQ/go-oak-chunk/v3`，SDK 使用手册同步更新导入说明
2. 全面去除 `os.Exit`/`log.Fatal`，改为返回 `error`，支持 SDK 优雅失败处理
3. 日志从 tinylog 迁移至 zap + lumberjack，合并 `StreamLogger`/`GlobalLogger` 为单一 `Logger`
4. DB 调用统一改为 `ExecContext`/`QueryContext`，取消信号可及时中断阻塞 I/O
5. `Procedure`/`SlaveChecker`/`Writer` 中查询路径补齐 `rows.Close`、`rows.Err` 收尾
6. Stop/Cancel 统一映射为 `task.ErrExecutionStopped`，CLI 层按正常停止处理
7. `Executor` 采用 one-shot 语义，二次 `Run` 返回 `ErrExecutorAlreadyRun`
8. `RateLimiter` 对 sleep/maxLag/correct 负值做 clamp 保护
9. CLI 日志初始化收敛为配置解析后一次性初始化
10. 完善 `run` 命令错误与流程日志：配置加载/预检/Executor 创建/任务执行/pprof 失败时补充上下文参数，新增任务启动与完成 Info 日志，logger 未初始化时错误输出到 stderr

#### bugFix:
1. 修复 `Writer` 重试分支事务未回滚导致连接泄漏，失败时显式 `Rollback` 后再重试
2. 修复 `ProgressCallback` panic/阻塞导致 `Execute` 退出卡死，增加 recover 与非阻塞 done 超时
3. 修复 `Writer` 的 IsFinished/RowAffects/CostTime 数据竞态，改为 atomic 类型
4. 修复 `getStopTime` 不响应 context 取消，补充 `ctx` 参数并检测 `ctx.Done()`
5. 修复 cleanup 中 channel 重复关闭 panic，使用 `sync.Once` 保护
6. 修复 `conf.NewConfig` 中 `os.Open` 失败时仍执行 `defer file.Close` 的潜在问题
7. 修复 `mysql/writer` 的 `getInfoFromTable` 未检查 `rows.Err()`
8. 修复 `procedure`、`slave_checker` 多处 `rows` 未关闭或未检查 `rows.Err()`

### v2.1.0(20251207)
#### feature:
1. 支持TiDB和OceanBase的分chunk DML功能，使用时添加参数`--no-slaves`
