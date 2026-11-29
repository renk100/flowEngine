# 性能、吞吐与故障恢复验收

本文档是 flowEngine 性能验证的统一记录。它只把具有明确测试口径、配置、数据量和环境说明的结果作为证据；组件微基准、应用内基准和真实
HTTP/数据库结果必须分开阅读，不能把其中一个直接外推成接口 TPS。

当前性能工作的硬性目标是：在业务语义、数据一致性、安全性和故障可恢复性不下降的前提下，提高有效 TPS/吞吐，降低
P50/P95/P99，并用可复现实验解释瓶颈到底位于 CPU、线程调度、WAL、网络、数据库事务、锁竞争还是缓存命中。

---

## 1. 结果分层与结论等级

### 1.1 三类测试结果

| 层级      | 测试内容                                      | 可以回答的问题                       | 不能回答的问题             |
|---------|-------------------------------------------|-------------------------------|---------------------|
| L1 组件   | Caffeine、Worker 队列、WAL 文件、WriteBuffer 替身  | 某个局部实现的 CPU/内存/批次行为是否改善       | 真实 HTTP TPS、数据库容量   |
| L2 应用内  | Kernel/Service + 内存 Sink/WAL Group Commit | 调度、组提交、ChangeSet 组装等应用路径的 A/B | 远程网络、MySQL 锁和真实磁盘容量 |
| L3 集成   | 真实 HTTP + MySQL/MariaDB + Redis + 文件 WAL  | 端到端 TPS、延迟、数据库和缓存共同影响         | 不能脱离环境窗口比较不同历史结果    |
| L4 故障恢复 | Crash、WAL 损坏、DB/Redis 断连、重启 Replay        | 已确认数据是否丢失、重复、回退和能否恢复          | 不能只用成功率推断恢复正确性      |

### 1.2 结论等级

- **容量结论**：固定载荷、固定并发、稳定网络、真实目标数据库和完整指标齐全；
- **优化证据**：同一 JVM 或同一服务环境完成 A/B，能够证明局部成本下降；
- **候选结果**：测试环境受网络、磁盘或依赖组件影响，只有方向性价值；
- **不可比较**：到达模型、ACK 边界、HTTP 客户端、批次形状或数据库快照不同。

---

## 2. 统一测试口径

### 2.1 必须固定的变量

每轮 A/B 都要固定：

- 流程定义、版本、请求 JSON、变量规模和任务数量；
- 请求总数、并发数、连接复用方式和超时时间；
- JVM、JDK、CPU、内存、磁盘和应用实例数量；
- Worker 数、WAL 通道/批次/linger、Storage 通道/批次/linger；
- Hikari 连接池、Redis、MySQL/MariaDB 版本和数据库快照；
- 是否等待 WAL durable、MySQL commit 或只等待入队；
- 运行时间、预热时间、清理方式和失败重试策略。

### 2.2 ACK 边界

| 模式      | 请求成功的含义                            | 后续动作                               |
|---------|------------------------------------|------------------------------------|
| `ASYNC` | WAL `appendBatch + force(true)` 成功 | ChangeSet 进入 WriteBuffer，异步写 MySQL |
| `MYSQL` | `StorageSink` 事务提交成功               | 业务表、运行态、变量、Outbox、checkpoint 同事务生效 |
| 入队基准    | 仅进入内存队列                            | 不能作为 durable TPS 或可靠性结论            |

旧版只等待 WAL 入队的结果不能与当前 durable ACK 结果混合。所有报告必须明确 `requestPreWal`、`requestDurableAck`、`postWal`
和总耗时。

### 2.3 指标清单

至少采集以下指标：

| 类别  | 指标                                                              |
|-----|-----------------------------------------------------------------|
| 请求  | TPS、成功率、拒绝率、超时数、P50/P95/P99/P999                                |
| 应用  | pre-WAL、Worker queue wait、Kernel、durable ACK、Storage queue wait |
| 批次  | 实际 WAL batch、形成耗时、flush/force 次数、Storage batch、事务数              |
| 数据库 | QPS、实际 SQL 次数、事务提交次数、SQL/commit 延迟、锁等待、连接池等待                    |
| 资源  | CPU、RSS、堆、GC、线程数、上下文切换、磁盘 IOPS、网络吞吐                             |
| 正确性 | 落库条数、任务/实例状态、审计/流转/Outbox、重复 no-op、死信、Replay 耗时                 |

---

## 3. 当前配置快照

当前默认配置来自 `src/main/resources/application.yml`：

| 参数                             |           当前值 | 说明                  |
|--------------------------------|--------------:|---------------------|
| `worker-count`                 |          `16` | 分片 Worker 数         |
| `wal-channel-count`            |           `1` | 本地文件 WAL 通道数        |
| `wal-batch-size`               |         `200` | WAL 最大批次            |
| `wal-linger-ms`                |           `5` | WAL 聚合等待窗口          |
| `storage-ack-mode`             |       `ASYNC` | 默认以 WAL durable ACK |
| `storage-commit-channel-count` |           `8` | MYSQL 提交通道          |
| `storage-commit-batch-size`    |         `200` | MYSQL 最大批次          |
| `storage-commit-linger-ms`     |          `20` | MYSQL 聚合窗口          |
| `storage-commit-batching-mode` | `PER_CHANNEL` | 默认不跨通道集中合并事务        |
| `write-buffer-flush-size`      |         `200` | 异步落库批次              |
| `write-buffer-flush-linger-ms` |          `50` | 异步落库等待窗口            |
| `Hikari maximum pool`          |         `100` | 数据库连接池上限            |

### 3.1 当前实验配置说明

当前工作区的 `application.yml` 为：

```yaml
workflow:
  async-start-bypass-worker: ${WORKFLOW_ASYNC_START_BYPASS_WORKER:true}
```

该值是本轮压测阶段手动从历史默认值 `false` 改为 `true` 的实验配置。`WorkflowEngineConfiguration` 中缺失属性时的 Java
fallback 仍是 `false`，因此没有配置解析冲突；当配置文件不显式提供该属性时，才会回退为关闭。

如果要复现此前“保留 Worker”的基线，应显式设置：

```bash
export WORKFLOW_ASYNC_START_BYPASS_WORKER=false
```

如果要复现当前旁路实验，应显式设置：

```bash
export WORKFLOW_ASYNC_START_BYPASS_WORKER=true
```

正式是否将 `true` 作为生产默认值，仍需以真实 HTTP、立即审批和故障 Replay A/B 结果决定；本文件不把实验开关直接等同于生产容量结论。

---

## 4. 执行命令

### 4.1 Worker-only

```bash
JAVA_HOME=/Library/Java/JavaVirtualMachines/graalvm-21.jdk/Contents/Home \
mvn -q -Dtest=ThroughputAcceptanceTest test
```

只验证内存调度和实例串行，不经过 HTTP、WAL、MySQL 或 Redis，不能作为接口 TPS。

### 4.2 本地 WAL 与应用 Group Commit

```bash
WORKFLOW_RUN_LOCAL_WAL_BENCHMARK=true \
WORKFLOW_BENCHMARK_TOTAL=30000 \
WORKFLOW_BENCHMARK_CALLER_CONCURRENCY=64 \
JAVA_HOME=/Library/Java/JavaVirtualMachines/graalvm-21.jdk/Contents/Home \
mvn -q -Dtest=LocalFileWalBenchmarkTest test
```

该测试输出三种结果：

1. 固定批次直接 `FileWalRepository.appendBatch + force(true)`；
2. 应用 `WalGroupCommitDispatcher` 的实际批次、队列等待和 append 延迟；
3. 按应用实际批次形状回放的直接 WAL 能力。

第三项用于消除“直接 WAL 预灌大批次、应用请求逐步形成小批次”的口径误差。

### 4.3 真实 MySQL/MariaDB

```bash
WORKFLOW_RUN_REAL_DB_BENCHMARK=true \
WORKFLOW_BENCHMARK_TOTAL=20000 \
JAVA_HOME=/Library/Java/JavaVirtualMachines/graalvm-21.jdk/Contents/Home \
mvn -q -Dtest=RealMySqlWalBenchmarkTest test
```

执行前确认：

- 数据库和迁移已完成：`schema.sql`、V2～V8；
- MySQL/MariaDB 账号具备表、索引、事务和批量写权限；
- Redis 地址、认证和超时正确；
- 测试数据使用随机 trace，结束后清理业务数据并恢复触碰到的 checkpoint；
- 目标网络稳定，`scripts/mysql_status_sampler.py --net-test` 建议至少达到 `1MB/s`。

### 4.4 统一 HTTP 压测

先采集网络和数据库状态：

```bash
python3 scripts/mysql_status_sampler.py --net-test
```

ASYNC 启动：

```bash
python3 scripts/unified_pressure_test.py \
  --base-url http://127.0.0.1:8080 \
  --mode start --requests 20000 --concurrency 64
```

启动后审批：

```bash
python3 scripts/unified_pressure_test.py \
  --base-url http://127.0.0.1:8080 \
  --mode approve --requests 5000 --concurrency 32
```

MYSQL 强一致：

```bash
WORKFLOW_STORAGE_ACK_MODE=MYSQL \
python3 scripts/unified_pressure_test.py \
  --base-url http://127.0.0.1:8080 \
  --mode strong --requests 5000 --concurrency 32
```

`scripts/api_pressure_test.py` 使用每个压测线程独占并复用 keep-alive 连接。旧版每次请求新建 TCP 连接的结果会把客户端建连成本混入
P95/P99，不得与 keep-alive 结果直接比较。

---

## 5. 代表性性能结果

以下结果来自已记录的不同实验窗口。表中已标出到达模型和 ACK 边界；它们不是单一“当前 TPS”数字。

### 5.1 端到端和同口径数据库对照

| 路径         | 测试口径                            |              吞吐 |                                   延迟 |
|------------|---------------------------------|----------------:|-------------------------------------:|
| HTTP ASYNC | 真实 HTTP，`2000/64`，WAL durable ACK |  `995.28 req/s` |  P50/P95/P99=`76.58/120.90/196.26ms` |
| HTTP ASYNC | 真实 keep-alive，`500/32`          | `1106.91 req/s` |  P50/P95/P99=`14.23/156.60/160.56ms` |
| HTTP MYSQL | 真实 HTTP，`2000/64`               |  `218.34 req/s` | P50/P95/P99=`267.23/494.88/620.46ms` |
| HTTP MYSQL | 真实 HTTP，`2000/64`，20ms linger 记录 |  `219.28 req/s` | P50/P95/P99=`275.88/478.59/577.98ms` |
| 数据库直连      | 同步模型，每条提交并等待，32 caller          |  `160.39 req/s` |                              以事务延迟为主 |
| HTTP MYSQL | 同到达模型，每条提交并等待，32 并发             |  `138.45 req/s` |                    与数据库直连约相差 14%～16% |

结论：在“每个调用提交一条并等待完成”的相同模型下，HTTP 强一致与数据库直连已经基本接近，主要瓶颈是远程 MySQL 多表事务，不是
HTTP 外层或 WAL。继续优化应优先观察 SQL 执行次数、事务数、锁等待、连接等待和真实批次大小。

### 5.2 WAL 与应用提交器

| 路径                  | 口径                                         |              代表性结果 | 说明                           |
|---------------------|--------------------------------------------|-------------------:|------------------------------|
| 本地文件 WAL            | 固定真实 ChangeSet，`appendBatch + force(true)` |  约 `3.4～3.76 万条/s` | 不经过 HTTP、Worker、Kernel、MySQL |
| 应用 WAL Group Commit | `1 channel / batch=200 / linger=2～5ms`     |   约 `8.7～8.9 千条/s` | 包含队列、Future、批次形成和调度成本        |
| 历史同形状回放             | 应用实际 batch 形状回放至直接 WAL                     | 约 `6838～12425 条/s` | 用于区分 WAL 能力与批次形成开销           |
| 真实 MySQL 批量落库       | `2000` 条，批次 `100`                          |   `约 910～1225 条/s` | 只代表落库链路，不代表接口 ACK            |

WAL 组件的 3～4 万条/s 与 HTTP ASYNC 的约千级 req/s 不矛盾：HTTP 还包含 JSON、Controller、定义/运行态、Worker、路由、ChangeSet
组装、WAL 排队和异步落库压力；两者的批次形成模型也不同。

### 5.3 审批端到端状态

当前没有稳定真实服务窗口下的审批 P-06～P-09 完整结果，因此本文件不提供“审批接口 TPS”结论。已完成的 L1 Execution 缓存基准不能冒充审批
HTTP TPS。

必须补测：

- 多实例并发审批；
- 启动返回后 0/10/100/500ms 立即审批；
- 同实例连续、乱序和同任务重复审批；
- Worker `16/32/64` A/B；
- 路由命中 Caffeine、Redis 和数据库兜底的比例；
- 审批命令的 Worker queue wait、WAL durable ACK、异步落库积压和最终任务状态。

---

## 6. 已采用的优化及证据

### 6.1 ASYNC ACK 时序修正

`AsyncPipelineCommitter` 现在等待 WAL `appendBatch + force(true)` 完成后才向调用方确认；只有 WAL durable 后才进入
WriteBuffer。WAL 失败会向请求传播，WriteBuffer 满不会把已 durable 的记录误报为业务失败，而是由恢复路径补刷。

验证覆盖：阻塞 WAL、WAL force 失败、WriteBuffer 满、重试和恢复测试。该修正改变了正确性边界，旧的“只等待入队”延迟不能继续作为容量结果。

### 6.2 WAL 与 WriteBuffer 热路径

已采用：

- 文件 WAL 按 segment 单写者，保留容量账本、尾部损坏截断和恢复扫描；
- `WalGroupCommitDispatcher` 按实例/分片选择通道；
- WriteBuffer 按分片维护单个待刷新任务，达到 batch size 时立即刷新；
- 成功批次、最大批次、队列等待和批次形成时间进入 `EngineMetrics`；
- WAL、数据库和缓存仍以 ChangeSet 为同一事实输入。

未采用“盲目增加 WAL 通道”：历史 A/B 中 4 通道约 `158.99 req/s`，低于单通道 `batch=200/linger=2ms` 的约 `244.70 req/s`；并行
force 拆散批次后反而降低吞吐。

### 6.3 L1 Execution 缓存

旧实现每次 `put()` 都执行 Caffeine `cleanUp()`。当前改为小缓存逐次维护、大缓存按 1～64 次写入窗口维护，`size()`
观测时再收敛，容量和淘汰契约不变。

固定容量 `50000`、连续写入 `100000` 个 ExecutionToken：

| 实现        |         耗时 |            吞吐 |      容量 |
|-----------|-----------:|--------------:|--------:|
| 优化前       | `253.01ms` | `395243.96/s` | `50000` |
| 优化后 Run 1 |  `88.13ms` |     `1.13M/s` | `50000` |
| 优化后 Run 2 |  `75.62ms` |     `1.32M/s` | `50000` |
| 优化后 Run 3 |  `79.88ms` |     `1.25M/s` | `50000` |
| 最新全量回归基准  |  `84.08ms` |     `1.19M/s` | `50000` |

该证据说明缓存写热路径约提升 2.9～3.3 倍，但不代表审批接口提升同样倍数；审批端到端仍受 Worker、路由、WAL 和数据库影响。

### 6.4 Worker 队列深度观测

`SerialShardExecutor.queuedCount()` 从遍历活跃分片改为 `AtomicInteger` O(1) 计数，不改变入队、出队、分片顺序、背压或 Future 语义。

4096 个活跃分片、读取 100000 次：

| 实现           |            耗时 |                   读取吞吐 |
|--------------|--------------:|-----------------------:|
| 全分片扫描        |   `4954.82ms` |        `20182 reads/s` |
| 原子计数 Run 1～4 | `1.29～1.35ms` | `74.10～77.60M reads/s` |

这是指标读取 CPU 成本的改善，不等价于 HTTP TPS；必须结合完整 Worker 压测验证额外原子加减开销。

### 6.5 启动绕过 Worker

新实例没有历史命令需要排序，因而存在绕过实例 Worker 的候选优化；后续审批仍必须进入实例 Worker。

应用内隔离 A/B，固定 2000 条、64 caller、相同 ChangeSet/WAL/内存 Sink：

| 路径        |               吞吐 |
|-----------|-----------------:|
| 保留 Worker |   约 `6.2～6.7K/s` |
| 绕过 Worker | 约 `22.1～23.1K/s` |
| 隔离路径提升    |   约 `3.45～3.57x` |

该结果只证明入口调度存在局部收益。真实 HTTP、文件 WAL、立即审批、故障 Replay 和配置一致性验证完成前，不能把它写成生产 TPS 结论。

### 6.6 MySQL Group Commit 与启动路径

已采用的边界：

- 默认 `PER_CHANNEL`，同实例保持固定分片 FIFO；
- `StorageSink` 事务提交成功后才完成 Future；
- 业务表、Execution、变量、Outbox、pending_change 和 checkpoint 仍保持事务边界；
- MYSQL 新实例启动可以将等待 Future 从 Worker 移到 HTTP 线程，审批不绕过 Worker。

历史真实 A/B：

| 配置              |                                          结果 |
|-----------------|--------------------------------------------:|
| 8 通道，`2000/64`  |                              `218.34 req/s` |
| 16 通道，`2000/64` | `228.55 req/s`，吞吐约提升 `4.7%`，P99 约降低 `14.9%` |
| 32 通道           |                                无稳定收益，平均批次变小 |

当前默认 8 通道；64 并发以上可单独 A/B 16 通道，不能将 16 作为所有负载的默认值。

---

## 7. 未采用或明确淘汰的方案

| 方案                  | 结果/原因                                    | 当前决定        |
|---------------------|------------------------------------------|-------------|
| 盲目增加 Worker         | 16/32/64 在同步 MySQL 等待下不能消除数据库瓶颈          | 不采用无证据扩容    |
| Hikari 32→64        | `500/32`、`1000/64` 无可重复吞吐收益，连接争抢和尾延迟风险增加 | 保持 32       |
| WAL 4/16 通道并行 force | 批次被拆散，吞吐下降或尾延迟恶化                         | 默认单通道       |
| MySQL linger 50ms   | 等待时间变长，吞吐不升反降，P95/P99 恶化                 | 淘汰          |
| 全局 Batch Queue      | 可能跨实例、跨事务破坏顺序，增加线程通信和重试复杂度               | 不默认引入       |
| 仅把多条 SQL 放入一次请求     | 数据库仍可能逐条解析、执行和提交                         | 不称为真批量      |
| 关闭事件派发线程            | 诊断结果更差且破坏可靠 Outbox 链路                    | 保留异步事件链路    |
| Redis 作为默认事实库       | 增加一致性和内存压力，不能替代 WAL/数据库                  | 仅作共享路由/热点状态 |

---

## 8. 真批量验证规则

### 8.1 WAL 批量

必须记录：

- 实际 `appendBatch` 调用次数；
- 每次 batch 条数、字节数和形成耗时；
- `flush/force` 次数和延迟；
- WAL 队列等待和 durable ACK；
- 部分写入、磁盘满、重启 Replay 结果。

### 8.2 数据库批量

必须区分：

1. JDBC `addBatch/executeBatch` 或 MyBatis 参数批量；
2. 一条 SQL 携带多行值；
3. 多条独立 SQL 共用一个事务；
4. 多条独立 SQL 只被打包到一次网络请求。

只有前两类才可称为 SQL 层真批量；第三类是事务批量，第四类主要减少网络往返。最终必须以数据库实际执行次数、执行计划、事务数、锁等待、Redo/WAL、CPU
和磁盘 IO 验证。

### 8.3 顺序与批次边界

- 同一实例、同一任务、同一变量版本有顺序要求时，不得为了扩大 batch 跨线程乱序；
- 同一线程或同一上下文能形成完整 batch 时，优先线程内批量；
- 只有单线程无法形成批次且整体并发足够时，才评估跨线程聚合；
- 失败时必须知道整批重试、二分隔离还是单条补偿，不能只看成功吞吐；
- 批次增大造成的锁持有时间和失败重试成本必须纳入 P99 与恢复成本。

---

## 9. 故障恢复验收

| 场景                 | 必须验证的结果                                         |
|--------------------|-------------------------------------------------|
| WAL 部分写入/撕裂尾部      | 校验失败尾部被安全截断，不消费半条记录                             |
| WAL durable、DB 未提交 | Replay 后最终落库，无状态回退、任务丢失或重复审计                    |
| DB 已提交、WAL 完成标记未写  | Replay 通过业务主键/LSN/版本幂等为 no-op                   |
| WriteBuffer 满      | 已 durable 的 WAL 不丢，恢复线程继续补刷                     |
| MySQL 短暂断连         | 有界重试、背压、死信隔离和恢复后继续落库                            |
| Redis 短暂断连         | 本地路由可读，远端索引按序重试，不能重复执行业务命令                      |
| JVM/进程 Crash       | 启动扫描 WAL、恢复 Holder/Join/pending index，继续 Replay |
| 服务器宕机/磁盘满          | 已确认数据满足持久化等级，拒绝新写入而不破坏旧日志                       |
| 事件下游失败             | 业务事务不回滚，Outbox 保留并按策略重试                         |

恢复验收不能只检查 HTTP 成功率，还必须比较：实例状态、任务数量和状态、Execution、变量、审计、流转、Outbox、checkpoint、WAL LSN 和
Replay no-op 数量。

---

## 10. 当前结论

1. 本地 WAL 约 `3.4～3.76 万条/s`、应用 Group Commit 约 `8.7～8.9 千条/s`、HTTP ASYNC 约 `995～1107 req/s` 属于不同层级，不应直接比较成“WAL
   到接口损失比例”。
2. MYSQL 强一致接口与同到达模型数据库直连约相差 `14%～16%`，说明当前主要瓶颈是远程 MySQL 多表事务，不是 WAL 或 HTTP 外层。
3. 同步强一致链路没有证据表明继续增加 Worker 或连接池能线性提升 TPS；应优先优化真实 SQL 执行次数、事务次数、锁等待和批次形状。
4. L1 Execution 缓存和 Worker 队列观测已有明确局部收益，但不能外推为审批接口 TPS。
5. 新实例启动绕过 Worker 存在约 `3.5x` 的应用内收益，但必须以真实 HTTP、立即审批和故障恢复测试决定是否作为默认生产配置。
6. 当前审批端到端 P-06～P-09 尚无稳定真实服务结果，因此“审批接口 TPS”暂不发布容量数字。

---

## 11. 下一轮执行计划

对应统一测试计划中的 P-05～P-10：

| 用例   | 执行内容                             | 通过条件                           |
|------|----------------------------------|--------------------------------|
| P-05 | ASYNC 启动 bypass `false/true` A/B | TPS 提升且 P99、失败恢复、立即审批无恶化       |
| P-06 | 多实例并发审批，32/64/128 并发             | 成功率 100%，记录 Worker/WAL/DB 分层延迟 |
| P-07 | 启动后 0/10/100/500ms 立即审批          | 无 task not found、旧路由、重复任务和状态回退 |
| P-08 | 同实例 FIFO、乱序、同任务重复审批              | 同实例顺序正确，幂等生效，审计不重复             |
| P-09 | Worker `16/32/64` A/B            | 只有 TPS 提升且 P95/P99 不恶化的档位才候选   |
| P-10 | L1 Execution cache put benchmark | 容量、热点命中、淘汰和查询语义不变              |

每轮执行前必须显式打印配置快照，尤其是：

```text
WORKFLOW_STORAGE_ACK_MODE
WORKFLOW_ASYNC_START_BYPASS_WORKER
WORKFLOW_WORKER_COUNT
WORKFLOW_WAL_CHANNEL_COUNT
WORKFLOW_WAL_BATCH_SIZE
WORKFLOW_WAL_LINGER_MS
WORKFLOW_STORAGE_COMMIT_CHANNEL_COUNT
WORKFLOW_STORAGE_COMMIT_BATCH_SIZE
WORKFLOW_STORAGE_COMMIT_LINGER_MS
```

没有完整配置、指标和恢复证据的结果，只作为候选记录，不作为容量结论。

---

## 2026-08-23 WAL Group Commit 批次封口优化

**问题**：应用 WAL Group Commit（1 channel / batch=200 / linger=2ms / 64 caller）约 8.7 千条/s，与直接 `appendBatch+force`（3.4~3.76 万条/s）差距 4 倍。逐项打点拆解（open/serialize/reserve/write/force 分段计时）确认：

- **每批真实成本**：`force`（fsync）3.7~11.2ms（主导）、序列化 1.2~4.8ms、写入 0.4~2.6ms、容量预检 0.03ms。**force 是磁盘同步落盘（写-刷交替时每次刷约 90KB 脏页），不是 CPU/内存操作**。
- **批次形状**：应用实际批次 P50=64（= 在途并发，64 caller 一次一单同步等待 ACK），直接 benchmark 预灌 200 条/批 → **force 次数 3.1 倍**（47 vs 15 次）→ 吞吐约 1/3。用同一批次形状回放直接 WAL 为 1.23 万条/s，与应用 8.7 千的剩余差距才是队列/Future/批次形成/调度（约 30%）。
- **根因修复**：`WalGroupCommitChannel.loop` 在 `drainTo` 已聚合全部在途（队列空）后仍按完整 linger（2ms）空等；同步 ACK 负载下一次一单，等待不会带来新请求。改为"队列空时用 300us 补充确认窗口，有持续数据流时保留完整 linger"。
- **A/B 结果**（同口径 3000/64/1ch/200/2ms）：应用 Group Commit **8,637 → 10,583 条/s（+22.5%）**，`batchFormation` P50 **2.4ms → 0.54ms**，`queueWait` P50 2.3ms → 0.47ms；直接回放 1.23 万条/s 不变，差距从 30% 收窄到 14%（剩余为队列/Future/唤醒固有调度）。该优化同时降低真实低并发请求的单命令 WAL 延迟约 1.7ms。
- **链路逐环节打点**（每 1000ms 窗口，~185 批）：`complete`（append+force+Future）占 **84~86%（4.5ms/批）**，`supplement`（补充窗口等待）占 **14~16%（0.75ms/批）**，`pollWait`（take 等待 caller 唤醒提交）占 **0.7%（0.03ms/批）**，`drain` 可忽略。补充窗口 0.75ms 中，队列非空的批走了完整 2ms linger——"一次一单"负载下 poll 聚合完数据后队列即空，剩余是纯空等。
- **补充窗口统一优化**（第二项，+14.6%）：把"队列空 300us / 队列非空完整 linger"改为**统一"有数据立即取、无数据最多等 300us"**（100us 步进轮询）。实测 supplement 0.75ms → **0.37ms/批**，应用 Group Commit **10,583 → 12,555 条/s（+14.6%）**，批次 P50=64 保持不碎化（晚到 caller 的 unpark 延迟远小于 300us；持续数据流在途≥maxBatchSize 时 drainTo 已拿满，补充循环不执行）。
- **优化累计**（同口径 3000/64/1ch/200/2ms）：8,637 → **12,555 条/s（+45%）**，链路与直接回放的差距从 30% 收窄到 ~10%（剩余为 pollWait 等待 caller 唤醒提交等固有调度）；长时压测吞吐稳定在 **11,873 条/s**。
- **安全性**：批次封口窗口是聚合启发式，Future 仍在 `force(true)` 后完成，LSN 顺序与队列 FIFO 不变，容量预留与恢复语义未动；全量回归 211 测试 0 失败。
- **剩余差距的进一步结论（已修正，基于证明实验）**：应用路径的吞吐上限由"批次大小 × 每批 force 成本"决定，而**批次大小 = 在途并发数（同步 ACK 一次一单）**。证明实验（`WalBatchLimitProofTest`）：全部在途（不 join）时批次打满 maxBatchSize=200、吞吐 19,289 条/s；并发梯度 16/64/256 一次一单时批次 P50=16/64/200、吞吐 3,276/13,213/**35,127 条/s**（256 并发时**等于直接 appendBatch 水平**）。因此**台阶 1 的下降不是必须的**：提高真实并发即在途自然消除；代码侧 maxBatchSize 一直生效，无缺陷。台阶 2（链路开销）已从 30% 压到 ~10%（剩余为 caller 唤醒提交延迟等固有调度）。生产容量结论：**WAL 不是高并发场景的瓶颈**（并发 ≥200 时与直接写入持平）；低并发时吞吐按并发线性受限，这是同步 ACK 语义的固有属性。

### 2026-08-23 长时稳定性与恢复一致性验证（≥2 分钟）

对已采纳的改造（批内合并写入、批次封口窗口动态化）做了 **130 秒长时压测 + 重启恢复一致性校验**（`LocalFileWalBenchmarkTest#measuresLongRunningGroupCommitStabilityAndRecovery`，分批生成释放内存、64 caller 一次一单、关闭后重新打开同一 WAL 目录恢复扫描）：

```
long-wal-stability count=1,330,000 elapsedMs=130,335 throughputPerSecond=10,204
recovered=1,330,000 minLsn=100000001 maxLsn=101330000 shardMonotonic=true
walBytes=1.9GB commits=22,815 failures=0 maxBatch=64
```

验证结论：
- **稳定性**：130 秒连续写入吞吐稳定在 ~10,200 条/s（与短时 10,427 一致，无长跑退化），**0 失败、0 队列满/背压**，批次 P50/max=64 无漂移。
- **恢复一致性**：关闭后重新打开，恢复扫描逐条读取**全部 1,330,000 条（= 提交数，零丢失）**，**每个分片内 LSN 严格单调递增（无乱序/重复）**，CRC 全部通过（`readRecord` 校验失败即抛错）。
- **安全性审查**：合并写入的记录格式与单条写入完全一致（MAGIC/VERSION/length/LSN/payload/CRC 每记录完整），恢复的坏尾截断逻辑未动；批次封口窗口只是聚合启发式，Future 仍在 `force(true)` 后完成；容量预留/磁盘保护/GC 语义未动。`FileWalRepositoryTest`（损坏截断、双段并发追加恢复）与全量回归 212 测试 0 失败。

### 2026-08-23 追加优化尝试与结论（批次/刷盘空间是否耗尽）

对"批次大小与刷盘次数是否还有优化空间"做了三个方向的实验，结论如下：

1. **批内合并写入（已采纳）**：原 `writeRecord` 逐条 `file.write`（每记录一次系统调用），改为整个批次拼接为一个 ByteBuffer 一次 write 循环。同一磁盘上 append 从约 5.3ms/批降到约 4.5ms/批，应用 Group Commit 从 10,536 提升到约 10,957 条/s（+4%）。写入本身只占批次成本的 ~10%，收益有限但确定。
2. **序列化/刷盘双缓冲流水线（已回退）**：把通道拆为"聚合线程（批次形成 + 预序列化）"与"刷盘线程（写 + force）"两阶段重叠。**实测批次从 64 碎化为 7~9、吞吐降至 4,843 条/s**。根因：一次一单的同步 ACK 负载下，caller 只在 Future 完成（force 结束）后才提交新请求，force 期间队列无积累；聚合线程不阻塞在 force 上反而过早 drain 小批，破坏了"批次大小 = 一个 force 周期内的在途积累"（单线程 force 阻塞天然完成积累）。**结论：本负载形态下多线程流水线不成立，已回退单线程**（`FileWalRepository.appendSerialized` 预序列化基础设施保留，供未来其他负载形态使用）。
3. **force(true)→force(false)（fdatasync）**：预分配段文件大小后追加写不再改变文件 size，理论上 fdatasync 可跳过元数据刷盘。**本开发机为 macOS，无 `fdatasync` 系统调用（fsync 即 fdatasync 语义），无法在本机验证差异**；该方向只在 Linux 目标环境有意义，需在目标机上用 `appendSerialized` + 预分配段做 A/B 后再决定，避免无证据改动。

**最终结论（批次与刷盘空间的真实边界）**：
- 批次大小由在途并发决定，无法通过代码突破（同步 ACK 语义）；增大 linger 只会增加延迟不增加批次（在途耗尽）。
- 每批刷盘成本中 force（fsync）占绝对主导（~4ms/批），写/序列化/预检合计 <1ms；合并写入已把后者压到极限。
- 剩余可执行方向只有两个，且都依赖环境：① Linux 目标机上验证 fdatasync + 预分配；② 更高真实并发负载下批次自然增大（吞吐与并发线性增长直到 force 成为单点）。

---

## 2026-11-22 幂等/防抖/终态优化与全链路真实 HTTP 压测

### 环境与配置快照

| 项目 | 测试实况 |
|---|---|
| 主机与 OS | Apple M4 Pro（14 核，48 GB 内存，arm64 macOS） |
| JVM 与模式 | GraalVM JDK 21，`-Xms1g -Xmx2g`，`storage-ack-mode=ASYNC` |
| 核心参数 | `nodeCount=1`，`worker-count=32`，`wal-channel-count=4`（`batch=200`, `linger=5ms`），`async-start-bypass-worker=true`，`Hikari=100` |
| 外部依赖实况 | 局域网 MySQL（`192.168.31.11:3306`，真实异步批量刷盘 + V20 唯一键迁移）；Redis `192.168.31.11:6379` 优化前不可达触发 `4,532` 次连接失败警告，优化后 TCP connect P50/P95 = `5.07/9.39 ms` 且主链路 Redis 错误降为 `0` 次 |
| 原始结果落盘 | 优化前 `perf/results/e2e-stress-20261122-153457.json`；优化后 `perf/results/e2e-stress-20261122-154934.json` |

### L1 / L2 组件与幂等微基准

1. **既有基线复测（同机 GraalVM 21）**：
   - `ThroughputAcceptanceTest`（16 Worker，1 万条）：**`202,106.97 ops/s`**（`49.48ms`）
   - `EngineOptimizationBenchmarkTest`：Holder 热读 **`6,708,404 ops/s`**；`queuedCount()` vs 全分片扫描 **`2,413.20x`**
   - `LocalFileWalBenchmarkTest`（`3000/64/1ch/batch=200/linger=2ms`）：组件直写 **`28,290.66 条/s`**；应用 Dispatcher **`4,504.73 条/s`**（`batchP50=64`）
   - `WalBatchLimitProofTest`：256 并发 **`28,517.93 条/s`**；全在途 **`30,464.82 条/s`**
2. **`IdempotencyDefenseBenchmarkTest`（64 并发，4 通道真实文件 WAL）**：
   - **发起路径**：无 `businessKey` 基线 `3,612.67 TPS`（P50 `17.14ms`）；有 `businessKey` 优化后锁前只查纯内存，**DB `findByBusinessKey` 从 2×/单 降为 1×/单**——1ms RTT 口径 `1,616.98 → 3,034.62 TPS`（P50 `29.64 → 20.03ms`），10ms RTT 口径 `1,092.74 → 1,546.55 TPS`（P50 `53.90 → 39.01ms`），缓存复用命中 **`1,980,116 TPS`**；
   - **2s 本地防抖过滤**：优化后放行 **`84,355.00 TPS`**（P50 `0.06ms`），429 快速拦截 **`88,398.21 TPS`**（P50 `0.07ms`）；
   - **审批任务 `PENDING` + 批内防重校验**：5 万次 5 人会签 **`436,617.67 ops/s`**（`2.29 μs/次`）。

```bash
# L1/L2 复测命令
JAVA_HOME=/Library/Java/JavaVirtualMachines/graalvm-21.jdk/Contents/Home \
WORKFLOW_RUN_LOCAL_WAL_BENCHMARK=true \
mvn test -DargLine="-javaagent:/Users/renk/.m2/repository/net/bytebuddy/byte-buddy-agent/1.17.6/byte-buddy-agent-1.17.6.jar" \
-Dtest="IdempotencyDefenseBenchmarkTest,WalBatchLimitProofTest"
```

### L3 真实 HTTP 全链路 A/B 对照（100% 成功率，0 错误，0 死信）

> 测试流程：`serial`（`start → approve(COUNTERSIGN[0]) → end`）与 `long8`（8 级串行审批节点）；`reject-to-node` 先推进到 `n2` 后退回 `n1`；`jump-to-node` 从 `n1` 跳审到 `n4`。全部场景通过 keep-alive 长连接发射，服务端真实写入 WAL 并异步批量刷入局域网 MySQL。

| 场景（并发） | 样本数 | 优化前 TPS | 优化后 TPS | 吞吐变化 | 优化前 P50 → 优化后 P50 | 优化后 P95 / P99 (ms) | 优化后峰值 CPU / 内存 |
|---|---:|---:|---:|---:|---:|---|---:|
| `start`（无 `businessKey`，c=32） | 1,000 | `1,098.0` | **`1,557.7`** | **+41.9%** | `26.1 → 19.6 ms` | `28.9 / 32.2` | 296.8% / 901.6 MB |
| `start`（无 `businessKey`，c=64） | 1,000 | `1,447.5` | **`3,078.3`** | **+112.7%** | `39.6 → 18.6 ms` | `30.6 / 35.8` | 309.2% / 906.1 MB |
| `start`（无 `businessKey`，c=100） | 1,000 | `1,370.9` | **`3,684.5`** | **+168.8%** | `64.1 → 24.3 ms` | `33.3 / 38.6` | 364.1% / 917.3 MB |
| `start`（唯一 `businessKey`，c=64） | 1,000 | `465.5` | **`760.0`** | **+63.3%** | `110.7 → 79.9 ms` | `116.2 / 133.0` | 364.1% / 997.1 MB |
| `start`（`businessKey` 复用，c=64） | 1,000 | `3,095.8` | **`9,052.2`** | **+192.4%** | `18.7 → 3.4 ms` | `8.5 / 12.9` | 115.5% / 1050.8 MB |
| `approve`（审批通过→end，c=32） | 1,000 | `235.8` | **`1,027.8`** | **+335.9%** | `132.1 → 30.1 ms` | `41.9 / 47.7` | 227.9% / 1057.1 MB |
| `approve`（审批通过→end，c=64） | 1,000 | `303.9` | **`1,556.3`** | **+412.1%** | `203.0 → 38.9 ms` | `51.6 / 59.1` | 211.6% / 1158.2 MB |
| `reject`（驳回→end，c=64） | 600 | `735.6` | **`1,549.1`** | **+110.6%** | `80.1 → 38.9 ms` | `48.1 / 52.1` | 210.1% / 1161.5 MB |
| `reject-to-node`（退回 `n2→n1`，c=64） | 600 | `1,077.5` | **`1,522.4`** | **+41.3%** | `53.3 → 39.7 ms` | `52.5 / 57.4` | 228.4% / 1234.3 MB |
| `jump-to-node`（跳审 `n1→n4`，c=64） | 600 | `1,125.0` | **`1,318.2`** | **+17.2%** | `51.6 → 45.9 ms` | `68.9 / 77.9` | 199.7% / 1235.5 MB |
| `transfer`（转办，c=64） | 600 | `1,057.3` | **`1,443.7`** | **+36.5%** | `57.2 → 39.5 ms` | `53.3 / 60.8` | 203.9% / 1282.4 MB |
| `add-sign`（后加签，c=64） | 600 | `1,075.5` | **`1,525.8`** | **+41.9%** | `55.1 → 39.2 ms` | `51.9 / 56.1` | 189.8% / 1283.9 MB |
| `withdraw`（撤回，c=64） | 600 | `703.7` | **`1,385.1`** | **+96.8%** | `85.6 → 41.2 ms` | `61.5 / 66.8` | 183.4% / 1285.2 MB |
| `GET /instances/{id}/status`（5s, c=64） | 76,849 | `12,784.5` | **`15,011.2`** | **+17.4%** | `4.1 → 3.6 ms` | `9.9 / 14.5` | 183.4% / 1315.4 MB |
| `GET /instances/{id}`（5s, c=64） | 53,783 | `7,239.8` | **`10,648.9`** | **+47.1%** | `1.5 → 0.7 ms` | `33.4 / 47.4` | 170.6% / 1319.0 MB |
| `GET /tasks/pending-feed(500)`（5s, c=64） | 19,169 | `2,483.0` | **`3,714.9`** | **+49.6%** | `20.8 → 13.2 ms` | `43.3 / 91.2` | 50.5% / 1321.4 MB |
| `GET /instances/{id}/tasks`（5s, c=64） | 5,396 | `1,055.6` | **`1,064.3`** | +0.8% | `65.0 → 66.0 ms` | `91.8 / 114.2` | 64.7% / 1319.5 MB |

在线防线验收（优化前后均 `3/3 PASS`）：
- 同体不同 `X-Request-Id` 2 秒内重复 POST → 返回 HTTP `429 / WF-1053`；
- 相同 `businessKey` 发起重试 → 复用同一 `instanceId`；
- 已完成任务换新 `commandId` 二次审批 → 返回 HTTP `409`。

### 优化归因与现网参考上限

1. **优化 A（`businessKey` 单次查库 + 变量预热）**：锁外只查 `Caffeine + PendingChangeStore` 内存，把全新 `businessKey` 的 DB SELECT 从 2 次降为 1 次；并在启动后置步骤预热 `startupVariableCache` 与 `formVariablePresenceCache`，避免首次带变量审批冷回源。
2. **优化 B（单机直走本地 + 5s Redis 冷却期）**：`nodeCount <= 1` 时请求指纹防抖和 `businessKey` 幂等不绑定 Redis；多节点模式的 `RedisRequestDeduplicationStore` 与 `LocalFirstIdempotencyStore` 统一增加 5 秒故障冷却与本机 Caffeine 原子抢占，消除断连时的同步阻塞与 WARN 日志放大。
3. **优化 C（剔除终态命令冗余查询）**：`KernelCommandSubmitter` 在实例终态或无排他/包容网关时跳过 `reassessPendingGateways`；线性单 Token 定义进入终态时跳过 `executionTokenRepository.findByInstanceId`，使 `approve / reject / withdraw` 吞吐全部收敛至与其它写操作同一梯队（`1,385 ~ 1,556 TPS`）。
