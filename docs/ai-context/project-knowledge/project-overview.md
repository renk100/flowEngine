# 项目概述 (Project Overview)

> **知识状态**: `APPROVED`  
> **适用范围**: 全项目通用  
> **最后修订**: 2026-11-21  

---

## 1. 项目定位与核心使命

`flowEngine` 是一款面向高吞吐企业级业务场景的高性能工作流与审批引擎。其核心目标是在保证极端高并发写入（上万 TPS 压测基线）、同实例绝对强一致性、崩溃可恢复的前提下，提供灵活、易扩展、无锁并发的流程编排与人工审批能力。

与传统重型 BPMN 引擎（如 Flowable、Camunda）不同，`flowEngine` 针对现代微服务与云原生架构重新设计了成本结构：
- **剥离全局数据库事务锁**：消除基于数据库悲观锁或大事务的审批推进瓶颈；
- **重构持久化写入路径**：引入 WAL（Write-Ahead Logging）先行确认与 WriteBuffer 异步批量落库；
- **分片单写者串行**：在应用层通过 4096 虚拟分片消除同实例并发竞态；
- **不可变编译蓝图**：流程定义在发布期一次性编译为不可变快照，运行时执行零解析开销。

---

## 2. 六大架构核心支柱

1. **不可变编译制品 (Immutable CompiledDefinition)**  
   流程定义 DSL (JSON) 在发布期经过规范化（Normalize）、语义检查（SemanticCheck）和图优化（GraphOptimize）流水线，产出不可变 `CompiledDefinition`（包含执行图、跳转表、汇聚依赖、能力表）。运行时所有实例共享该快照，零锁读取，彻底杜绝“改动定义影响存量实例”与“并发修改配置”的风险。

2. **虚拟分片单写者串行 (Serial Shard Single-Writer)**  
   系统内置 4096 个虚拟分片（Shard）。任何针对实例的命令均根据 `instanceId` 进行 Hash 分片并进入对应 FIFO 队列。每个分片同一时刻由且仅由一个 Worker 线程执行（CAS 调度调度标志），从架构结构上杜绝了同实例的并发竞争，消除了乐观锁频繁冲突与重试开销。

3. **纯净节点执行器与统一 Token 内核 (Pure NodeExecutors & Unified Token Kernel)**  
   严格分离“业务决策”与“流程推进”：
   - `NodeExecutor`（节点执行器）只根据当前上下文产出变更意图（`ChangeSet`）与推进信号（`KernelSignal`），严禁直接访问数据库或修改 Token 树；
   - `DefaultWorkflowKernel`（工作流内核）负责解释信号、推进/派生/合并 `ExecutionToken`、控制调用链深与自环防护；
   - 两者之间纯内存计算，无任何 I/O 与阻塞调用。

4. **原子状态信封 (Atomic ChangeSet Envelope)**  
   节点推进所产生的所有状态变更（实例状态、节点状态、任务变更、流程变量、审计日志、Outbox 事件、Token 快照）被统一封装进单一 `ChangeSet` 中，作为持久化与重放的最小原子单元，确保“要么全成、要么全不成”。

5. **WAL 先行持久化与批量落库 (WAL-First & Async WriteBuffer)**  
   写路径遵循“先记账、再确认、异步落库”：
   - 内存生成 `ChangeSet` 后追加至 WAL 日志文件并执行 `fsync`（唯一客户端 ACK 等待点）；
   - WAL 确认后即可向客户端返回 HTTP 200；
   - 后台 `WriteBuffer` 将已持久化的 `ChangeSet` 按分片批量刷新至 MySQL，大幅摊销数据库随机写和事务开销。

6. **确定性重放与崩溃恢复 (Deterministic Replay & Crash Recovery)**  
   `RecoveryOrchestrator` 读取各分片已落库的最大 LSN（`shard_flush_offset`），自动拉取并回放 WAL 中未刷盘的 `ChangeSet`，幂等恢复 Token 树与 Join 汇聚到达状态。恢复过程只重放状态变更，不重新执行业务决策。

---

## 3. 技术栈与运行基线

| 维度 | 技术选型 | 说明 |
|---|---|---|
| **核心语言与框架** | Java 21, Spring Boot 3.5.3 | 充分利用虚拟线程/现代并发构件与 Record 不可变语义 |
| **ORM / 数据访问** | MyBatis Spring Boot Starter 3.0.4 | 批量 Insert/Update，完全受控的高性能 SQL |
| **持久化数据库** | MySQL 8.x / MariaDB 10.11 | 生产与本地开发基线；Flyway 纳管 Schema 迁移 |
| **分布式路由与缓存** | Redis (Spring Data Redis) | 分布式任务路由反查索引与共享幂等存储 |
| **本地高性能缓存** | Caffeine | 本地 L1 ExecutionToken 缓存、定义注册表、节点状态 Holder |
| **连接池** | HikariCP | 默认最大池 100，支持高并发连接复用 |
| **API 文档与契约** | SpringDoc OpenAPI (Swagger UI 2.8.9) | `/swagger-ui.html` 提供只读接口元数据 |
| **架构可视化** | Archify (specs/*.json) | 规范驱动的矢量与自包含 HTML 架构图集 |

---

## 4. 关键配置参数与默认生产基线

配置集中在 `src/main/resources/application.yml`，关键参数基线如下：

```yaml
workflow:
  shard-count: 4096                     # 虚拟分片总数（Hash 取模基数）
  worker-count: 32                      # 处理分片命令的并发 Worker 线程数
  subprocess-max-depth: 8               # 子流程嵌套最大深度（防无限递归）
  command-queue-capacity: 8000          # 命令队列总容量，满载触发 WF-3501 背压
  instance-command-quota: 32            # 单实例最大排队上限
  wal-channel-count: 4                  # WAL 多通道并发 Group Commit 通道数
  wal-batch-size: 200                   # WAL 每次合并提交最大条数
  wal-linger-ms: 5                      # WAL 提交攒批最大等待窗口 (ms)
  storage-ack-mode: ASYNC               # 默认 ASYNC (WAL 确认即 ACK)
  async-start-bypass-worker: true       # 启动新实例绕过 Worker 排队直达内核优化
  write-buffer-flush-size: 200          # MySQL 批量刷库条数
  write-buffer-flush-linger-ms: 50      # MySQL 批量刷库最大延迟 (ms)
  write-buffer-cross-shard-enabled: true # 允许跨分片聚合批量写入 MySQL
```

---

## 5. 核心业务价值与权衡边界

### 适合场景 (Sweet Spots)
- **企业核心审批流**：会签、或签、比例签、转办、加签（前加签/后加签）、退回、跳审、撤回。
- **高并发工单推进**：每秒数万单并发创建与推进，突发洪峰平滑削峰。
- **复杂 DAG 与并行流转**：并行网关、条件网关、包容网关、动态计数汇聚网关。
- **嵌套子流程**：内联片段作用域与独立子流程实例协调。

### 代价与不适用场景 (Trade-offs & Anti-patterns)
- **单实例极限高频操作**：由于单写者串行机制，同一实例每秒并发数百次写操作会被强制排队，单实例高频场景需拆分业务单据。
- **纯数据库直接读取刚写入数据**：由于 WriteBuffer 异步落库窗口（通常 50ms 以内），写后直接使用非引擎管控的纯原生 SQL 查 MySQL 存在可见性延迟；必须通过引擎提供的强一致查询接口（叠加内存 Holder/待落库视图）。
