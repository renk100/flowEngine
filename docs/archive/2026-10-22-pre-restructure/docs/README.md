# Workflow Engine（流程引擎）——设计思想、运行机制与二次开发指南

> 本 README 不是普通项目介绍，而是一份**"项目设计思想 + 架构理念 + 运行机制 + 源码教学 + 二次开发指南"**。
> 目标：让未参与本项目开发的资深开发人员，仅凭本文建立完整系统心智模型——理解项目为什么这样设计、
> 系统如何运行、核心机制如何实现，并能独立阅读、调试、维护与二次开发源码。
>
> **事实依据**：本文全部内容以当前实际代码为唯一事实依据（274 个主类 / 82 个测试类逐包核对），
> 标注的 Class/Method/配置/表结构均与源码一致；无法确认的内容明确标记为「规划中」或「未实现」。
> 所有图为真实调用关系导出，不虚构架构。

---

## 快速开始（5 分钟）

```bash
docker compose up -d          # 启动 MariaDB + Redis + 应用（Flyway 自动建表/迁移）
# 控制台:  http://localhost:8080
# OpenAPI: http://localhost:8080/swagger-ui.html
# 集群身份: http://localhost:8080/api/v1/cluster/identity
```

本地源码运行（JDK 21 + Maven）：

```bash
docker compose up -d mariadb redis   # 只起依赖
mvn spring-boot:run                   # Flyway 自动迁移；WAL 落在 ./data/wal
```

**连接自有数据库（不改动入库配置）**：在项目根目录创建 `application-local.yml`（已在 .gitignore 中，不会提交），
Spring Boot 启动时自动导入并覆盖默认值：

```yaml
spring:
  datasource:
    url: jdbc:mysql://<你的库地址>:3306/flow_engine?useUnicode=true&characterEncoding=utf8&serverTimezone=UTC
    username: root
    password: <你的密码>
  data:
    redis:
      host: <你的 Redis 地址>
      password: <你的密码>
```

环境变量（`WORKFLOW_DB_HOST/_PASSWORD` 等）优先级高于该文件，二者可混用。

最小验证：

```bash
# 1) 发布一个 start -> approve -> end 的定义
curl -s -X POST localhost:8080/api/v1/definitions/deploy -H 'Content-Type: application/json' -d '{
  "keyName":"demo","name":"演示流程","definitionJson":"{\"processDefId\":0,\"version\":1,\"startNodeKey\":\"start\",\"nodes\":[{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"approve\"}]},{\"key\":\"approve\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[0],\"edges\":[{\"target\":\"end\"}]},{\"key\":\"end\",\"type\":\"END\",\"edges\":[]}]}"
}'
# 2) 发起实例（返回 instanceId）
curl -s -X POST localhost:8080/api/v1/instances/start -H 'Content-Type: application/json' \
  -d '{"processDefId":<上一步返回的id>,"definitionVersion":1,"startedBy":88,"variables":{}}'
# 3) 查询任务并审批（taskId 从 /instances/{id}/tasks 获取）
curl -s -X POST localhost:8080/api/v1/tasks/<taskId>/approve -H 'Content-Type: application/json' \
  -d '{"commandId":"demo-1","opinion":"ok"}'
```

多节点部署（静态分片 + 归属路由 + 节点心跳）见 [docs/multi-node-deployment.md](docs/multi-node-deployment.md)。

---

## 目录

1. [项目背景与建设目标](#1-项目背景与建设目标)
2. [核心问题与设计哲学](#2-核心问题与设计哲学)
3. [整体架构](#3-整体架构)
4. [系统运行脉络](#4-系统运行脉络)
5. [核心运行模型与状态机](#5-核心运行模型与状态机)
6. [核心业务场景源码教学](#6-核心业务场景源码教学)
7. [核心机制源码详解](#7-核心机制源码详解)
8. [模块与核心 Class 索引](#8-模块与核心-class-索引)
9. [数据结构与数据库表设计](#9-数据结构与数据库表设计)
10. [配置项全表](#10-配置项全表)
11. [API 速览](#11-api-速览)
12. [错误码与词汇表](#12-错误码与词汇表)
13. [测试体系](#13-测试体系)
14. [性能实测与优化记录](#14-性能实测与优化记录)
15. [使用指南](#15-使用指南)
16. [已知边界与规划中能力](#16-已知边界与规划中能力)
17. [二次开发指南](#17-二次开发指南)

---

## 1. 项目背景与建设目标

### 1.1 项目解决什么问题

传统工作流引擎（Activiti/Flowable 等）以"**每次命令一个同步数据库事务**"为执行模型：

- 一条审批命令 = 一次 MySQL 事务（行锁 + 多表写入 + 提交），跨网络 RTT 约 10ms+；
- 吞吐被数据库事务与行锁钉死（数百 TPS 即遇瓶颈）；
- 高并发下锁等待、死锁重试、长事务放大延迟。

本项目要解决的核心问题：**在保证"命令不丢、状态可恢复、并发语义正确"的前提下，把流程审批类业务的命令吞吐推到数千 TPS**，同时保持事务性工作流引擎的完整业务语义（会签/或签/网关/子流程/超时/撤回等）。

### 1.2 建设目标

| 目标 | 当前实测（见 §14） |
|---|---|
| 命令吞吐：多节点多人审批链持续 1500+ TPS | approve **1584.8 TPS**（120s 持续，100% 成功，p99 307ms） |
| 正确性：会签/或签/比例签、四类网关、子流程、超时、回签/跳转/撤回、转办/加签 | 67 场景 E2E 套件（ComprehensiveFlowSuiteTest，见 §13） |
| 可恢复：WAL 重放 + 乐观锁 CAS + 死信隔离，重启零丢失 | RecoveryOrchestrator + LocalFileWalBenchmark 130s 崩溃恢复验证 |
| 可扩展：分片键空间 4096、多 WAL 通道、跨分片批量落库、redis-cluster 兼容 | 见 §7.3 / §7.1 |

### 1.3 定位与边界

- **单体服务**：Spring Boot 应用，可横向部署多节点（`node-count` 配置），分片静态归属；
- **部署形态**：Java 21 / Spring Boot 3.5.3 / MySQL 8.x / Redis（生产 redis-cluster）；
- **系统边界**：
  - 不提供 BPMN 建模器/设计器（使用 JSON DSL，见 §15.2）；
  - 不提供独立的调度集群（定时任务为进程内 JobScheduler）；
  - 跨节点强一致依赖 Redis 原子操作（幂等抢占）+ WAL 重放（恢复），存在跨节点最终一致窗口（见 §16）。

---

## 2. 核心问题与设计哲学

### 2.1 核心抽象：ChangeSet（一切变更的信封）

系统最核心的抽象是 `com.workflow.changeset.ChangeSet`——**一次命令产生的全部业务变更的不可变信封**：

```
一次命令 → Kernel 调度链 → 节点运行时（NodeRuntime） → ChangeSet
         ├─ 任务状态变更（TaskStatusChange，带乐观锁版本）
         ├─ 节点终态变更（NodeStatusChange）
         ├─ 新任务（NewTask）/ 加签转办关系（TaskRelationChange）
         ├─ 实例启动/状态变更（InstanceStartChange / InstanceStatusChange）
         ├─ 审计（AuditEntry）/ 事件（EventChange）/ 变量（FormVariableChange）
         ├─ 定时任务（ScheduledJobChange）/ 流转记录（TransitionLogChange）
         ├─ Join 到达（JoinArrivalChange）/ 子流程意图（SubProcessLaunchChange）
         └─ Execution 快照（executionSnapshots）
```

ChangeSet 贯穿系统全生命周期，是三条链路的统一单位：

```
命令链路：Kernel 生成 → WAL 持久化（fsync）→ 内存态发布 → ACK
落库链路：WAL 确认后 → WriteBuffer 分片队列 → 跨分片聚合 → Sink 单事务批量写
恢复链路：启动时按分片检查点重放未落库 ChangeSet → WriteBuffer 补刷
```

**为什么这样设计**：把"业务变更"与"持久化时机"解耦。命令只负责生成不可变变更集；WAL 决定何时对外确认；Sink 决定何时落库；恢复保证最终一致。任何一个环节都可以独立演进而不破坏其他环节的语义。

### 2.2 设计哲学：四个不可违背的不变量

1. **命令必须先持久化（WAL）再对外确认**（`KernelCommandSubmitter.submitDirect` → `durableCommitter.submit(changeSet).join()` 是唯一 ACK 等待点）。客户端收到成功响应即代表命令已 durable，不因进程崩溃丢失。
2. **业务状态落库可延迟但不可乱序**：同一实例的命令按分片串行执行（`ShardWorkerPool.SerialShard` FIFO），WAL 顺序即落库顺序；乐观锁版本 CAS（`updateStatusesIfVersionMatch` / `batchUpdateStatusesIfCurrent`）保证并发收敛。
3. **内存态只服务一致性读与后续命令，不承担持久化责任**：Holder/L1/路由/待办源任何缓存丢失都能从 WAL/DB 重建。
4. **派生数据允许最终一致**：路由索引、幂等结果副本、待办任务源——本节点立即可见，跨节点由 DB 兜底/重放补齐。

### 2.3 关键技术方案与取舍

| 决策 | 选择 | 解决什么问题 | 代价/边界 |
|---|---|---|---|
| 持久化模型 | **本地文件 WAL（fsync）+ 异步 MySQL 镜像** | MySQL 事务 RTT（~10ms+）远高于批 fsync（~4ms/批）；WAL 是 ACK 边界 | 崩溃后未落库窗口由恢复补齐；MySQL 与 WAL 短暂不一致（已确认语义） |
| 并发模型 | 4096 分片键空间 + 32 Worker，**per-instance 串行** | 实例内命令顺序 = 无锁的正确性来源；实例间并行 | 单实例吞吐有上限；热点实例靠配额让出（§7.3.3） |
| 分片哈希 | **MurmurHash3 fmix64**（`ShardHash`） | Long.hashCode 对雪花 ID 聚集严重（实测 4 万实例仅落 72/4096 分片） | 存量数据需按新哈希迁移检查点（§16） |
| 落库 | 异步批量（跨分片 32 ChangeSet/256 实体/50ms/4 并发） | 与 SQL 网络 RTT 解耦：每批固定 ~14 次 SQL 而非逐条 | 落库滞后窗口（<500ms）需查询侧叠加内存态 |
| 幂等 | **本地 L2（Caffeine）+ Redis 原子抢占 + 异步固化** | 跨节点互斥必须 Redis EVAL；结果副本可异步最终一致 | 跨节点重试在异步窗口内返回 WF-1052（可重试）；双执行边界与原同步设计等价（§7.4） |
| 路由 | 本地 Caffeine 优先 + Redis 副本 + **DB 兜底** | 路由是可重建派生数据；DB 兜底保证正确性 | Redis 副本滞后时跨节点路由多一次 DB 读 |
| 恢复 | 启动时按分片检查点重放未落库 WAL | 命令已 ACK 未落库的窗口由恢复补齐 | 恢复期间拒绝以不完整状态启动（fail-closed） |
| 冲突 | 乐观锁版本 CAS + 业务竞争收敛 + 死信隔离 | 异步落库的并发写入冲突是常态，需分类处理 | 收敛=丢弃被覆盖的变更（业务上已被后命令取代） |

### 2.4 失败分类处理（§7.3 代码路径）

```
落库失败
 ├─ 瞬时故障（RetryableStorageException/TransientDataAccessException/SQLTransientException）
 │     → retainForRetry：重试桶，等待下一 flush 事件驱动
 ├─ 乐观锁冲突（MyBatisStorageSink.OptimisticConflictException）
 │     → bisectAndAcknowledgeExpectedConflict：二分定位 → acknowledgeExpectedConflict
 │       （仅 markFlushed + 推进检查点，不标记实例异常、不当坏数据）
 └─ 其余未知异常
       → bisectAndIsolate：二分到单条 → moveToDeadLetter
         （dead_letter 插入 + pending_change markDead + instance_flag 标记错误摘要）
```

**核心原则：已获 WAL 确认的变更集绝不静默丢弃**（WriteBuffer.flushShard catch 防御性 retainForRetry；恢复重放队列满 flushShard 重试 2 次仍失败则阻止启动）。

---

## 3. 整体架构

### 3.1 技术栈

| 层 | 选型 | 版本 |
|---|---|---|
| 语言/框架 | Java 21 / Spring Boot | 3.5.3 |
| Web | spring-boot-starter-web（Tomcat，max-threads 512） | — |
| ORM | mybatis-spring-boot-starter（注解 Mapper，无 XML） | 3.0.4 |
| 数据库 | MySQL 8.x（mysql-connector-j） | 9.2.0 |
| Redis | spring-boot-starter-data-redis（Lettuce；生产 redis-cluster） | — |
| 本地缓存 | Caffeine（Holder/L1/路由/幂等 L2/待办源） | Boot BOM 管理 |
| 打包 | spring-boot-maven-plugin（可执行 fat jar） | — |

### 3.2 分层架构总览

```mermaid
flowchart TB
    subgraph 入口层
        AC[ApprovalController<br/>7 个操作端点]
        WC[WorkflowInstanceController<br/>start/查询]
        TC[TaskQueryController<br/>任务查询/pending-feed]
        IG[IdempotencyGuard<br/>LocalFirstIdempotencyStore]
        DR[DefaultCommandResolver<br/>AsyncRouteIndex 路由补全]
    end
    subgraph 执行层
        SW[ShardWorkerPool<br/>32 Worker × 4096 分片 SerialShard FIFO]
        KS[KernelCommandSubmitter.submitDirect<br/>校验/背压/终态拒绝/水合/调度/ACK/发布]
        K[DefaultRuntimeKernel<br/>dispatch → schedule 自动流转链]
        NR[DefinitionScopedNodeRuntimeRouter]
        N[Start/Approval/Gateway/SubProcess/<br/>MultiInstance/Automatic/End]
        PP[ApprovalPlanner + 签核策略<br/>DefaultExecutor Intent→ChangeSet]
    end
    subgraph 持久化层
        WAL[FileWalRepository<br/>4 通道 GroupCommit 自适应窗口]
        WB[WriteBuffer<br/>分片队列/跨分片聚合/失败三分]
        SK[MyBatisStorageSink<br/>单事务 applyBatch ~14 SQL]
        RC[RecoveryOrchestrator<br/>启动重放 + Join 重建]
        GC[WriteBuffer.garbageCollectWal<br/>按 DB 检查点回收 WAL 前缀]
    end
    subgraph 内存态
        HO[NodeStateContainerManager<br/>Holder + preRegisterReachable]
        L1[L1ExecutionRuntimeCache<br/>200k / 30min]
        RS[RuntimeStateCache<br/>待落库 ChangeSet 索引]
        PF[PendingTaskFeed<br/>待办任务源]
    end
    subgraph 后台服务
        JS[JobScheduler 500ms<br/>scheduled_job CAS 领取]
        ED[EventDispatcher 100ms<br/>Outbox CAS 两段式领取]
    end
    AC --> IG --> DR --> SW --> KS --> K
    K --> NR --> N --> PP
    K --> WAL -->|ACK| KS
    KS --> HO & L1 & RS & PF
    WAL --> WB --> SK
    RC --> WB
    JS --> K
    ED --> SUB[SubProcessCompletionListener] --> DR
    DB[(MySQL)] -.水合/兜底/镜像.-> HO & DR & SK & RC
    RD[(Redis)] -.EVAL/路由副本/幂等固化.-> IG & DR
```

### 3.3 模块划分原则

按**数据流方向**而非业务功能划分：

- `api`：HTTP 边界（DTO + Controller + 异常映射），不含业务逻辑；
- `changeset`：持久化信封（一切变更的数据结构）；
- `definition`：DSL 编译管线与不可变编译制品（运行时只读）；
- `runtime`：执行核心（kernel/worker/node/planner/executor/state/cache/subprocess/execution/ownership/metrics/model）；
- `wal` / `writebuffer`：持久化管线（WAL 与异步落库）；
- `recovery`：启动恢复；
- `event` / `job`：旁路系统（Outbox 事件、定时任务）；
- `resolver` / `infra`：命令路由与基础设施（幂等、Redis 异步写、ID 生成、连接池探针）；
- `instance` / `persistence`：实例服务与 MyBatis 仓库。

原则：**runtime 内部零数据库访问**（节点运行时/Planner/Executor/Kernel 均不碰 Mapper），所有持久化经 ChangeSet → WAL → Sink 单一路径——这是"异步落库"成立的前提。

### 3.4 启动顺序（真实时序，代码确认）

```mermaid
flowchart TD
    A[SpringApplication.run] --> B[Bean 创建即启动]
    B --> B1[JobScheduler.start<br/>500ms 轮询定时任务]
    B --> B2[EventDispatcher.start<br/>100ms 轮询事件 Outbox]
    B --> B3[WriteBuffer 构造器<br/>10s 周期 WAL GC]
    B --> B4[WalGroupCommitChannel 构造器<br/>每通道 1 个提交线程]
    A --> C[RecoveryOrchestrator @Bean initMethod=recover]
    C --> C1[replayUnflushedChanges<br/>按分片检查点重放 WAL→WriteBuffer]
    C --> C2[rebuildJoinArrivals<br/>join_arrival 表→kernel.seedJoinArrival]
    A --> D[ApplicationRunner]
    D --> D1[ProcessDefinitionBootstrap<br/>加载全部定义编译注册]
    D --> D2[subProcessOrphanReconciler<br/>补启动孤儿/补投恢复命令]
```

关键依赖：`recoveryOrchestrator` 先于 `ProcessDefinitionBootstrap` 执行（Bean initMethod 早于 ApplicationRunner）；恢复重放失败（队列满 flushShard 重试 2 次仍失败）→ `IllegalStateException` 阻止启动。

---

## 4. 系统运行脉络

### 4.1 一次审批命令的完整旅程

```mermaid
sequenceDiagram
    participant C as Client
    participant G as IdempotencyGuard
    participant RD as Redis
    participant R as DefaultCommandResolver
    participant RI as AsyncRouteIndex(本地Caffeine)
    participant DB as MySQL(路由兜底)
    participant W as ShardWorkerPool
    participant K as KernelCommandSubmitter
    participant KR as DefaultRuntimeKernel
    participant WAL as WalGroupCommitChannel
    participant M as 内存态(Holder/L1/路由/待办)
    participant WB as WriteBuffer→Sink(异步)
    C->>G: POST /tasks/{id}/approve (commandId)
    G->>RD: EVAL 原子抢占(PROCESSING, TTL 30min)
    G-->>C: 命中历史结果(幂等重试直接返回)
    G->>R: resolve(command)
    R->>RI: getTaskRoute(taskId)
    RI-->>R: 本地命中(instanceId,nodeId,executionId)
    R->>RI: miss → Redis GET → miss → DB 兜底 + 回填索引
    R->>W: submit(按 fmix64 分片入队 SerialShard)
    W->>K: drainOne → submitDirect
    K->>K: 权限/背压/终态实例拒绝/loadExecution/nodeState 水合
    K->>KR: kernel.schedule(nodeCommand)
    KR->>KR: ApprovalNodeRuntime.execute → ChangeSet+信号 → 自动流转链(深度≤16)
    K->>WAL: durableCommitter.submit(changeSet).join()
    WAL-->>K: fsync 确认(LSN)
    K->>M: 发布(节点状态/执行快照/路由/待办/实例状态)
    K-->>C: 成功 ACK
    K->>WB: offer(changeSet) [异步, 满不丢]
    WB->>WB: 跨分片聚合 → sink.writeBatches 单事务落库
```

**执行控制权**：HTTP 线程持有控制权直到 `durableCommitter.submit().join()` 返回（ACK）；随后控制权交还 HTTP 线程写响应；落库完全异步。**谁拥有执行控制权**：分片 Worker（`drainOne` 内执行 `submitDirect`）——同一实例的命令在分片队列 FIFO 中串行，保证顺序。

### 4.2 命令执行链路（`KernelCommandSubmitter.submitDirect`，五段式）

`submitDirect` 已重构为"五个阶段各一个私有方法 + `CommandContext` 承载跨阶段状态"，
便于单点阅读与排障（行为与旧版逐行等价，379 单测 + 102 功能断言回归验证）：

```
① validateCommand              权限（PermissionPolicy）→ 四路背压（WAL/WriteBuffer/DB 池）→ WF-3501
② loadCommandContext           rejectTerminalInstance（内存 Holder status 优先，缺失才读 DB）
                               → loadExecution（L1 executionId/instanceId → DB 兜底）
                               → 任务/超时命令"命令节点 == Token 位置"校验（过期命令防护）
③ loadAndValidateNodeState     nodeState = getOrHydrate（Holder → DB+WAL 增量）
                               → taskId 归属校验（Holder 陈旧时 DB+WAL 读修复一次）
                               → 节点终态校验 → 超时任务登记
   applyParentReturnTargetIfNeeded  子流程任务退回/跳转到主流程的目标识别（父定义校验）
   prepareResumeContext       SUB_PROCESS_RESUME 预决策（prepareResume）+ 回写变量并入变量帧
④ kernel.schedule(nodeCommand, mode)   SYNC=整链原子 / ASYNC=决策单元+激活意图
   postScheduleProcessing     执行快照 / prepareLaunches / propagateParentCompletion（实例终态判定）
                               / maybeEmitCompletionEvent（终态事件携带父目标）
                               / reassessPendingGateways（审批改量后重评估挂起网关）
⑤ commitChangeSet              durableCommitter.submit(changeSet).join()（唯一 ACK 等待点）
   persistAndPublish           L1 缓存 put（全部执行快照）→ writeBuffer.offer（满不丢，恢复补刷）
                               → runtimeStateCache.update（强一致读窗口）
                               → nodeStateContainerManager.publish + preRegisterReachable(深度8)
                               → routeIndex.putTaskRoute/putActiveNode + pendingTaskFeed.register/complete
```

### 4.3 实例发起链路（start，不经幂等 guard）

```
WorkflowInstanceController.start
  → WorkflowInstanceService.start
  → 解析定义（ProcessDefinitionRegistry.find）
  → kernel.schedule（START 节点 → JUMPED → 首审批节点激活）
  → 组装 ChangeSet（实例/当前节点/流转记录/新任务/事件/执行快照/子流程意图/路由/待办）
  → WAL durable → 内存态发布（Holder/路由/待办/实例状态 RUNNING）
  → ACK → 异步批量落库
```

设计要点：start 不经分片 Worker（`mysql-start-bypass-worker` 默认 true）或走旁路（`async-start-bypass-worker`），避免子流程递归启动占用分片 Worker 造成死锁；子流程实例启动放在**父 ChangeSet WAL 确认后**（防孤儿窗口，见 §6.5）。

### 4.4 系统命令链路（不经幂等 guard，防重复机制各不相同）

| 命令 | 触发 | 防重复机制 |
|---|---|---|
| SUB_PROCESS_RESUME | 子流程完成事件（Outbox → SubProcessCompletionListener） | 确定性 commandId（`sub-resume-{childId}`）+ 节点状态自然幂等 |
| TIMEOUT_TRIGGER | 定时任务（JobScheduler → TimeoutJobHandler） | scheduled_job CAS 领取 + 状态机（done/retry/abandoned） |
| 恢复重放 | 启动 RecoveryOrchestrator | 分片检查点前缀重放 + LSN 幂等（saveIfNewer/INSERT IGNORE） |

---

## 5. 核心运行模型与状态机

### 5.1 三层状态模型

系统维护三层状态，各有独立生命周期与持久化路径：

```
实例层   process_instance（RUNNING → COMPLETED/CANCELED）
  └─ Execution 层  execution_runtime（Token 树：ACTIVE/WAITING/JOINING/COMPLETED/CANCELED）
       └─ 节点层   node_aggregate（PENDING → APPROVED/REJECTED/JUMPED/VOIDED）
            └─ 任务层  task_instance（PENDING → APPROVED/REJECTED/TRANSFERRED/VOIDED/TIMEOUT）
```

### 5.2 Execution Runtime（Token 树，不可变模型）

`com.workflow.runtime.model.ExecutionRuntime` 是不可变 record，字段：

```java
record ExecutionRuntime(
    long executionId, Long parentExecutionId, List<Long> childExecutionIds,
    String currentNodeKey, TokenState tokenState, ScopeState scope,
    int joinCounter, int loopCounter, Long processDefId, int definitionVersion)
```

**Token 状态机**（`TokenState`）：

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: startRoot
    ACTIVE --> ACTIVE: moveTo(下一节点)
    ACTIVE --> WAITING: JOIN 未达阈值挂起
    ACTIVE --> JOINING: 分支进入 join 等待
    ACTIVE --> COMPLETED: END 节点收口/分支终态化
    WAITING --> ACTIVE: 子流程恢复/join 触发
    JOINING --> ACTIVE: merge 汇聚
    ACTIVE --> CANCELED: 撤回/实例终止
```

- `DefaultExecutionManager` 是 Token 树手术刀：`startRoot` / `fork`（每个 target 生成 child，父追加 childExecutionIds）/ `move` / `merge`（新 Token 走汇聚节点）/ `spawnScope`（子流程/多实例 Scope）；
- 每次操作生成**新快照**（不可变），配合 `last_applied_lsn` 做 `saveIfNewer` CAS（WF-3201）；
- **节点聚合 ID 契约**（`nodeIdFor`，公式在 5 处复制保持一致）：
  ```java
  long mixed = executionId * 1_000_003L + nodeKey.hashCode();
  return mixed == Long.MIN_VALUE ? Long.MAX_VALUE : Math.abs(mixed);
  ```

### 5.3 NodeState（节点内任务状态，位图压缩）

`com.workflow.runtime.state.NodeState`：

- **3-bit 位图**存储任务状态（`statusBitmap`，`STATUS_BITS=3`）：`bitIndex = ordinal*3`，跨 long 边界拆分写入两个 word；
- 双向索引 `ordinalToTaskId` / `taskIdToOrdinal`；`taskVersions`（**任务行独立乐观锁版本**，不能复用节点聚合版本）；
- `lastAppliedLsn`：防重放（`shouldSkip(lsn) = changeSetLsn <= lastAppliedLsn`）；
- 关键判定：`allDone() = taskCount>0 && completedCount==taskCount`（completedCount=非 PENDING 计数）；
- `addSignRelations`：加签完成度（`hasPendingAddSignTask` 门控提前终态）；
- `snapshot()` 深拷贝位图供查询线程无锁读；`copy()` 供 Planner 在隔离副本上评估策略。

**节点状态机**（`node_aggregate.status`）：

```mermaid
stateDiagram-v2
    [*] --> PENDING: 激活(assignees 建任务)
    PENDING --> APPROVED: 签核策略达成(会签全过/或签首过/比例达标)
    PENDING --> REJECTED: 策略达成(会签一拒/或签全拒/比例不达标)
    PENDING --> JUMPED: jump/reject-to-node 跳过
    PENDING --> VOIDED: withdraw 撤回
```

### 5.4 事务边界与 ACK 边界（核心设计）

**ACK 边界**（客户端"成功"的语义）由 `workflow.storage-ack-mode` 决定：

| 模式 | ACK 语义 | 实现 |
|---|---|---|
| ASYNC（默认） | **本地 WAL fsync 完成** | `AsyncPipelineCommitter`：`walDispatcher.submit → thenApply(writeBuffer.offer)` |
| MYSQL | **MySQL 事务提交完成** | `MySqlGroupCommitter`：`sink.writeBatches` 事务 COMMIT 后 complete future |

**精确时序**（ASYNC 模式）：

```
walFuture = walDispatcher.submit(changeSet)        // 入 WAL 通道
lsn = walFuture.join()                              // submitDirect 唯一 ACK 等待点
  └─ 成功 → 内存可见（L1/Holder/路由/待办）→ 响应返回
  └─ thenApply: writeBuffer.offer(changeSet)        // 只有 WAL 完成后才入落库队列
      └─ REJECTED_FULL 仅 WARN：WAL 已保证，恢复线程按检查点补刷
```

**关键不变量**：DB 落库不能先于 WAL 成功（`thenApply` 保证顺序）；WAL 确认后内存必可见（read-after-write）；落库滞后窗口由查询侧叠加 `runtimeStateCache` 弥补。

### 5.5 并发控制

| 层级 | 机制 |
|---|---|
| 实例内 | 分片串行（SerialShard FIFO），无锁正确性 |
| 节点/任务落库 | 乐观锁版本 CAS（`batchUpdateStatusesIfVersionMatch` CASE WHEN，行数不符整批回滚） |
| Execution 快照 | `saveIfNewer`（LSN 比较） |
| 实例状态 | `batchUpdateStatusesIfCurrent` |
| 幂等抢占 | Redis EVAL 原子往返 |
| Join 半汇聚 | 实例级键 + completedJoins 防重挂起 |
| 定时任务领取 | `SELECT ... SKIP LOCKED` + 条件 UPDATE CAS |

---

## 6. 核心业务场景源码教学

> 教学格式：业务场景 → 流程图 → 真实调用链 → 核心步骤 → 关键代码 → 数据与状态变化 → 设计原因。
> 全部调用链基于实际代码（`KernelCommandSubmitter` / `DefaultRuntimeKernel` / `ApprovalNodeRuntime` / `DefaultExecutor` 等）。

### 6.1 场景一：单人多节点审批链

**流程定义**（JSON DSL）：

```json
{"key":"start","type":"START","edges":[{"target":"approval1"}]}
{"key":"approval1","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[0],
 "edges":[{"target":"approval2"},{"target":"end","trigger":"REJECT"}]}
```

**调用链**：`POST /tasks/{taskId}/approve` → `ApprovalController.approve` → `IdempotencyGuard.guard` → `DefaultCommandResolver.resolve`（路由补全）→ `KernelCommandSubmitter.submitDirect` → `DefaultRuntimeKernel.schedule` → `ApprovalNodeRuntime.execute` → `ApprovalPlanner.plan`（CountersignStrategy）→ `DefaultExecutor.execute` → ChangeSet → WAL → 内存发布。

**核心步骤与状态变化**：

```mermaid
sequenceDiagram
    participant A as ApprovalNodeRuntime
    participant P as ApprovalPlanner
    participant E as DefaultExecutor
    participant K as DefaultRuntimeKernel
    A->>A: nodeState.hasTask(taskId)? isTerminated?
    A->>P: planner.plan(copy, [APPROVE])
    P->>P: CountersignStrategy: setStatus(APPROVED) on copy
    P-->>A: allDone? terminate(APPROVED) : pending()
    A->>E: [MARK_TASK_DONE(taskId,APPROVED)] + [TERMINATE_NODE] + [ACTIVATE_TARGET_NODE(approval2)]
    E->>E: TaskStatusChange + NodeStatusChange(PENDING→APPROVED) + ActivateNodeCommand
    A->>K: signals=[moveTo(approval2, chainDepth)]
    K->>K: execution.moveTo(approval2) → 下一轮 dispatch
    K->>K: ApprovalNodeRuntime 再次 execute → isFreshActivation → ADD_TASK×1
```

**数据变化**：task_instance.status 0→1；node_aggregate.status 0→1；execution_runtime.current_node_key approval1→approval2；新任务行 PENDING。

**设计原因**：审批节点只产生"意图"（Intent），由 Executor 落 ChangeSet；节点是否终态由**签核策略在副本上评估**（`state.copy()`），避免评估副作用污染真实状态。

### 6.2 场景二：会签 / 或签 / 比例签（多人任务）

**策略实现**（`runtime/planner/strategy/`）：

| 策略 | 规则（代码语义） |
|---|---|
| `CountersignStrategy` | 任一 REJECT → 节点 REJECTED（有未完成加签则等待）；全部 done → APPROVED |
| `OrSignStrategy` | 任一 APPROVE → 节点 APPROVED（同样受加签门控）；全部 done → REJECTED |
| `PercentageSignStrategy` | `doneCount(APPROVED)/taskCount >= threshold` → APPROVED；否则全部 done → REJECTED |

**关键细节**：
- 激活时 `activationIntents` 为每个 assignee 生成一个任务（`Intent.addTask(snowflakeId, assignee)`）；
- 终态后到达的命令 → `lateIneffectiveTaskIds` → `MARK_TASK_LATE_VOID`（只写审计 `LATE_VOID`，不驱动状态）；
- **加签门控**：`hasPendingAddSignTask()` 为 true 时任何单一动作不得提前终态（必须等加签任务完成）。

**为什么**：多人任务的"达成判定"是节点语义的核心，且必须与"迟到命令"解耦——副本评估 + 迟到作废保证并发下不产生语义漂移。

### 6.3 场景三：网关（排他/包容/并行/汇聚）

**调用链**：节点运行时 `GatewayNodeRuntime.execute` → 条件分支求值（`GatewayConditionEvaluator`，表达式由 `ExpressionParser` 编译）→ `KernelSignal`：

| 信号 | ExecutionManager 方法 | 语义 |
|---|---|---|
| MOVE | `execution.moveTo(target)` | 单分支推进 |
| FORK | `executionManager.fork(execution, targets, scope)` | 多分支：父快照追加 childExecutionIds |
| JOIN | `applyJoin` → `executionManager.merge` | 半汇聚阈值判定 |
| SPAWN_SCOPE | `executionManager.spawnScope` | 子流程/多实例新 Scope |

**Join 半汇聚**（`DefaultRuntimeKernel.applyJoin`）：
- 键：`joinKey = instanceId + ":" + targetNodeKey`（防跨实例污染）；
- 到达持久化：`JoinArrivalChange` → join_arrival 表（供恢复 `seedJoinArrival` 重建）；
- 达阈值：移除集合 → `completedJoins.add(joinKey)`（**防重挂起**：回签/跳转重走的多余到达直接穿过）→ 参与分支快照 COMPLETED → `merge` 生成新 Token；
- 未达阈值：`moveTo(target).withTokenState(WAITING)` 挂起。

**设计原因**：Join 的半汇聚状态必须持久化（崩溃后能重建），同时必须防"重走产生多余到达导致永久挂起"——`completedJoins` 是这两者的平衡点。

**Join 汇聚的分支数（动态，取代编译期静态入边数）**：
- 网关 fork 的分支是**条件的**，实际派生几条运行时才确定（包容网关只走条件命中的线）。
  若 join 用编译期静态入边数（`countIncomingEdges`），"未命中的分支"永远到不了 → join 永远等不满 → **死锁**。
- 因此 count 在 **fork 那一刻动态确定**：网关 `handleParallel/handleInclusive` 以实际派生分支数调用
  `KernelSignal.fork(targets, scope, depth, expectedJoinCount)`，Kernel 集中登记到 `forkGroups`
  （key = fork 父 Execution ID），join 到达时从到达分支的父执行 ID 反查该组，用一个 `ForkGroupInfo` 求需等待数。
- **普通节点扇出**（start/审批 PASS 多线）不登记 fork 组（`expectedJoinCount=0`），join 对它们 **required=1 直接穿过、不等待**。

**汇聚模式（`joinMode`，配在 JOIN 节点定义上）**——控制分支被驳回/跳转/作废后是否仍必须等满：

| joinMode | 语义 |
|---|---|
| `wait_all`（默认） | 必须等满全部实际分支数（严格并行汇聚） |
| `drop_terminated` | 分支进入"脱离终态"（REJECTED/JUMPED/VOIDED）即从 `expectedCount` 剔除，join 提前放行 |

**设计原因**：默认 `wait_all` 保持严格并行语义向后兼容；`drop_terminated` 面向"并行分支中某个被退回网关内部节点、不再到 join"的场景，join 不因其永远占坑而死等，满足"退回后删除该分支的到达配额"需求。

**流向决策策略化（`com.workflow.runtime.route`）**：
- 每个节点（除 END）的"下一步去哪"由**可插拔的路由策略**决定，不再散落在 NodeRuntime 的 if/else；
- 核心抽象：`RouteStrategy`（`resolve(ctx) -> RouteDecision`）→ `RouteContext`（节点/变量帧/路由表/fork组/joinMode）→ `RouteDecision`（MOVE/FORK/JOIN/NONE + targets）→ `RouteSignals`（翻译成 `KernelSignal`）；
- 内置策略：`StartRouteStrategy`（union 扇出）、`ParallelRouteStrategy`（全量扇出）、`ExclusiveRouteStrategy`（条件择一+默认）、`InclusiveRouteStrategy`（全部命中+默认）、`JoinRouteStrategy`（声明汇聚）；
- **自定义策略**：后端实现 `RouteStrategy` 接口并注册到 `RouteStrategyResolver`，定义节点用 `"routeStrategy": "myBossRule"` 引用；前端设计器可视化生成"策略名 + 出线参数"。缺省（不指定）按节点类型回退内置默认策略。

### 6.4 场景四：回签 / 跳转 / 撤回

**意图生成**（`ApprovalNodeRuntime.actionIntents`）：

| 操作 | 意图序列 |
|---|---|
| jump-to-node | `markTaskDone(taskId, VOIDED)` + `terminateNode(JUMPED)` + `activateTargetNode(target)` |
| reject-to-node | `markTaskDone(taskId, REJECTED)` + `terminateNode(JUMPED)` + `activateTargetNode(target)` |
| withdraw | `terminateNode(VOIDED)` + 实例 `InstanceStatusChange(RUNNING→CANCELED)` |

**关键行为**：
- 目标节点重新激活：`KernelCommandSubmitter` 中 `nodeState.isTerminated()` → `freshInit` 重建**只含新周期任务**的 NodeState，但**保留乐观锁版本**（版本归零会让新周期首条终态命令的 expectedVersion 与 DB 冲突）；
- 源节点被跳过时**批量作废同节点其余待办**（`batchVoidPendingByNodesExcluding`）；
- 终态判定优先级：内存 Holder status → 待落库缓存 → DB 视图（`rejectTerminalInstance`）。

### 6.5 场景五：子流程（独立实例模式）

```mermaid
flowchart LR
    P[父流程 SUB_PROCESS 节点] -->|prepareLaunches| L[解析目标key/预生成子ID/<br/>登记CREATED关系/父Token挂WAITING]
    L -->|WAL 确认后| S[launchChildren 逐个启动子实例]
    S -->|子实例终态| E[maybeEmitCompletionEvent → Outbox]
    E -->|SUB_PROCESS_COMPLETED| C[SubProcessCompletionListener]
    C -->|SUB_PROCESS_RESUME 命令| R[prepareResume: ALL/ANY/M_OF_N<br/>+ WAIT/CONTINUE/TERMINATE_PARENT]
```

**关键机制**（`SubProcessCoordinator`）：
- `prepareLaunches` 在父 ChangeSet WAL 前落实全部意图（解析失败/深度超限 WAL 前抛错，拒绝父命令，不产生孤儿）；
- 子实例启动放在 WAL 确认后（防孤儿窗口）；单子实例失败 → 关系 FAILED + 立即回调父流程；
- 启动恢复 `reconcileOrphans`：`findOrphanCreated` 补启动 + `findCreatedWithTerminalChild` 补投恢复命令（幂等）。

**为什么**：子流程是"跨实例"操作，必须把"意图落实"与"实例启动"解耦——意图随父 WAL 原子持久化，启动可失败重试，崩溃后由孤儿扫描兜底。

**三种模式的统一呈现与查询**（`GET /instances/{id}/sub-processes`）：

| 模式 | 机制 | 读模型字段 |
|---|---|---|
| INSTANCE 独立实例 | `subProcessKeys` 静态 key / 动态解析器 → 独立子实例 | `childInstanceId`、子实例状态、完成条件 |
| INLINE 内联片段 | `subProcessStartNodeKey` → 同实例 SPAWN_SCOPE 子 Token | `childExecutionId`、`currentNodeKey`、`tokenState`、`parentNodeKey` |
| DYNAMIC 动态解析 | 解析结果按独立实例落库（呈现为 INSTANCE） | `childProcessKey` 为解析出的流程 key |

**主流程聚合查询**：`GET /instances/{id}/tasks?includeSubProcess=true` 递归聚合子实例任务（BFS 上限 100 实例，`task.instanceId` 标注来源）；
`GET /instances/{id}/parent` 查子实例的父流程。

**子流程任务退回/跳转到主流程**：子任务执行 `reject-to-node`/`jump-to-node` 且目标只在父定义中时——
子实例以终态收口（退回 REJECTED / 跳转 CANCELED），终态事件携带 `parentTargetNodeKey`，
恢复链把父 Token 直接移动到该节点（显式控制流优先于完成条件；父已提前恢复时只记录关系终态）。

### 6.6 场景六：节点超时

- 激活时同一 ChangeSet 登记 `ScheduledJobChange("TIMEOUT", payload, now+afterSeconds, maxAttempts=5)`（确定性 ID = `lsn<<8 ^ index`，重放幂等）；
- `JobScheduler` 500ms 轮询 + `SELECT ... SKIP LOCKED` 领取 → `TimeoutJobHandler` 展开 `TIMEOUT_TRIGGER`；
- 策略（`ApprovalNodeRuntime.expandTimeoutCommands`）：AUTO_APPROVE/AUTO_REJECT 转 APPROVE/REJECT 加入 effectiveCommands；NOTIFY 发 `TASK_TIMEOUT_NOTIFICATION` 事件；
- 失败重试 backoff `min(300, 2^attempt*5)` 秒，超 max_attempts → abandoned。

### 6.7 场景七：流程变量与条件路由

- 变量变更随 ChangeSet 落库（`FormVariableChange(key, oldValue, newValue, null)`，form_variable 批量 upsert，同批同键冲突走顺序路径）；
- 变量值经 `VariableCodec` 统一 JSON 编解码（数字/布尔/字符串/对象类型无损还原；读侧兼容历史纯文本），回写/查询/网关求值共用同一编码边界；
- 审批改量后 `reassessPendingGateways` 重评估挂起网关（变量更新后才可能命中条件）；
- 启动变量基线缓存（Caffeine）+ 正/负存在性标记（`formVariablePresenceCache`）：从未改量的实例跳过 form_variable 查询；
- 网关条件分支覆盖：`applyConditionalTarget` 用叠加了新变量的帧 `firstMatchingTarget` 覆盖默认出口（支持自环回自身）。
---

## 7. 核心机制源码详解

### 7.1 WAL（FileWalRepository + GroupCommit）

**职责**：命令的持久化边界。MySQL 是异步镜像，WAL 是 ACK 依据。

**分段结构**：`wal-{segment}.log`（`wal-channel-count` 默认 4 段），同一实例固定同一段（`ShardHash.shardOf(instanceId, channelCount)`），每段独立 fsync 流；单段兼容 `wal.log`。

**记录格式**：`MAGIC(0x57414C31) + VERSION(1) + payloadLength + LSN + payload(JSON ChangeSet) + CRC32`；批量合并为一次 write 循环 + `file.force(true)`（内容+元数据）。

**GroupCommit 通道**（`WalGroupCommitChannel`，每通道一个提交线程）：

```mermaid
flowchart LR
    A[walDispatcher.submit] --> B[通道有界队列 10000]
    B --> C[poll 首条]
    C --> D[drainTo ≤199]
    D --> E[自适应聚合窗口]
    E --> F[appendBatch 写盘+force]
    F --> G[complete futures → Worker 唤醒]
```

- **自适应窗口**：上次提交距今 <5ms（Worker 错峰唤醒期）→ 窗口 = max(linger, 5ms)，聚合并发在途命令；空闲已久 → 400µs 短窗口（单条命令不空等）。这是"批碎化"问题的修复：同步 ACK 负载下 32 个 Worker 在 fsync 完成后错峰提交（0.5~5ms），固定短窗口抓不住导致每批 1-2 条、fsync 成本被摊薄失败。
- **容量保护**：`reserveCapacity` 原子账本，超 `wal-max-bytes`(100GB) 或剩余空间低于 `wal-min-free-bytes`(10GB) → `WalCapacityExceededException`（写入前拒绝，保护已有日志）。
- **恢复扫描**：启动逐段扫描建 `shard → List<WalEntry>` 索引，坏尾截断保留前缀。
- **GC**（WriteBuffer 周期触发）：`garbageCollect(Map<shard, checkpoint>)` 只删所有相关分片 checkpoint 覆盖的完整前缀；整段覆盖 truncate 复用；部分覆盖写临时文件 + ATOMIC_MOVE。**检查点严格从 DB（shard_flush_offset）读取**，不信任内存值（防误删）。

**设计代价**：WAL 与 MySQL 存在落库滞后窗口（<500ms）；崩溃后由恢复补齐；本地 WAL 文件需监控容量（`wal-max-bytes`/`wal-min-free-bytes` 保护）。

### 7.2 WriteBuffer / StorageSink 批量落库

**职责**：把 WAL 已确认的 ChangeSet 异步、批量、原子地写入 MySQL。

**offer 路径**：`offer(changeSet)` → `ShardHash.shardOf(instanceId, 4096)` 分片队列（ArrayBlockingQueue 2000）→ 达 `flushSize`(200) 立即刷；首条（低流量）linger 50ms；跨分片聚合达 32 ChangeSet/256 工作单元 → 立即刷。

**flush 调度**（`FlushSchedule` 三态防重复）：`scheduleFlush(shardKey, delay)` → `flushShard`（分片 ReentrantLock 串行，一次 drain 全部）→ `flushCrossShardBatch`（≤4 并发，排序分片逐个 tryLock，跨分片聚合 → `sink.writeBatches` 单事务）。

**applyBatch 单事务步骤**（`MyBatisStorageSink`，跨 ChangeSet 合并为固定 ~14 次 SQL）：

```
walMirrors(批量镜像 status=1) → controlPlane(实例/当前节点/流转记录)
→ newTasks → taskStatus(CASE WHEN 批量 CAS)
→ nodeStatus(INSERT IGNORE + 批量 CAS + 批量作废待办)
→ joinArrivals → instanceStatus(批量 CAS + 终态作废待办)
→ taskRelations → auditEntries(确定性 ID lsn<<8^shard<<4^index)
→ formVariables → scheduledJobs/events(确定性 ID lsn<<8^index, INSERT IGNORE)
→ executionSnapshots(按 executionId 去重 upsert) → subProcessRelations → offsetMapper.advanceBatch
```

**失败三分**（§2.4）：瞬时故障重试桶 / 乐观锁冲突二分收敛 / 未知异常二分死信。`evictFlushed(batch)` 按 LSN 精确清理 `runtimeStateCache`（只删不新于刷盘 LSN 的记录，防止强一致查询短暂回退）。

### 7.3 分片体系

#### 7.3.1 哈希函数（ShardHash.fmix64）

```java
x ^= x >>> 33; x *= 0xff51afd7ed558ccdL;
x ^= x >>> 33; x *= 0xc4ceb9fe1a85ec53L;
x ^= x >>> 33;
return Math.floorMod(x, shardCount);
```

**为什么**：`Long.hashCode`（高32^低32）对雪花 ID（`timestamp<<22|seq` 结构化连续值）聚集严重——实测 4 万实例只落 72/4096 个分片，热点分片串行排队拖垮吞吐（queueWait p50 269ms）。fmix64 均匀铺满后 queueWait 降至 17ms。

**一致性要求**：分片键函数在命令池、WAL 通道、WriteBuffer、落库偏移、恢复重放**必须同一函数**（`ShardHash` 单入口）——否则恢复按新分片查不到旧数据。

#### 7.3.2 ShardWorkerPool

```mermaid
flowchart LR
    A[submit(command, action)] --> B{isLocalOwner?}
    B -->|否| X[RejectedExecutionException WF-3501]
    B -->|是| C[SerialShard.enqueue FIFO]
    C --> D[scheduleDrain CAS 防重复]
    D --> E[drainOne: poll → shouldYield → action]
    E --> F{队列非空?} --> D
```

- **per-instance 串行**：同一实例命令进入同一 SerialShard（fmix64 分片），FIFO 顺序 = 命令顺序；
- **shouldYield**：同一实例连续执行 32 条（`instanceCommandQuota`）且队列有其它实例命令 → 让出队尾（只让 Worker，不改实例内顺序），防热点实例饿死；
- Worker 数默认 32（`worker-count`），分片键空间 4096——键空间与并发无关，并发上限是 Worker 数。

### 7.4 幂等体系（LocalFirst + Redis 异步固化）

```mermaid
flowchart TB
    G[IdempotencyGuard.guard] --> S{getOrCreateProcessing}
    S -->|本地 Caffeine 命中| R1[直接返回记录]
    S -->|本地 miss| RD[Redis EVAL 原子抢占]
    RD -->|empty=抢占成功| EX[执行业务]
    RD -->|existing=处理中| R2[WF-1052 可重试]
    RD -->|existing=已完成| R3[返回缓存结果]
    EX -->|markSucceeded/markFailed| L2[本地立即可见]
    L2 --> Q[有界队列 10000 单写者]
    Q --> AW[RedisAsyncWriter.setex TTL 30min fire-and-forget]
```

**安全论证（为什么不会双执行）**：
- 跨节点重试在异步窗口内命中 PROCESSING（TTL 30 分钟）→ WF-1052 可重试，不穿透执行；
- Redis TTL 过期后的重试语义与原同步设计**完全一致**（都会重新执行——这是原设计就有的语义）；
- 进程崩溃：本地缓存清空，Redis 兜底（PROCESSING 或 SUCCEEDED），与原设计等价；
- 异步写失败仅影响跨节点重试的缓存命中（返回 WF-1052），不影响本节点正确性。

**RedisAsyncWriter（独立连接）为什么必要**：共享 Lettuce 连接上 `executePipelined` 实测被并发命令串行化（200 SET 需 2.3s，而原始管道仅 8ms），逐条同步 SET 又只有 ~83/s——独立连接 + 原生异步命令可在微秒级发出，不阻塞调用线程。单机/redis-cluster 自适应（`cluster.nodes` 配置存在走集群客户端），全部单 key 操作集群安全。

### 7.5 路由索引（AsyncRouteIndex）

```
写：命令 WAL 确认后 → 本地 Caffeine 立即可见 → 有界队列(10000) → RedisAsyncWriter 异步刷 Redis
读：本地 Caffeine → miss → Redis → miss → DB 兜底(selectRouteInfoById / selectActiveNodeRows) → 回填索引
```

- 任务路由 `workflow:route:task:{taskId}`（值 `instanceId:nodeId:executionId`）、活动节点 `workflow:route:active:{instanceId}`（Set）；
- **executionId 必须指向任务所属分支 Token**：fork 后 root 是网关父 Token，若全部任务共享其 ID，兄弟分支的审批命令会被 dispatch 到错误节点（网关被重新执行）——路由写入时按 `nodeIdFor(candidate.executionId, currentNodeKey)==task.nodeId()` 匹配分支 Token；
- **DB 兜底保证正确性**：Redis 副本滞后/失败只影响跨节点路由效率，不影响正确性。

### 7.6 节点状态 Holder（NodeStateContainerManager）

- Caffeine 有界（100,000 实例）`Cache<Long, InstanceStateHolder>`；未命中由 `NodeStateHydrator`（DB 基线 + RuntimeStateCache 待落库增量）懒水合；
- **COW 快照**：`InstanceStateHolder` 持有 `volatile InstanceStateSnapshot`，publish/publishStatus 为 synchronized 写 + 原子替换快照指针，查询线程无锁读（深拷贝位图保证真正不可变）；
- `publish(state, lsn)` 仅在 WAL 确认后调用（失败命令不污染长期内存状态）；
- **preRegisterReachable**（§6.1 的设计支撑）：start/激活时把沿转移表可达的后继节点占位状态发布进 Holder，目标节点首次激活免 DB 水合（消除每命令 2 次查询 RTT）；崩溃后占位消失回退 DB，正确性不受影响。

### 7.7 恢复编排（RecoveryOrchestrator）

```mermaid
flowchart TB
    A[启动] --> B[selectUnflushedShardKeys]
    B --> C[每分片: sink.lastCheckpoint ← shard_flush_offset]
    C --> D[selectUnflushedSinceLsn(shard, checkpoint)]
    D --> E[重放: execution_runtime saveIfNewer + WriteBuffer.offer]
    E --> F{队列满?}
    F -->|是| G[flushShard 后重试 ≤2 次]
    G --> H{仍失败?}
    H -->|是| X[IllegalStateException 阻止启动]
    F -->|否| I[rebuildJoinArrivals: join_arrival → seedJoinArrival]
```

**语义保证**：命令已 ACK 未落库的窗口由恢复补齐；重放幂等（LSN 确定性 ID + CAS + INSERT IGNORE）；恢复失败即阻止启动（不静默丢弃）。

### 7.8 内存待办任务源（PendingTaskFeed）

- 激活时登记 `(taskId → instanceId)`、任务状态变更时移除；
- `GET /api/v1/tasks/pending-feed?sinceId=&limit=` 增量流式读取（零落库延迟）；
- **为什么**：任务流消费（实时看板/压测喂料）不依赖 sink 异步落库可见性（50-200ms）——持续压测从 ~170/s 到 1584.8 TPS 的关键。

### 7.9 事件体系（Outbox）

- 事件与业务 ChangeSet **同事务落库**（batchInsertIgnore，确定性 ID `lsn<<8 ^ index`，重放幂等）；
- `EventDispatcher` **CAS 两段式领取**（READ COMMITTED 下）：无锁快照 SELECT 走 `idx_event_claim` → `UPDATE ... WHERE id IN (...) AND status=0` 条件抢占 → 有界线程池（3）批量回调 → 任一听标器失败整批 FAILED（供监控重驱）；
- `SubProcessCompletionListener`：SUB_PROCESS_COMPLETED → SUB_PROCESS_RESUME 命令投父流程分片；重复回调幂等（父已离开节点时只记终态）。

### 7.10 定时任务（JobScheduler）

- 500ms 轮询 + `SELECT ... SKIP LOCKED` 领取 → 按 jobType 找 handler（注册表仅 "TIMEOUT"）→ 成功 markDoneBatch / 失败分组 scheduleRetryBatch（backoff）/ 超 5 次 markAbandonedBatch；
- 未知 jobType 直接 abandoned（fail-closed）。

### 7.11 查询链路（强一致读取）

```
RuntimeQueryService.queryStatus/queryCurrentNodes/queryVariables/queryDetail
  → 内存基线（Holder/L1/实例状态）
  → 叠加 runtimeStateCache（PendingChangeSetIndex 按 LSN 顺序覆盖 DB 基线）
  → 未命中才落 DB
```

- 提交审批后立即查询状态正确（WAL 确认 → 内存发布 → 查询可见）；
- records/sub-processes/parent 为弱一致 DB 直读（接受 <500ms 落库滞后）。

---

## 8. 模块与核心 Class 索引

| 包 | 核心类与职责 |
|---|---|
| `api/controller` | ApprovalController（7 操作端点，统一 guarded）；WorkflowInstanceController（start/查询）；TaskQueryController（任务查询 + pending-feed）；ProcessDefinitionController；WorkflowExceptionHandler（WF-xxxx 映射） |
| `api/dto` | ApiResponse<T>、Command（命令信封：commandId/traceId/action/operatorId/instanceId/nodeId/taskId/executionId/targetNodeDefKey/targetAssigneeId/expectedVersion/chainDepth/extra）、各 Request/View |
| `changeset` | ChangeSet（信封核心，freeze 后不可变）；NodeStatusChange/TaskStatusChange/InstanceStatusChange/NewTask/TaskRelationChange/EventChange/ScheduledJobChange/InstanceStartChange/CurrentNodeChange/TransitionLogChange/JoinArrivalChange/SubProcessLaunchChange/SubProcessRelationChange/AuditEntry/FormVariableChange |
| `config` | WorkflowRuntimeConfiguration（约 40 个 @Bean 全量装配）；WebCorsConfig |
| `definition` | JsonDefinitionCompiler；pipeline（Normalize→SemanticCheck→GraphOptimize）；model（CompiledDefinition/ExecutionGraph/ExecutionGraphNode/GatewayJumpTable/GatewayBranchTable/JoinDependency/SubProcessNodeConfig/TimeoutPolicy/CapabilityTable）；registry（InMemory + DB 兜底）；service（ProcessDefinitionService/Bootstrap） |
| `event` | EventDispatcher（Outbox CAS 领取+批量回调）；SubProcessCompletionListener；EventListener/DispatchedEvent |
| `identity` | SnowflakeGenerator（41+12+10 位，时钟回拨烧序列）；PermissionPolicy（AllowList）；OrganizationDirectory/RoleResolver |
| `infra/idempotent` | IdempotencyGuard；LocalFirstIdempotencyStore（Caffeine L2 + 异步固化）；RedisIdempotencyStore（EVAL 抢占） |
| `infra/redis` | RedisAsyncWriter（独立 Lettuce 客户端，单机/集群自适应，set/setex/sadd fire-and-forget） |
| `infra/datasource` | DatabasePoolPressure（Hikari 高水位背压探针）；MyBatisSqlMetricsInterceptor |
| `instance` | WorkflowInstanceService（六阶段启动闭环 + startSubProcessInstance）；RuntimeQueryService（强一致查询）；MyBatisWorkflowInstanceRepository |
| `job` | JobScheduler；handler/TimeoutJobHandler；MyBatisScheduledJobRepository；JobType 枚举（仅 TIMEOUT 有处理器） |
| `persistence` | 15 个注解 Mapper + 17 个 Entity（表清单见 §9） |
| `recovery` | RecoveryOrchestrator（重放 + Join 重建）；snapshot（规划中，无消费者） |
| `resolver` | DefaultCommandResolver（hydrateRoute）；AsyncRouteIndex；RedisRouteIndex；MyBatisTaskRouteRepository；AmbiguousTargetException(WF-3101)/SystemBusyException(WF-3501) |
| `runtime/kernel` | DefaultRuntimeKernel（dispatch/schedule/applySignals/applyJoin/seedJoinArrival/nodeIdFor，MAX_CHAIN_DEPTH=16）；KernelCommandSubmitter（submitDirect 15 步主链路） |
| `runtime/worker` | ShardWorkerPool（SerialShard FIFO + shouldYield）；CommandExecutionQueue |
| `runtime/execution` | DefaultExecutionManager（startRoot/fork/move/merge/spawnScope）；MyBatisExecutionRuntimeRepository |
| `runtime/node` | StartNodeRuntime/ApprovalNodeRuntime/GatewayNodeRuntime/SubProcessNodeRuntime/MultiInstanceNodeRuntime/AutomaticNodeRuntime/EndNodeRuntime/DefinitionScopedNodeRuntimeRouter |
| `runtime/planner` | ApprovalPlanner；strategy（Countersign/OrSign/PercentageSign/Gateway）；GatewayConditionEvaluator；StrategyResult |
| `runtime/executor` | DefaultExecutor（Intent→ChangeSet：MARK_TASK_DONE/ADD_TASK/ADD_SIGN_TASK/TRANSFER_TASK/TERMINATE_NODE/ACTIVATE_TARGET_NODE/MARK_TASK_LATE_VOID；REVERT_TO_SNAPSHOT 仅声明无实现） |
| `runtime/state` | NodeState（3-bit 位图 + 双向索引 + 任务独立版本 + LSN 防重放）；MyBatisNodeStateRepository |
| `runtime/cache` | NodeStateContainerManager（Holder + COW 快照 + preRegisterReachable）；RuntimeStateCache（按 LSN 待落库索引）；L1ExecutionRuntimeCache；PendingChangeSetIndex；PendingTaskFeed |
| `runtime/subprocess` | SubProcessCoordinator（prepareLaunches/launchChildren/prepareResume/maybeEmitCompletionEvent/reconcileOrphans） |
| `runtime/ownership` | ModuloShardOwnership；ShardOwnership |
| `runtime/metrics` | RuntimeMetrics + LatencyWindow + RuntimeMetricsReporter |
| `runtime/model` | ExecutionRuntime（不可变 Token）/TokenState/ScopeState/WorkflowStatus |
| `wal` | FileWalRepository（分段/格式/GC/容量保护/预序列化双缓冲）；WalGroupCommitDispatcher/Channel（自适应窗口）；MyBatisWalRepository（历史兼容，非生产 ACK 路径） |
| `writebuffer` | WriteBuffer（分片队列/跨分片聚合/失败三分/GC）；MyBatisStorageSink（applyBatch 单事务）；MySqlGroupCommitter（MYSQL 强一致 ACK）；AsyncPipelineCommitter（生产默认 WAL ACK） |
| `common` | Constants（SHARD_COUNT=4096 等）；ShardHash（fmix64） |

---

## 9. 数据结构与数据库表设计

> 全部表**无跨表外键**——避免 WAL 异步批量落库的跨表锁等待；完整性由 ChangeSet 顺序 + 应用层乐观锁 CAS 保证。

| 表 | 关键列 | 用途 |
|---|---|---|
| process_instance | id, process_def_id/version, status(0 RUNNING/1 COMPLETED/2 CANCELED), variables JSON, parent_process_instance_id, parent_activity_id, sub_process_depth, started_at, finished_at | 实例控制面 |
| current_nodes | instance_id+node_id PK, node_def_key, status(ACTIVE/COMPLETED/CANCELED) | 活动节点视图 |
| node_aggregate | id, instance_id, node_def_key, sign_strategy, expected_count, status(0-4), version, last_applied_lsn | 节点终态与乐观锁 |
| task_instance | id(低位携带分片), instance_id, node_id, assignee_id, status(0-5), version, created_at, finished_at | 任务 |
| execution_runtime | execution_id PK, instance_id, parent_execution_id, child_execution_ids JSON, current_node_key, token_state, scope_state, join_counter, loop_counter, last_applied_lsn | Token 树快照 |
| form_variable | instance_id+var_key PK, var_value, version | 流程变量 |
| task_relation | id(=子任务 ID), parent_task_id, child_task_id, relation_type(ADD_SIGN/TRANSFER), position(BEFORE/AFTER) | 加签/转办关系 |
| audit_log | id(确定性 `lsn<<8^shard<<4^index`), instance_id, node_id, task_id, operator_id, action, opinion, effective, trace_id | 审计 |
| pending_change | id(=LSN), instance_id, shard_key, change_set JSON, status(0 CONFIRMED/1 FLUSHED/2 DEAD_LETTERED) | WAL 镜像 |
| shard_flush_offset | shard_key PK, last_flushed_lsn | 分片落库检查点 |
| dead_letter | id(=pending_change_id), pending_change_id, instance_id, error_detail, status | 死信 |
| instance_flag | instance_id PK, has_pending_error, error_summary(256) | 实例异常标记 |
| scheduled_job | id(确定性 `lsn<<8^index`), job_type, payload, scheduled_at, status(0-4), attempt_count, max_attempts(5), next_retry_at | 定时任务 |
| node_transition_log | id(确定性), instance_id, from/to_node_def_key, transition_type(START/MOVE/JUMP/REJECT), trigger_lsn | 流转记录 |
| join_arrival | instance_id+join_node_key+execution_id PK | Join 半汇聚持久化 |
| process_definition | id, key_name, name, version, definition_json JSON, status(0-2) | 流程定义 |
| event_outbox | id(=LSN 确定性), instance_id, event_type, subject_ids JSON, payload JSON, status(0-2) | 事件 Outbox |
| sub_process_relation | id(=子实例 ID), parent_*, child_*, completion_condition(ALL/ANY/M_OF_N), required_count, on_error_policy(WAIT/CONTINUE/TERMINATE_PARENT), writeback_variables, status(CREATED/COMPLETED/TERMINATED/FAILED) | 子流程关系 |
| runtime_snapshot | instance_id+snapshot_lsn PK, snapshot_json | **规划中，无运行时消费者** |

**迁移文件**：V2（task_relation.position）、V3（生产索引）、V4（event_outbox）、V5（node_aggregate 默认值）、V6（pending_change 去自增）、V7（终态实例残留待办修复脚本）、V8（idx_event_claim）、V9（dead_letter/scheduled_job 去自增）、V10（子流程列+表）。

---

## 10. 配置项全表

> 均可用环境变量覆盖（`WORKFLOW_*` 前缀）。仅列出关键项，完整见 `application.yml`。

### 10.1 数据库 / Redis

| 配置键 | 默认值 | 环境变量 |
|---|---|---|
| spring.datasource.url | jdbc:mysql://127.0.0.1:3306/flow_engine | WORKFLOW_DB_HOST/_PORT/_NAME |
| spring.datasource.username/password | root / root（仅本地开发） | WORKFLOW_DB_USERNAME/_PASSWORD（生产必须显式配置） |
| hikari.maximum-pool-size | 100 | WORKFLOW_DB_POOL_MAX_SIZE |
| hikari.minimum-idle | 10 | WORKFLOW_DB_POOL_MIN_IDLE |
| spring.data.redis.host/port/password | 127.0.0.1 / 6379 / 空（本地 compose） | WORKFLOW_REDIS_HOST/_PORT/_PASSWORD |
| spring.data.redis.cluster.nodes | 空（单机） | 生产 redis-cluster 配置节点列表 |

### 10.2 服务与 Tomcat

| 配置键 | 默认值 | 环境变量 |
|---|---|---|
| server.port | 8080 | — |
| server.tomcat.threads.max | 512 | WORKFLOW_TOMCAT_MAX_THREADS |
| server.tomcat.threads.min-spare | 32 | WORKFLOW_TOMCAT_MIN_SPARE_THREADS |
| server.tomcat.accept-count | 2000 | WORKFLOW_TOMCAT_ACCEPT_COUNT |
| server.tomcat.max-connections | 10000 | WORKFLOW_TOMCAT_MAX_CONNECTIONS |

### 10.3 工作流核心

| 配置键 | 默认值 | 环境变量 |
|---|---|---|
| workflow.shard-count | 4096 | WORKFLOW_SHARD_COUNT |
| workflow.node-id / node-count | 0 / 1 | WORKFLOW_NODE_ID / _NODE_COUNT |
| workflow.worker-count | 32 | WORKFLOW_WORKER_COUNT |
| workflow.subprocess-max-depth | 8 | WORKFLOW_SUBPROCESS_MAX_DEPTH |
| workflow.command-queue-capacity | 8000 | WORKFLOW_COMMAND_QUEUE_CAPACITY |
| workflow.instance-command-quota | 32 | WORKFLOW_INSTANCE_COMMAND_QUOTA |
| workflow.state-holder-max-instances | 100000 | WORKFLOW_STATE_HOLDER_MAX_INSTANCES |
| workflow.execution-cache-entries | 200000 | —（@Value 默认） |
| workflow.storage-ack-mode | ASYNC | WORKFLOW_STORAGE_ACK_MODE |
| workflow.mysql-start-bypass-worker | true | WORKFLOW_MYSQL_START_BYPASS_WORKER |
| workflow.async-start-bypass-worker | true | WORKFLOW_ASYNC_START_BYPASS_WORKER |
| workflow.runtime-metrics-log-interval-ms | 0（关闭） | WORKFLOW_RUNTIME_METRICS_LOG_INTERVAL_MS |

### 10.4 WAL

| 配置键 | 默认值 | 环境变量 |
|---|---|---|
| workflow.wal-channel-count | 4 | WORKFLOW_WAL_CHANNEL_COUNT |
| workflow.wal-batch-size | 200 | WORKFLOW_WAL_BATCH_SIZE |
| workflow.wal-linger-ms | 5 | WORKFLOW_WAL_LINGER_MS |
| workflow.wal-gc-interval-ms | 10000 | WORKFLOW_WAL_GC_INTERVAL_MS |
| workflow.wal-directory | ./data/wal | WORKFLOW_WAL_DIRECTORY |
| workflow.wal-max-bytes | 107374182400 (100GB) | WORKFLOW_WAL_MAX_BYTES |
| workflow.wal-min-free-bytes | 10737418240 (10GB) | WORKFLOW_WAL_MIN_FREE_BYTES |

### 10.5 落库与 WriteBuffer

| 配置键 | 默认值 | 环境变量 |
|---|---|---|
| workflow.write-buffer-flush-size | 200 | WORKFLOW_WRITE_BUFFER_FLUSH_SIZE |
| workflow.write-buffer-queue-capacity | 2000 | WORKFLOW_WRITE_BUFFER_QUEUE_CAPACITY |
| workflow.write-buffer-flush-linger-ms | 50 | WORKFLOW_WRITE_BUFFER_FLUSH_LINGER_MS |
| workflow.write-buffer-cross-shard-max-change-sets | 32 | WORKFLOW_WRITE_BUFFER_CROSS_SHARD_MAX_CHANGESETS |
| workflow.write-buffer-cross-shard-max-entities | 256 | WORKFLOW_WRITE_BUFFER_CROSS_SHARD_MAX_ENTITIES |
| workflow.write-buffer-cross-shard-linger-ms | 50 | WORKFLOW_WRITE_BUFFER_CROSS_SHARD_LINGER_MS |
| workflow.write-buffer-cross-shard-enabled | true | WORKFLOW_WRITE_BUFFER_CROSS_SHARD_ENABLED |
| workflow.write-buffer-cross-shard-concurrency | 4 | WORKFLOW_WRITE_BUFFER_CROSS_SHARD_CONCURRENCY |
| workflow.storage-commit-channel-count | 8 | WORKFLOW_STORAGE_COMMIT_CHANNEL_COUNT |
| workflow.storage-commit-queue-capacity | 2000 | WORKFLOW_STORAGE_COMMIT_QUEUE_CAPACITY |
| workflow.storage-commit-batch-size | 200 | WORKFLOW_STORAGE_COMMIT_BATCH_SIZE |
| workflow.storage-commit-linger-ms | 20 | WORKFLOW_STORAGE_COMMIT_LINGER_MS |
| workflow.storage-commit-batching-mode | PER_CHANNEL | WORKFLOW_STORAGE_COMMIT_BATCHING_MODE |
| workflow.storage-commit-batch-workers | 4 | WORKFLOW_STORAGE_COMMIT_BATCH_WORKERS |
| workflow.storage-commit-max-channels-per-batch | 2 | WORKFLOW_STORAGE_COMMIT_MAX_CHANNELS_PER_BATCH |

### 10.6 路由/幂等/事件

| 配置键 | 默认值 | 环境变量 |
|---|---|---|
| workflow.route-index-local-cache-max-entries | 100000 | WORKFLOW_ROUTE_INDEX_LOCAL_CACHE_MAX_ENTRIES |
| workflow.route-index-local-cache-ttl-ms | 1800000 (30min) | WORKFLOW_ROUTE_INDEX_LOCAL_CACHE_TTL_MS |
| workflow.route-index-update-threads | 1 | WORKFLOW_ROUTE_INDEX_UPDATE_THREADS |
| workflow.route-index-update-queue-capacity | 10000 | WORKFLOW_ROUTE_INDEX_UPDATE_QUEUE_CAPACITY |
| workflow.idempotency-local-entries | 100000 | —（@Value 默认） |
| workflow.idempotency-local-ttl-minutes | 10 | —（@Value 默认） |
| workflow.idempotency-write-queue-capacity | 10000 | —（@Value 默认） |
| workflow.event-dispatch-batch-limit | 200 | WORKFLOW_EVENT_DISPATCH_BATCH_LIMIT |
| workflow.event-dispatch-poll-interval-ms | 100 | WORKFLOW_EVENT_DISPATCH_POLL_INTERVAL_MS |
| workflow.event-dispatch-threads | 3 | WORKFLOW_EVENT_DISPATCH_THREADS |
| workflow.permission.allowed-operator-ids | 0,88 | WORKFLOW_ALLOWED_OPERATOR_IDS |

---

## 11. API 速览

> 统一前缀 `/api/v1`；统一响应包 `ApiResponse<T>{success, code, message, retryable, data}`。

### 11.1 命令端点（全部走幂等守卫，commandId 必填）

| 方法 | 路径 | 请求体要点 | 响应 |
|---|---|---|---|
| POST | /tasks/{taskId}/approve | commandId, opinion?, variables? | ConfirmResult |
| POST | /tasks/{taskId}/reject | commandId, opinion? | ConfirmResult |
| POST | /tasks/{taskId}/transfer | commandId, targetAssigneeId | ConfirmResult |
| POST | /instances/{instanceId}/add-sign | commandId, targetAssigneeId, taskId, position?(BEFORE/AFTER) | ConfirmResult |
| POST | /tasks/{taskId}/reject-to-node | commandId, targetNodeDefKey | ConfirmResult |
| POST | /tasks/{taskId}/jump-to-node | commandId, targetNodeDefKey | ConfirmResult |
| POST | /instances/{instanceId}/withdraw | commandId | ConfirmResult |

### 11.2 实例与定义

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | /instances/start | processDefId, definitionVersion, startedBy, variables?（不经幂等 guard） |
| GET | /instances/{id}[/status\|/current-nodes\|/variables] | 强一致查询（叠加未落库） |
| GET | /instances/{id}/records | 弱一致流转记录（DB 直读） |
| GET | /instances/{id}/sub-processes / parent | 子流程关系/父实例 |
| GET | /instances/{id}/tasks | 任务列表（DB + 待落库合并） |
| POST | /definitions/deploy | keyName, name, definitionJson（JSON DSL） |
| GET | /definitions[/{id}] | 定义列表/详情 |
| DELETE | /definitions/{id} | 软删除 |

### 11.3 任务流

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | /tasks/pending-feed?sinceId=&limit= | 内存待办增量流（零落库延迟，`{tasks:[{taskId,instanceId}], size}`） |
| GET | /tasks?assigneeId=&status=&limit= | 按处理人/状态查任务（分页，limit 默认 100 最大 500） |

内置运行控台：`src/main/resources/static/index.html`。

---

## 12. 错误码与词汇表

### 12.1 错误码

| 错误码 | HTTP | 含义与场景 |
|---|---|---|
| WF-1001 | 400 | 非法参数/请求体校验失败（含 add-sign 缺 taskId、taskId not found） |
| WF-1051 | 200 | 幂等键复用但请求摘要不一致（commandId 复用不同 payload） |
| WF-1052 | 200(可重试) | 请求仍在处理中（PROCESSING 记录命中，跨节点异步窗口可遇到） |
| WF-1404 | 404 | 实例/定义不存在 |
| WF-2201 | 422 | 流程定义循环超限（loop guard exceeded） |
| WF-3001 | 200 | 流程定义发布失败（含自环无 guard 拒绝） |
| WF-3101 | 409 | 命令目标不明确（实例多活动节点未指定 nodeId） |
| WF-3201 | 409(可重试) | Execution CAS 冲突 |
| WF-3202 | 409 | 终态实例继续操作（不可重试） |
| WF-3203 | 409 | 终态节点重复操作（不可重试） |
| WF-3204 | 200 | 删除定义冲突（有实例引用） |
| WF-3301 | 500(可重试) | 未处理内部错误（含命令提交超时） |
| WF-3403 | 403 | 操作人未授权 |
| WF-3501 | 503(可重试) | 系统繁忙（Worker 队列满/背压/非本节点分片/WAL 容量保护） |
| WF-3502 | 503(可重试) | MySQL 瞬时不可用（死锁/连接瞬断已回滚事务） |

### 12.2 状态枚举

- 实例：0 RUNNING / 1 COMPLETED / 2 CANCELED
- 节点：0 PENDING / 1 APPROVED / 2 REJECTED / 3 JUMPED / 4 VOIDED
- 任务：0 PENDING / 1 APPROVED / 2 REJECTED / 3 TRANSFERRED / 4 VOIDED / 5 TIMEOUT
- Token：ACTIVE / WAITING / JOINING / COMPLETED / CANCELED
- Scope：ROOT / SUB_PROCESS / MULTI_INSTANCE / COMPENSATION
- 定义：0 DRAFT / 1 ACTIVE / 2 ARCHIVED
- 事件：0 PENDING / 1 SENT / 2 FAILED
- 任务(定时)：0 PENDING / 1 RUNNING / 2 DONE / 3 RETRY / 4 ABANDONED

### 12.3 词汇表

| 术语 | 含义 |
|---|---|
| ChangeSet | 一次命令的全部业务变更信封（WAL 写入单位 = 落库单位 = 恢复单位） |
| Execution / Token | 流程实例的执行轨迹（不可变快照），同一实例可多 Token（并行/多实例） |
| Scope | Token 作用域：ROOT / SUB_PROCESS / MULTI_INSTANCE / COMPENSATION |
| nodeIdFor | 节点聚合 ID 公式（`|executionId*1_000_003 + nodeKey.hashCode|`），5 处复制保持一致 |
| LSN | 本地 WAL 序号（Snowflake），是防重放与检查点的统一尺度 |
| 分片 | fmix64(instanceId) mod 4096；同实例固定同分片（串行顺序语义） |
| pending_change | WAL 的 MySQL 镜像（恢复重放依据） |
| shard_flush_offset | 分片落库检查点（WAL GC 与恢复的唯一事实） |
| COW 快照 | Holder 的不可变快照指针（查询线程无锁读） |
| 乐观锁版本 | node_aggregate.version / task_instance.version（CAS 更新条件） |
| completedJoins | 已完成的 Join 键集合（防回签/跳转重走产生多余到达挂起） |

---

## 13. 测试体系

### 13.1 分层

| 层 | 测试类 | 环境 |
|---|---|---|
| L1 单元 | 75 个单测（definition/event/wal/writebuffer/runtime 等包） | 无外部依赖 |
| L2 回归 | 上述全部（235 用例，9 skipped） | 无外部依赖 |
| L3 E2E | ComprehensiveFlowSuiteTest（67 场景，`WORKFLOW_RUN_E2E_SUITE=true`） | 真实 MySQL/Redis |
| 真实 E2E | RealWorkflowEndToEndTest（`WORKFLOW_RUN_REAL_E2E=true`） | 真实 HTTP+MySQL+Redis |
| 基准 | LocalFileWalBenchmarkTest / RealMySqlWalBenchmarkTest / RuntimeOptimizationBenchmarkTest | 视开关 |

### 13.2 回归命令

```bash
mvn -Dtest='!ComprehensiveFlowSuiteTest,!RealMySqlWalBenchmarkTest,!RealWorkflowEndToEndTest' test
```

### 13.3 ComprehensiveFlowSuiteTest 场景矩阵（67 项）

- **U 定义**：完整图部署 / 自环无 guard 拒绝 / 删除与 404；
- **I 实例**：启动+查询 / 非法请求 / 未知定义 / 按处理人查任务；
- **A 审批**（26 项）：会签三通过/一驳即拒、或签首过即完/全拒才拒、67%/50% 比例阈值、转办、后加签参与判定、前加签门控、终态实例拒绝（WF-3202）、幂等重放不产生新审计、摘要不一致（WF-1051）、并行分支撤回歧义（WF-3101）、审批改量、转办链、加签+转办组合、权限白名单、终态后重复审批；
- **B 网关**：排他单分支/无匹配挂起、包容多分支/退化单分支、并行 fork/join 完成且 join_arrival 清空、改量重评估挂起网关；
- **C 回签/跳转/撤回/自连**：reject-to-node 重新激活、jump-to end、撤回取消实例、自环条件退出、并行分支回签自环、撤回后状态、跳转/回签未知节点失败、撤回幂等重放、撤回后操作全拒；
- **S 子流程/多实例**：子流程完成父完成、多实例并行、嵌套子流程、多实例会签、并行分支内子流程；
- **X 组合**：并行+会签、并行+或签、回签并行重执行段、排他嵌子流程、包容会签后 join、长混合链；
- **E 异常/一致性**：同任务并发审批恰一个生效、顺序命令 FIFO + LSN 有序流转；
- **T 超时/自动节点**：超时自动通过/驳回/仅通知、无 handler 服务节点 fail-closed。

辅助设施：`awaitTasks`（连续 3 次查询一致才返回，规避 ASYNC 落库窗口）、`postRetryable`（对 retryable=true 指数退避重试）。
---

## 14. 性能实测与优化记录

### 14.1 最终成绩（多节点多人持续压测，2026-08）

**场景**：2 审批节点（approval1 三人会签 → approval2 两人会签 → end），120s 持续供给（720 starts/s）、150 并发 worker、DEBUG 级日志、独立测试实例。

| 指标 | approve（核心业务流） |
|---|---|
| **持续 TPS** | **1584.8/s**（196599 命令） |
| 成功率 | **100%**（0 错误、0 超时） |
| p50 / p95 / p99 | 86.8ms / 142.4ms / 307.3ms |

- 全链独立验证（verify_multi，200 实例完整走完）：approval1 三人 approve 1739 TPS + approval2 两人 1468 TPS，1000 任务全 APPROVED、0 REJECTED、死信 0。
- 突发测试（1500-3000 TPS）与持续测试（1584.8 TPS）共同证明：**引擎命令容量 1500-3000 TPS**。

### 14.2 全接口链路分段（p50 占比，DEBUG 级）

| 接口 | eval(Redis 抢占) | 分片队列 | WAL | 关键路径合计 | 客户端 p50/p99 |
|---|---|---|---|---|---|
| approve | 20.9ms **36%** | 21.0ms **36%** | 15.8ms **27%** | 57.8ms | 86.8 / 307.3 |
| withdraw | 11.8ms **41%** | 0.1ms | 17.2ms **59%** | 29.0ms | 33.7 / 100.0 |
| jump | 12.4ms **43%** | 0.1ms | 16.6ms **57%** | 29.2ms | 97.4 / 348.3 |
| transfer | 9.8ms **43%** | 0.0ms | 13.2ms **57%** | 23.0ms | 122.7 / 335.9 |
| add-sign | 7.4ms **33%** | 0.0ms | 15.1ms **67%** | 22.6ms | 116.7 / 356.3 |
| reject | 7.1ms **31%** | 0.0ms | 15.8ms **69%** | 22.9ms | 94.7 / 324.2 |
| reject-to-node | 7.3ms **38%** | 0.0ms | 11.8ms **62%** | 19.1ms | 108.6 / 295.3 |

validation/loadExecution/nodeState/schedule 全为 us 级（0%）——纯内存逻辑无瓶颈。每命令耗时构成 = **Redis 幂等抢占 1 跳（30-43%）+ WAL fsync（27-69%）+ 分片队列（密集负载 36%）**；客户端 p50 与关键路径的差值 = HTTP/网络/JSON 开销。

### 14.3 优化历程（14 项，按发现顺序）

| # | 问题 | 证据 | 修复 | 效果 |
|---|---|---|---|---|
| 1 | Sink 逐 ChangeSet 落库 | 22 条/批 × 12-28 次往返，p50 179ms | applyBatch 跨 ChangeSet 合并批量 SQL | SQL 次数 ~137→~14，落库吞吐 ~3 倍 |
| 2 | 批量节点状态落库丢失 | INSERT IGNORE 版本用错 | 用 expectedVersion + 后续 UPDATE +1 | 节点状态完整 |
| 3 | 实例终态落库从未工作 | batchUpdateStatusesIfCurrent 引用不存在属性 | 改 SQL NOW() | "确认未落库"主因修复 |
| 4 | 变量解析/父传播每命令 DB 读 | scheduleAndPost=40ms | needsVariables 按需 + 快速路径 + 变量缓存 | scheduleAndPost 211us |
| 5 | approve 链持续优化 | 分段计时 | WAL 批聚合/缓存/队列调优 | 1308 TPS → 1885 TPS（keep-alive） |
| 6 | 路由索引缺实例级活动节点 | withdraw 每命令 Redis+DB 兜底 | 启动/激活补 putActiveNode | 兜底查询清零 |
| 7 | DB 池假背压 | 等待>0 即拒，池增长期误判 | 改为容量上限×0.9 且等待才背压 | 持续 withdraw 12%→0 拒绝 |
| 8 | WAL 批碎化（高供料超时） | batchSize=1-2，fsync 固定 4ms | 自适应窗口（错峰 5ms/空闲 400us） | 批恢复 20-100，超时消失 |
| 9 | Redis 幂等 2 跳 ~25ms | eval+set 各 ~12ms 远程 RTT | LocalFirst L2 + 异步固化 | 命令时延 -12ms |
| 10 | 路由/幂等写队列永久满 | 共享连接 executePipelined 200 SET 2.3s（原始管道 8ms） | 独立 Lettuce 客户端异步 fire-and-forget | 同步兜底 44785→0，dispatch p50 0.01ms |
| 11 | 分片哈希聚集 | Long.hashCode 对雪花 ID：4 万实例仅落 72/4096 分片 | ShardHash fmix64 统一替换 | queueWait 269→17ms |
| 12 | L1 执行缓存淘汰 | 5 万容量被 13 万实例淘汰，loadExec 退化 15ms | 容量 20 万（配置化） | 回 0.01ms |
| 13 | 持续模式受落库可见性锁 | sink 批窗口 50-200ms 链住每节点一跳 | **PendingTaskFeed 内存待办源** | 持续 170→1584.8 TPS |
| 14 | `/tasks` 无 LIMIT 全量返回 | 50 万行任务表 p50=29.6s（QPS 6.7） | 加 LIMIT 分页（默认 100/最大 500） | p50 5.8s（5.1 倍）、QPS 20（3 倍） |

### 14.4 读接口基线（100 并发 × 15s）

| 接口 | QPS | P50 | P95 | P99 | 一致性级别 |
|---|---|---|---|---|---|
| /instances/{id}/status（纯内存） | **18576** | 4.7ms | 12.6ms | 18.0ms | 强一致 |
| /instances/{id}/detail | **3265** | 28.2ms | 52.2ms | 75.0ms | 强一致 |
| /instances/{id}/variables | **2145** | 46.0ms | 66.1ms | 83.7ms | 强一致 |
| /instances/{id}/current-nodes | **1666** | 58.7ms | 81.1ms | 111.9ms | 强一致 |
| /instances/{id}/records | **1878** | 49.8ms | 82.5ms | 114.7ms | 弱一致（DB） |
| /instances/{id}/tasks | **1331** | 69.0ms | 110.4ms | 155.1ms | DB+待办合并 |
| **/tasks/pending-feed** | **5097** | 18.7ms | 35.3ms | 44.6ms | 内存待办 |
| /tasks?assigneeId=&status= | **20.0** | 5775ms | 6215ms | 6323ms | DB（LIMIT 100 分页后） |
| /definitions/{id}/instances | **355** | 279ms | 377ms | 427ms | 弱一致（DB） |

> `/tasks` 加 LIMIT 后 p50 从 29.6s 降至 5.8s（5.1 倍）；剩余耗时 = 分页 100 行 × N+1 实例查询（`buildNodeKeyById`），可通过 JOIN 或共享缓存进一步优化。

### 14.5 Redis 二级缓存判定

- **读侧 L2 已落地**：LocalFirstIdempotencyStore（Caffeine，同节点重试零 Redis）；路由本地 Caffeine 优先。
- **每命令剩余 1 跳 eval**（Redis 原子抢占）是**跨节点互斥语义**，L2 无法替代（本地缓存给不了多节点互斥）；若要再砍，唯一途径是 Redis 与引擎同机（RTT 5-21ms → <1ms）。
- 幂等/路由的 Redis 副本写入全部异步化（独立连接 fire-and-forget），不占命令热路径。

---

## 15. 使用指南

### 15.1 构建与运行

```bash
# 构建（可执行 fat jar）
JAVA_HOME=<jdk21> mvn -q package -DskipTests
# 运行（默认 ASYNC，端口 8080）
WORKFLOW_DB_HOST=<db> WORKFLOW_DB_PASSWORD=<pwd> \
  java -jar target/workflow-engine-0.1.0-SNAPSHOT.jar
# 测试运行端口
--server.port=8090
# 生产 redis-cluster
--spring.data.redis.cluster.nodes=host1:6379,host2:6379,host3:6379
# 强一致 ACK 模式（命令以 MySQL 事务提交为成功边界）
--workflow.storage-ack-mode=MYSQL
```

### 15.2 流程定义 DSL（JSON）

```json
{
  "processDefId": 1, "version": 1, "startNodeKey": "start",
  "nodes": [
    {"key": "start", "type": "START", "edges": [{"target": "approval1"}]},
    {"key": "approval1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0, 1, 2],
     "edges": [{"target": "approval2"}, {"target": "end", "trigger": "REJECT"}]},
    {"key": "approval2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0, 1],
     "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
    {"key": "end", "type": "END", "edges": []}
  ]
}
```

节点类型：START / APPROVAL / SERVICE_TASK / SCRIPT / TIMER / EXCLUSIVE_GATEWAY / INCLUSIVE_GATEWAY / PARALLEL_GATEWAY / JOIN_GATEWAY / SUB_PROCESS / MULTI_INSTANCE / END。
签核策略：COUNTERSIGN / OR_SIGN / PERCENTAGE（配 `percentageThreshold`）。

连线统一用 `edges` 数组表达（每条含 `target` 必填，可选 `trigger` / `condition`）：

| 字段 | 说明 |
|---|---|
| `target` | 目标节点 key（必填） |
| `trigger` | 触发词，仅 `REJECT`（驳回线）；缺省为无条件线（正常完成即走） |
| `condition` | 条件表达式字符串（如 `amount > 10000`），编译期解析为 `ExpressionIR` |

- 无条件线：节点正常完成（PASS）后走；多条无条件线表示 fan-out 并行分叉。
- 驳回线：`trigger=REJECT`，节点 REJECT 后走。
- 网关：EXCLUSIVE_GATEWAY 选取首个匹配条件线；INCLUSIVE_GATEWAY/PARALLEL_GATEWAY 走全部匹配分支。
- 自环必须配 `loopGuard`。
- 顶层可选 `allowImplicitPassEnd=true`：PASS 无出线时隐式补 END（默认 false，编译期报错）。

### 15.3 测试

```bash
# 全量单元回归（L1/L2，235 用例）
mvn -Dtest='!ComprehensiveFlowSuiteTest,!RealMySqlWalBenchmarkTest,!RealWorkflowEndToEndTest' test
# 真实 E2E（67 场景，需真实 MySQL/Redis）
WORKFLOW_RUN_E2E_SUITE=true WORKFLOW_COMMAND_WAIT_TIMEOUT_MS=15000 \
  WORKFLOW_DB_POOL_CONNECTION_TIMEOUT_MS=15000 mvn -Dtest=ComprehensiveFlowSuiteTest test
# 真实 HTTP+MySQL+Redis 全链路
WORKFLOW_RUN_REAL_E2E=true mvn -Dtest=RealWorkflowEndToEndTest test
# 本地 WAL 基准（含 130s 长时稳定性 + 崩溃恢复校验）
WORKFLOW_RUN_LOCAL_WAL_BENCHMARK=true WORKFLOW_BENCHMARK_LONG_RUNNING_SECONDS=130 \
  mvn -DargLine='-Xmx3g' -Dtest='LocalFileWalBenchmarkTest#measuresLongRunningGroupCommitStabilityAndRecovery' test
```

### 15.4 持续压测（多节点多人）

```bash
# 多节点(2 审批节点 × 3/2 人) 7 接口 × 120s 持续压测（依赖 /tasks/pending-feed 内存待办源）
python3 perf/multi_node_sustained.py 120
# 多人会签全链正确性验证（200 实例完整走完 + DB 最终一致性检查）
python3 perf/verify_multi.py
```

### 15.5 压测工程（系统性能验证）

```bash
# 全部写接口基线（8 端点 × 100 并发 × 1500 任务）
python3 perf/run_baseline.py
# 全部读接口基线（9 端点 × 100 并发 × 15s）
python3 perf/run_reads.py
# 流程形状端到端（8 种形状 × 300-500 实例驱动到完成 + 一致性对账）
python3 perf/run_flow_scenarios.py
# 生成 Markdown 压测报告
python3 perf/make_report.py
```

> 压测工程详见 `perf/README.md`；结果 JSON 在 `perf/results/`。

---

## 16. 已知边界与规划中能力

### 16.1 已知边界（上线前必读）

- **单节点部署语义**：node-count=1 默认；多节点时命令路由依赖 Redis 路由副本 + DB 兜底（最终一致）。
- **幂等异步固化的跨节点窗口**：结果副本异步写 Redis，跨节点重试在窗口内返回 WF-1052（可重试）；双执行边界与原同步设计等价（Redis TTL 到期语义一致）。
- **路由键无 TTL**（跨节点长期映射），随业务持续增长，需配套定期清理策略。
- **RedisAsyncWriter 连接配置 fail-fast**：单机走 host/port/password，集群必须配 cluster.nodes；配错启动即报错（显式失败，非运行期炸）。
- **分片哈希为 fmix64**：全新部署无影响；若存在存量数据（pending_change/shard_flush_offset/WAL 段），需按新哈希迁移检查点。
- **WAL fsync ~4ms 为磁盘物理下限**：单盘 4 通道为甜点；16 通道在单盘上反而变差（磁盘无法并行过多 fsync）。
- **待办任务源与任务查询的最终一致**：pending-feed 基于内存，进程重启后由 DB 兜底重建。
- **Join 半汇聚过期清理**：`maybeCleanupStaleJoins` 每 300s 清空 joinArrivals（WARN 提示需重放）——极端情况下挂起 Join 需人工确认。

### 16.2 规划中能力（明确标注未实现）

- **runtime_snapshot** 快照表（SnapshotRepository/MyBatisSnapshotRepository）：规划骨架，无运行时消费者。
- **Intent.REVERT_TO_SNAPSHOT**：仅声明，`DefaultExecutor` 无处理分支。
- **JobType 扩展**：AUTO_TRANSITION / CROSS_NODE_RECONCILE / RETRY / COMPENSATION / DEAD_LETTER_REDRIVE / SHARD_MIGRATION 枚举已定义，仅 TIMEOUT 有处理器。
- **多节点一致性协议**：当前 node-count>1 的写路由与恢复按分片静态归属实现，跨节点强一致互斥依赖 Redis EVAL（幂等）与 WAL 重放（恢复）。

---

## 17. 二次开发指南

### 17.1 扩展点总览

| 扩展点 | 接口/基类 | 注册方式 | 示例 |
|---|---|---|---|
| 节点运行时 | `NodeRuntime`（execute 返回 NodeExecutionResult） | `DefinitionScopedNodeRuntimeRouter` 按定义组装 | ApprovalNodeRuntime/GatewayNodeRuntime |
| 自动节点处理器 | `AutomaticNodeHandler` | 处理器白名单；无处理器 fail-closed | SERVICE_TASK/SCRIPT/TIMER |
| 签核策略 | `SignStrategy`（evaluate 返回 StrategyResult） | `WorkflowRuntimeConfiguration` 注入 strategyRegistry | Countersign/OrSign/PercentageSign |
| 事件监听 | `EventListener`（onEvent） | EventDispatcher 注册 | SubProcessCompletionListener |
| 权限策略 | `PermissionPolicy`（canExecute/canAssign） | 配置注入 | AllowListPermissionPolicy |
| 路由索引 | `RouteIndex` / `TaskRouteRepository` | 配置注入 | AsyncRouteIndex（本地+Redis）/MyBatis 兜底 |
| 持久化 Sink | `StorageSink`（write/writeBatches/moveToDeadLetter/acknowledgeExpectedConflict/lastCheckpoint） | 配置注入 | MyBatisStorageSink |
| 组织/角色 | `OrganizationDirectory` / `RoleResolver` | 配置注入 | InMemoryOrganizationDirectory |
| 子流程解析 | `SubProcessResolverRegistry` | 注册解析器 | 按 key 解析子流程定义 |

### 17.2 新增一个节点类型（最小步骤）

1. 实现 `NodeRuntime`：`execute(NodeExecutionCommand)` 返回 `NodeExecutionResult(changeSet, signals)`；
   - 只操作 `command.nodeState()` 与 `command.variables()`，**不得访问数据库**（一切持久化走 ChangeSet）；
   - 推进 Token 用 `KernelSignal`（MOVE/FORK/JOIN/SPAWN_SCOPE），目标节点 key 必须存在于编译图；
2. 在 `DefinitionScopedNodeRuntimeRouter` 按 `NodeType` 组装并缓存；
3. 定义 DSL 增加节点类型映射（`JsonDefinitionCompiler`/`NormalizeStage`）；
4. 加 E2E 场景（ComprehensiveFlowSuiteTest 新方法）。

### 17.3 新增一个签核策略

1. 实现 `SignStrategy.evaluate(NodeState copy, List<Command> batch)`：
   - **在副本上评估**（`state.copy()`），只改变量不写库；
   - 返回 `StrategyResult.terminate(status)` 或 `pending()`；终态后命令的 taskId 放入 `lateIneffectiveTaskIds`；
2. 在 `WorkflowRuntimeConfiguration` 的 strategyRegistry 注册；
3. DSL 增加策略名映射（`ExecutionGraphNode.signStrategyType`）。

### 17.4 新增一个事件监听器

1. 实现 `EventListener.onEvent(DispatchedEvent)`；
2. 在 EventDispatcher 注册；事件与业务 ChangeSet 同事务落库（`EventChange` + Outbox），重启不丢；
3. 监听器失败 → 整批事件标记 FAILED（供监控重驱），不会丢失。

### 17.5 核心不变量自查清单（改代码前必读）

- [ ] 命令 ACK 前必须完成 WAL 持久化（`durableCommitter.submit().join()`）；
- [ ] 内存发布（Holder/L1/路由/待办）必须在 WAL 确认后；
- [ ] 节点运行时不得直接访问数据库（一切走 ChangeSet）；
- [ ] 分片键必须使用 `ShardHash`（不得自创哈希）；
- [ ] `nodeIdFor` 公式不得改动（5 处复制保持一致）；
- [ ] 新表必须有确定性 ID（重放幂等）或 INSERT IGNORE 幂等；
- [ ] 异步落库失败必须走失败三分（重试/收敛/死信），不得静默丢弃；
- [ ] 状态变更必须带乐观锁版本（expectedVersion + CAS）；
- [ ] 崩溃恢复重放路径必须幂等（LSN 防重放 + saveIfNewer + INSERT IGNORE）。

### 17.6 调试技巧

- **链路分段日志**：`--logging.level.com.workflow=DEBUG` 开启 `命令分段`（validation/loadExecution/nodeState/scheduleAndPost/wal us 级）+ `命令分段3`（postWalBlock 子块）+ `幂等抢占/固化` + `分片命令开始执行`（queueWait）；
- **WAL 画像**：`-Dwal.profile=1` 输出通道 pollWait/drain/supplement/complete 分位数；
- **指标**：`workflow.runtime-metrics-log-interval-ms` 开启 RuntimeMetrics 周期输出；
- **SQL 归因**：`MyBatisSqlMetricsInterceptor` 统计 mapped SQL 耗时；
- **恢复验证**：`LocalFileWalBenchmarkTest#measuresLongRunningGroupCommitStabilityAndRecovery` 130s 崩溃恢复校验（recovered==submitted、LSN 单调、CRC 全过）。
