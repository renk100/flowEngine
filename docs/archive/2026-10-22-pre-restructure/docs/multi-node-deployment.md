# 多节点部署指南

本文覆盖静态分片多节点部署的**路由、互斥、一致性边界与运维操作**。引擎不依赖 ZK/etcd 等外部协调组件，
一切协调基于现有 MySQL（心跳、租约、CAS）。

## 1. 部署拓扑与静态分片

```
             ┌──────────────────────────────┐
客户端/网关 ──►│ 按 instanceId 一致性路由      │
             └──┬────────────┬──────────────┘
                ▼            ▼
          nodeId=0      nodeId=1        ...（node-count=N）
          shard%N==0    shard%N==1
                │            │
                └──────┬─────┘
                  MySQL / Redis（共享）
```

- **分片公式**：`shard = fmix64(instanceId) % shard-count`，`owner = shard % node-count`（`ModuloShardOwnership`）。
- **配置**（每节点）：`workflow.node-id`（唯一，0..4095）、`workflow.node-count`（集群总节点数）、
  `workflow.shard-count`（默认 4096，变更需迁移，见 §6）。
- **路由依据**：`GET /api/v1/cluster/shard-owner?instanceId=...` 返回 `ownerNodeId`。
  网关按 instanceId 做一致性哈希路由，或调用本端点查询（可缓存 shard→owner 映射）。
- **非归属命令**：返回 `409 WF-3102`（携带归属节点，不可重试）——这是**路由错误**，
  与 `503 WF-3501`（繁忙可重试）严格区分，网关应按 owner 转发而不是盲目重试。
- **start 特例**：新实例 ID 由接收节点现场生成，采用**归属亲和分配**（`LocalOwnedIdAllocator`：
  采样直到 ID 归属本节点），保证"创建节点 = 归属节点"——客户端无需预知归属即可任意节点发起。

## 2. 唯一 nodeId 与节点心跳（防双实例）

同一 nodeId 双进程会同时消费同一分片（重复建任务/WAL 双写）。启动时 `NodeHeartbeatService`：

1. CAS 抢占"心跳已过期（>30s）"的行，或首次插入；
2. 两者都失败 → 启动失败（`节点编号冲突`），提示配置唯一 node-id；
3. 运行期每 10 秒续约；宕机后心跳过期，新实例自动接管（无需人工清理）。

| 配置 | 默认 | 说明 |
|---|---|---|
| `workflow.node-heartbeat-lease-seconds` | 30 | 心跳租约；超过视为宕机 |
| `workflow.node-heartbeat-interval-seconds` | 10 | 续约间隔（须 < 租约） |

## 3. 领取租约与崩溃回收

所有"领取-执行"分离的后台通道都用 **claimed_at 租约 + 周期回收**，节点在领取后崩溃不会卡死：

| 通道 | 领取状态 | 回收动作 | 配置 |
|---|---|---|---|
| 超时任务 `scheduled_job` | RUNNING(1) | 重置 PENDING 重调度（attempt_count 回退） | `workflow.job-claim-lease-seconds`=300 |
| 事件 `event_outbox` | PROCESSING(3) | 重置 PENDING 重投（at-least-once，监听器需幂等） | `workflow.event-claim-lease-seconds`=60 |
| 异步续跑 `activation_intent` | PROCESSING(1) | 退避重试→FAILED 交管理员（`/admin/activation-intents`） | 5s 周期扫描 |

> 事件投递是 **at-least-once**：监听器必须幂等（重复事件不应产生副作用）。

## 4. 一致性边界（重要）

| 能力 | 单节点 | 多节点 |
|---|---|---|
| 写命令（审批/退回/跳转…） | 强一致（实例分片串行） | 强一致（网关路由到 owner 后同单节点） |
| 单实例强一致读（detail/status/current-nodes/tasks/records） | ACK 后立即可见 | **粘性路由到 owner 后**立即可见；跨节点读只能读异步落库基线 |
| `pending-feed` 待办流 | 全量 | **节点本地**：消费方需聚合所有节点或改用 `/tasks?assigneeId=`（DB 基线+本地补差） |
| 跨实例聚合（definitions/{id}/instances、sub-processes） | 最终一致 | 最终一致 |

**网关粘性要求**：同一实例的读请求也应路由到 owner（与写一致），否则弱一致窗口内可能读到旧状态。

## 5. 宕机数据窗口与三种取舍

ACK 语义（默认 `storage-ack-mode=ASYNC`）：请求等待**本节点本地 WAL fsync**，DB 异步落库。
因此**节点永久宕机（磁盘损毁）时，未刷盘的已 ACK 变更会丢失**——其他节点无法恢复（WAL 是节点本地文件）。

| 取舍 | 配置/做法 | 代价 |
|---|---|---|
| A. 强一致 ACK | `workflow.storage-ack-mode=MYSQL` | 每命令等待 DB 事务提交（吞吐下降，远程库 RTT 敏感） |
| B. WAL 盘复制 | `workflow.wal-directory` 指向 RAID/网络复制盘 | 存储成本；故障切换需人工 |
| C. 接受窗口 | 保持默认 ASYNC | 节点永久宕机 = 未刷盘窗口（通常 <1s 数据量）丢失 |

生产建议：核心流程用 A；高吞吐场景用 B/C 并接受"节点整体损毁"的低概率窗口。
崩溃重启（进程级）不受影响：本地 WAL 完整，`RecoveryOrchestrator` 启动重放。

## 6. 扩缩容操作（需停机窗口）

`node-count` 变更会改变分片归属，**运行中不可动态修改**。步骤：

1. **停写**：网关摘除全部节点流量（或置维护模式）；
2. 等待各节点 WriteBuffer 落库追平：观察 `SELECT COUNT(*) FROM pending_change WHERE status=0` 归零，
   且 `shard_flush_offset` 推进到最新；
3. 修改所有节点 `workflow.node-count`（新值）与各自的 `workflow.node-id`（0..N-1 唯一）；
4. 依次重启（心跳会阻止同 nodeId 并发启动）；
5. **校验**：逐节点调用 `/api/v1/cluster/identity` 确认身份；对若干实例调用
   `/api/v1/cluster/shard-owner` 与网关路由结果比对；抽查审批命令无 WF-3102；
6. 恢复流量。

> `shard-count` 变更属于破坏性操作（存量实例归属全变），需要数据迁移工具支持，当前版本不支持在线变更。

## 7. Redis 的角色与降级

Redis 承载两类**可重建派生数据**（非事实源）：

1. **任务路由索引**（taskId → instanceId/nodeId/executionId）：本地 LRU 优先，未命中查 Redis，再回退 DB；
   写路径为"本地先可见 + 有界单写者异步刷新"；任务路由键带 30 分钟 TTL，活动节点集合在节点/实例终态时回收。
2. **幂等结果副本**：本地 L2 缓存为热路径，Redis 为跨节点去重；Redis 不可用时 **fail-open**
   （降级为节点内幂等，跨节点去重由 NodeState/Execution 乐观锁兜底）。

**单节点部署**可开启 `workflow.route-index-local-only=true`：完全不建 Redis 客户端
（无重连告警、无 Redis 依赖），热点走本地 LRU、未命中回退 DB。

## 8. 相关端点

| 端点 | 用途 |
|---|---|
| `GET /api/v1/cluster/shard-owner?instanceId=` | 网关路由查询（ownerNodeId） |
| `GET /api/v1/cluster/identity` | 本节点身份（nodeId/nodeCount/shardCount），运维探活 |
| `GET /api/v1/admin/activation-intents` | 异步续跑异常排查（PENDING/ERROR/FAILED） |
| `POST /api/v1/admin/activation-intents/{id}/retry` | FAILED 意图人工重试 |
