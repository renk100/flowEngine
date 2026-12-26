/** 模块说明：流程引擎源码文件 ChangeSet.java。 */
package com.workflow.changeset;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import com.workflow.runtime.model.ExecutionToken;

/**
 * <h2>持久化信封——整个引擎最核心的数据结构</h2>
 *
 * <p>ChangeSet 是"一次命令产生的全部业务变更"的统一载体，贯穿三条链路：</p>
 * <pre>
 * 命令链路：Kernel 节点执行器生成 → WAL 持久化（fsync）→ 内存态发布 → ACK
 * 落库链路：WAL 确认后 → WriteBuffer 分片队列 → 跨分片聚合 → Sink 单事务批量写
 * 恢复链路：启动时按分片检查点重放未落库 ChangeSet → WriteBuffer 补刷
 * </pre>
 *
 * <h3>生命周期</h3>
 * <ol>
 *   <li><b>创建</b>：节点执行器（ApprovalNodeExecutor 等）或 WorkflowInstanceService 创建空 ChangeSet</li>
 *   <li><b>填充</b>：DefaultPlannedActionApplier 将 PlannedAction 落到 ChangeSet；各节点追加审计/事件/变量等</li>
 *   <li><b>调度链合并</b>：kernel.schedule 多轮 dispatch 的 ChangeSet 通过 merge() 合并为一个</li>
 *   <li><b>WAL 写入</b>：WalGroupCommitChannel.appendBatch → 序列化为 JSON → 文件写入 + fsync</li>
 *   <li><b>freeze</b>：WAL 写入前冻结（List.copyOf 不可变化），保证日志内容稳定</li>
 *   <li><b>内存发布</b>：WAL 确认后 → pendingChangeStore.update + nodeStateContainerManager.publish + 路由/待办</li>
 *   <li><b>异步落库</b>：WriteBuffer.offer → 跨分片聚合 → MyBatisStorageSink.applyBatch 单事务写全部表</li>
 *   <li><b>确认落库</b>：pending_change markFlushed + shard_flush_offset 推进 + pendingChangeStore.evict</li>
 * </ol>
 *
 * <h3>freeze 机制</h3>
 * <p>WAL 写入前调用 {@code freeze()}，之后所有 setter 通过 {@code assertMutable()} 拒绝修改。
 * 这保证 WAL 中记录的内容与后续异步落库的内容完全一致——如果落库阶段还能修改 ChangeSet，
 * 可能导致 WAL 中记录的变更与实际落库的不一致。</p>
 *
 * <h3>字段分组说明</h3>
 * <pre>
 * ┌─ 身份 ──────────── instanceId / nodeId / traceId / lsn
 * ├─ 节点状态 ────────── nodeStatusChange / nodeStatusChanges
 * ├─ 任务 ───────────── taskChanges / newTasks / taskRelationChanges
 * ├─ 实例控制面 ──────── instanceStatusChange / instanceStartChange / currentNodeChange
 * ├─ 流转记录 ────────── transitionLogChanges
 * ├─ 变量 ───────────── formVarChanges
 * ├─ 审计 ───────────── auditEntries
 * ├─ 事件 ───────────── eventChanges
 * ├─ 定时任务 ────────── scheduledJobChanges
 * ├─ 跨节点激活 ──────── nodeActivationRecords
 * ├─ Join 半汇聚 ─────── joinArrivals / joinArrivalRemovals
 * ├─ 网关 fork 组 ────── forkGroupChanges / forkGroupRemovals
 * ├─ Token 快照 ──────── tokenSnapshots
 * └─ 子流程 ──────────── subProcessLaunches / subProcessRelationChanges
 * </pre>
 */
public class ChangeSet {
    // ────────────────────────────────────────────────────────────────
    // 身份字段
    // ────────────────────────────────────────────────────────────────

    /** 所属流程实例 ID。WriteBuffer 按此值计算分片（ShardHash.shardOf），路由到正确的落库队列。 */
    private Long instanceId;

    /** 触发本 ChangeSet 的节点聚合 ID（可能为 null——如 start 命令时尚未分配节点 ID）。 */
    private Long nodeId;

    /** 链路追踪 ID，从 HTTP 请求头透传，用于分布式追踪。写入 pending_change.trace_id 列。 */
    private String traceId;

    /**
     * 本地 WAL 序号（Snowflake ID，全局单调递增）。
     * <p>由 WalGroupCommitChannel 在 appendBatch 时分配。LSN 是整个引擎的"时间线"：</p>
     * <ul>
     *   <li>NodeState.lastAppliedLsn 用它做防重放（shouldSkip: lsn ≤ lastApplied 则跳过）</li>
     *   <li>PendingChangeStore 按 LSN 排序待落库 ChangeSet，evict(flushedLsn) 按头清理</li>
     *   <li>审计/事件/定时任务的确定性 ID 由 LSN 派生（lsn&lt;&lt;8 ^ index），重放幂等</li>
     *   <li>shard_flush_offset.last_flushed_lsn 记录每个分片的落库检查点</li>
     * </ul>
     * <p>注意：setLsn 不调 assertMutable——因为 freeze 后仍需设置 LSN（WAL 写入时分配）。</p>
     */
    private Long lsn;

    private boolean frozen;

    // ────────────────────────────────────────────────────────────────
    // 节点状态变更
    // ────────────────────────────────────────────────────────────────

    /**
     * 主节点状态变更（兼容单节点场景的旧字段）。
     * <p>例：approval1 节点从 PENDING → APPROVED（会签全部通过后）。</p>
     * <p>落库：node_aggregate 表（INSERT IGNORE + CASE WHEN 批量 CAS）。</p>
     * <p>由 DefaultPlannedActionApplier.TERMINATE_NODE 计划动作产生。</p>
     */
    private NodeStatusChange nodeStatusChange;

    /**
     * 多节点状态变更列表（自动流转链可能经过多个节点，每个节点的状态变更都记录在这里）。
     * <p>getNodeStatusChanges() 统一返回 nodeStatusChange + nodeStatusChanges 的合并视图。</p>
     */
    private List<NodeStatusChange> nodeStatusChanges = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 任务变更
    // ────────────────────────────────────────────────────────────────

    /**
     * 任务状态变更列表（审批/驳回/转办/作废等）。
     * <p>每条 TaskStatusChange 记录 (taskId, oldStatus, newStatus, expectedVersion)，
     * 落库时用 batchUpdateStatusesIfVersionMatch 做 CASE WHEN 批量 CAS——
     * 版本不匹配说明已被并发命令覆盖，整批回滚进入业务竞争收敛。</p>
     * <p>同时用于 PendingTaskFeed.complete(taskId)——任务不再是待办状态时从内存待办源移除。</p>
     */
    private List<TaskStatusChange> taskChanges = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 流程变量
    // ────────────────────────────────────────────────────────────────

    /**
     * 流程变量变更（key → FormVariableChange）。
     * <p>由审批命令携带的 variables 或子流程回写产生。</p>
     * <p>落库：form_variable 表批量 upsert（同批同键冲突走顺序路径保证顺序）。</p>
     * <p>同时触发 reassessPendingGateways——变量更新后重评估挂起的条件网关。</p>
     */
    private Map<String, FormVariableChange> formVarChanges = new HashMap<>();

    // ────────────────────────────────────────────────────────────────
    // 审计
    // ────────────────────────────────────────────────────────────────

    /**
     * 审计日志条目（谁在什么时候对什么任务做了什么操作）。
     * <p>每条 AuditEntry 有确定性 ID（lsn&lt;&lt;8 ^ shard&lt;&lt;4 ^ index），重放幂等。</p>
     * <p>落库：audit_log 表批量插入。</p>
     */
    private List<AuditEntry> auditEntries = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 新任务
    // ────────────────────────────────────────────────────────────────

    /**
     * 本命令激活节点时创建的新任务列表。
     * <p>由 ApprovalNodeExecutor.activationIntents 产生（每个 assignee 一个任务）。</p>
     * <p>落库：task_instance 表批量插入。</p>
     * <p>同时驱动 routeIndex.putTaskRoute + putActiveNode + pendingTaskFeed.register——
     * 新任务立即可被路由和消费。</p>
     */
    private List<NewTask> newTasks = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 加签 / 转办关系
    // ────────────────────────────────────────────────────────────────

    /**
     * 加签/转办的任务关系变更。
     * <p>TaskRelationChange(newTaskId, parentTaskId, childTaskId, relationType, position)。</p>
     * <p>落库：task_relation 表批量插入（INSERT IGNORE，子任务 ID 做主键保证重放幂等）。</p>
     */
    private List<TaskRelationChange> taskRelationChanges = new ArrayList<>();
    /** 在途任务与新派生委托配对任务的双向互斥链接变更。 */
    private List<TaskPeerLinkChange> taskPeerLinkChanges = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 跨节点激活
    // ────────────────────────────────────────────────────────────────

    /**
     * 跨节点激活命令列表。
     * <p>当审批完成 / jump / reject-to-node 需要激活下一个节点时产生。
     * Kernel 的 applySignals 消费这些命令，将 Token 移动到目标节点并激活。</p>
     * <p>例：approve 通过 approval1 后 → activateTargetNode("approval2") → Kernel Signal MOVE。</p>
     */
    private List<NodeActivationRecord> nodeActivationRecords = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // Join 半汇聚
    // ────────────────────────────────────────────────────────────────

    /**
     * Join 到达记录（并行分支到达汇聚节点时写入）。
     * <p>持久化到 join_arrival 表，崩溃恢复时由 rebuildJoinArrivals 重建内存半汇聚。</p>
     * <p>消费方：DefaultWorkflowKernel.applyJoin 判断是否达到汇聚阈值。</p>
     */
    private List<JoinArrivalChange> joinArrivals = new ArrayList<>();

    /**
     * Join 到达清理记录（汇聚完成时写入，删除 join_arrival 表中已达阈值的行）。
     * <p>与 joinArrivals 配对：先 INSERT 到达记录，达到阈值后 DELETE 清理 + completedJoins 防重挂起。</p>
     */
    private List<JoinArrivalRemoval> joinArrivalRemovals = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 网关 fork 组
    // ────────────────────────────────────────────────────────────────

    /**
     * 网关 fork 组汇聚配额变更（fork 时登记 expectedCount，分支剔除时更新 droppedCount）。
     * <p>落库：fork_group_state 表按 forkTokenId 幂等 upsert，与节点状态/Token 快照同一 WAL。</p>
     * <p>恢复：RecoveryOrchestrator 启动时重建 Kernel 内存 fork 组，Join 才能继续按实际分支数汇聚。</p>
     */
    private List<ForkGroupChange> forkGroupChanges = new ArrayList<>();

    /**
     * 网关 fork 组清理事件（Join 收敛完成时写入）。
     * <p>落库：删除 fork_group_state 对应行，保证表只保留在途 fork 组，避免历史数据膨胀。</p>
     */
    private List<ForkGroupRemoval> forkGroupRemovals = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // Token 快照
    // ────────────────────────────────────────────────────────────────

    /**
     * Token 树快照列表（不可变 ExecutionToken）。
     * <p>每次命令推进 Token（MOVE/FORK/merge）都会产生新的 ExecutionToken 快照，
     * 全部加入 ChangeSet 确保 WAL 确认后 L1 缓存和落库的一致性。</p>
     * <p>落库：execution_token 表批量 upsert（saveIfNewer CAS，按 last_applied_lsn 比较防止旧覆盖新）。</p>
     * <p>恢复：RecoveryOrchestrator 重放时按 saveIfNewer 恢复 Token 树。</p>
     */
    private List<ExecutionToken> tokenSnapshots = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 定时任务
    // ────────────────────────────────────────────────────────────────

    /**
     * 持久化调度任务（节点超时等）。
     * <p>由 ApprovalNodeExecutor.appendTimeoutSchedule 在节点激活时产生，
     * scheduled_at = now + afterSeconds，确定性 ID = lsn&lt;&lt;8 ^ index（重放幂等）。</p>
     * <p>落库：scheduled_job 表批量插入（INSERT IGNORE）。</p>
     * <p>消费：JobScheduler 500ms 轮询 selectDue → TimeoutJobHandler → TIMEOUT_TRIGGER 命令。</p>
     */
    private List<ScheduledJobChange> scheduledJobChanges = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 事件
    // ────────────────────────────────────────────────────────────────

    /**
     * 业务事件（Outbox 模式）。
     * <p>与业务 ChangeSet 同事务落库（event_outbox 表 batchInsertIgnore），
     * 由 EventDispatcher 异步批量领取并回调 EventListener。</p>
     * <p>例：SUB_PROCESS_COMPLETED（子流程完成）、TASK_TIMEOUT_NOTIFICATION（任务超时通知）。</p>
     * <p>确定性 ID = lsn&lt;&lt;8 ^ index，重放幂等。</p>
     */
    private List<EventChange> eventChanges = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 异步激活意图
    // ────────────────────────────────────────────────────────────────

    /**
     * 异步流转激活意图列表（TransitionMode.ASYNC 专用）。
     * <p>决策单元（任务/节点终态 + 路由决策）提交时，把"Token 已推进但节点未激活"
     * 的位置落成激活意图，与决策单元同一 WAL 记录原子提交；WAL 确认后由异步驱动
     * 消费，每个意图跑一段自动链（独立 WAL 单元），直至下一个"人点"。</p>
     * <p>落库：activation_intent 表批量插入（确定性 ID = lsn&lt;&lt;8 ^ index，重放幂等）。</p>
     * <p>消费方：KernelCommandSubmitter.triggerAsyncContinuation → processPendingActivations。</p>
     */
    private List<ActivationIntent> activationIntents = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 实例控制面
    // ────────────────────────────────────────────────────────────────

    /**
     * 流程实例状态变更（RUNNING→COMPLETED / RUNNING→CANCELED）。
     * <p>由 approve 最终节点完成（实例 COMPLETED）或 withdraw（实例 CANCELED）产生。</p>
     * <p>落库：process_instance 表批量 CAS 更新（batchUpdateStatusesIfCurrent）。</p>
     * <p>同时触发：nodeStateContainerManager.publishStatus + 终态 evict + 子流程终态事件。</p>
     */
    private InstanceStatusChange instanceStatusChange;

    /**
     * 流程启动控制面变更（start 命令的初始状态写入）。
     * <p>包含 processDefId/version/startedBy/variables/parentProcessInstanceId/subProcessDepth 等。</p>
     * <p>落库：process_instance 表批量插入。</p>
     */
    private InstanceStartChange instanceStartChange;

    /**
     * 当前节点变更（实例的活动节点从一个节点移动到另一个节点）。
     * <p>落库：current_nodes 表批量 upsert。</p>
     * <p>消费方：InstanceQueryService.queryCurrentNodes（强一致查询叠加内存后返回）。</p>
     */
    private CurrentNodeChange currentNodeChange;

    // ────────────────────────────────────────────────────────────────
    // 流转记录
    // ────────────────────────────────────────────────────────────────

    /**
     * 流转记录（节点 A → 节点 B 的历史轨迹）。
     * <p>由 DefaultWorkflowKernel.recordNodeTransitions 在每次 dispatch 后记录。</p>
     * <p>落库：node_transition_log 表批量插入（确定性 ID，重放幂等）。</p>
     * <p>消费方：GET /instances/{id}/records 弱一致查询。</p>
     */
    private final List<TransitionLogChange> transitionLogChanges = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 子流程
    // ────────────────────────────────────────────────────────────────

    /**
     * 子流程启动意图列表（独立实例模式）。
     * <p>由 SubProcessNodeExecutor 产生：解析目标 key、预生成子实例 ID、父 Token 挂起。</p>
     * <p>WAL 确认后由 SubProcessCoordinator.launchChildren 逐个启动子实例（新实例直跑不占父分片 Worker 防死锁）。</p>
     */
    private List<SubProcessLaunchChange> subProcessLaunches = new ArrayList<>();

    /**
     * 子流程父子关系变更。
     * <p>包含 parent/child 实例 ID、完成条件（ALL/ANY/M_OF_N）、异常策略（WAIT/CONTINUE/TERMINATE_PARENT）、
     * 变量回写配置。</p>
     * <p>落库：sub_process_relation 表批量插入，与父 ChangeSet 同批（原子）。</p>
     */
    private List<SubProcessRelationChange> subProcessRelationChanges = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 动作级撤回可逆台账
    // ────────────────────────────────────────────────────────────────

    /** 本命令产生的可撤回动作快照（与业务变更同一 WAL/WriteBuffer 提交，热路径零额外 DB I/O）。 */
    private List<ActionRecallRecord> actionRecallRecords = new ArrayList<>();

    /** 本命令为 RECALL 时需要标记为 RECALLED 的源动作记录 ID 列表。 */
    private List<Long> recalledRecordIds = new ArrayList<>();

    /** 跨实例撤回失败触发补偿时，需要由 RECALLED 恢复为 ACTIVE 的动作台账 ID 列表（随 WAL/DB 同事务落库）。 */
    private List<Long> reactivatedRecordIds = new ArrayList<>();

    // ────────────────────────────────────────────────────────────────
    // 动态指派与退回路由状态
    // ────────────────────────────────────────────────────────────────

    /** 前置审批节点对后续审批节点审批人或网关分支的动态指派变更（随 WAL/WriteBuffer 同事务提交）。 */
    private List<NodeDesignationChange> nodeDesignationChanges = new ArrayList<>();

    /** 退回路由状态变更（直送栈推入/消费、顺序退回清栈、退回至开始节点状态）。 */
    private List<ReturnRouteChange> returnRouteChanges = new ArrayList<>();

    /** 温层表单数据修订指针变更（WAL 只携带 revisionId，不携带大体积 JSON 正文）。 */
    private FormRevisionChange formRevisionChange;

    /** 流程定义版本重绑定与待补充升级变量变更（随 WAL 原子提交）。 */
    private InstanceDefinitionRebindChange definitionRebindChange;

    // ────────────────────────────────────────────────────────────────
    // freeze 机制
    // ────────────────────────────────────────────────────────────────

    /**
     * 冻结变更集——WAL 写入前调用。
     *
     * <p>将全部可变集合替换为不可变副本（List.copyOf / Map.copyOf），此后：</p>
     * <ul>
     *   <li>任何 setter 调用 assertMutable() 抛 IllegalStateException</li>
     *   <li>保证 WAL 中序列化的 JSON 与后续异步落库的内容完全一致</li>
     *   <li>保证多线程环境下（WAL 写入线程 + 内存发布线程）看到的 ChangeSet 内容相同</li>
     * </ul>
     * <p>注意：setLsn 不受 freeze 限制——WAL 写入时需要设置 LSN（freeze 后分配）。</p>
     */
    public void freeze() {
        frozen = true;
        taskChanges = List.copyOf(taskChanges);
        formVarChanges = Map.copyOf(formVarChanges);
        auditEntries = List.copyOf(auditEntries);
        newTasks = List.copyOf(newTasks);
        taskRelationChanges = List.copyOf(taskRelationChanges);
        taskPeerLinkChanges = List.copyOf(taskPeerLinkChanges);
        nodeActivationRecords = List.copyOf(nodeActivationRecords);
        joinArrivals = List.copyOf(joinArrivals);
        joinArrivalRemovals = List.copyOf(joinArrivalRemovals);
        forkGroupChanges = List.copyOf(forkGroupChanges);
        forkGroupRemovals = List.copyOf(forkGroupRemovals);
        tokenSnapshots = List.copyOf(tokenSnapshots);
        nodeStatusChanges = List.copyOf(nodeStatusChanges);
        scheduledJobChanges = List.copyOf(scheduledJobChanges);
        eventChanges = List.copyOf(eventChanges);
        activationIntents = List.copyOf(activationIntents);
        subProcessLaunches = List.copyOf(subProcessLaunches);
        subProcessRelationChanges = List.copyOf(subProcessRelationChanges);
        actionRecallRecords = List.copyOf(actionRecallRecords);
        recalledRecordIds = List.copyOf(recalledRecordIds);
        reactivatedRecordIds = List.copyOf(reactivatedRecordIds);
        nodeDesignationChanges = List.copyOf(nodeDesignationChanges);
        returnRouteChanges = List.copyOf(returnRouteChanges);
    }

    /** 方法说明：校验变更集仍可修改，已冻结时抛出状态异常。 */
    private void assertMutable() {
        if (frozen) {
            throw new IllegalStateException("ChangeSet is frozen after WAL confirmation");
        }
    }

    // ────────────────────────────────────────────────────────────────
    // getter / setter（关键方法加注释）
    // ────────────────────────────────────────────────────────────────

    /** 方法说明：读取所属实例 ID。 */
    public Long getInstanceId() { return instanceId; }

    /** 方法说明：设置所属实例 ID（WAL 合并时可能从子 ChangeSet 继承）。 */
    public void setInstanceId(Long instanceId) {
        assertMutable();
        this.instanceId = instanceId;
    }

    /** 方法说明：读取触发节点 ID。 */
    public Long getNodeId() { return nodeId; }

    /** 方法说明：设置触发节点 ID。 */
    public void setNodeId(Long nodeId) {
        assertMutable();
        this.nodeId = nodeId;
    }

    /** 方法说明：读取链路追踪 ID。 */
    public String getTraceId() { return traceId; }

    /** 方法说明：设置链路追踪 ID。 */
    public void setTraceId(String traceId) {
        assertMutable();
        this.traceId = traceId;
    }

    /**
     * 读取 WAL 序号。setLsn 不调 assertMutable——WAL 写入时需要设置 LSN（freeze 后分配）。
     */
    public Long getLsn() { return lsn; }

    /** 方法说明：设置 WAL 序号（由 WalGroupCommitChannel 在 appendBatch 时分配）。 */
    public void setLsn(Long lsn) { this.lsn = lsn; }

    /**
     * 读取主节点状态变更（兼容单节点场景）。
     * <p>返回 null 表示本命令没有节点状态变更（如纯转办）。</p>
     */
    public NodeStatusChange getNodeStatusChange() { return nodeStatusChange; }

    /**
     * 设置节点状态变更。
     * <p>智能路由：首次设置写入主字段，后续设置追加到 nodeStatusChanges 列表
     * （自动流转链可能经过多个节点，每个节点的状态变更都要记录）。</p>
     */
    public void setNodeStatusChange(NodeStatusChange nodeStatusChange) {
        assertMutable();
        if (nodeStatusChange == null) return;
        if (this.nodeStatusChange == null) {
            this.nodeStatusChange = nodeStatusChange;
        } else {
            this.nodeStatusChanges.add(nodeStatusChange);
        }
    }

    /** 方法说明：按原顺序整体替换本批次节点状态变更（用于自动节点重入时校准乐观锁版本）。 */
    public void replaceNodeStatusChanges(List<NodeStatusChange> updated) {
        assertMutable();
        this.nodeStatusChange = null;
        this.nodeStatusChanges.clear();
        if (updated != null) {
            updated.forEach(this::setNodeStatusChange);
        }
    }

    /**
     * 读取全部节点状态变更（按执行顺序）。
     * 统一合并主字段和列表字段，保证调用方拿到完整视图。
     */
    public List<NodeStatusChange> getNodeStatusChanges() {
        if (nodeStatusChange == null) return List.copyOf(nodeStatusChanges);
        if (nodeStatusChanges.isEmpty()) return List.of(nodeStatusChange);
        List<NodeStatusChange> all = new ArrayList<>(nodeStatusChanges.size() + 1);
        all.add(nodeStatusChange);
        all.addAll(nodeStatusChanges);
        return List.copyOf(all);
    }

    /** 反序列化恢复多节点状态变更集合（WAL 重放时 JSON 反序列化调用）。 */
    public void setNodeStatusChanges(List<NodeStatusChange> changes) {
        assertMutable();
        nodeStatusChanges = changes == null ? new ArrayList<>() : new ArrayList<>(changes);
    }

    /** 读取任务状态变更列表（审批/驳回/作废等，供 Sink 批量 CAS 落库）。 */
    public List<TaskStatusChange> getTaskChanges() { return taskChanges; }

    /** 读取流程变量变更（供 Sink 批量 upsert）。 */
    public Map<String, FormVariableChange> getFormVarChanges() { return formVarChanges; }

    /**
     * 登记流程变量变更。
     * key 为变量名；同 key 重复 put 会覆盖（后值生效）。
     * oldValue 用于撤回冲突判断；expectedVersion 为空表示不做 CAS 直接覆盖。
     */
    public void addFormVariableChange(FormVariableChange change) {
        assertMutable();
        formVarChanges.put(change.key(), change);
    }

    /** 方法说明：按 USED_ONLY 白名单与裁剪结果原地替换待写入的流程变量变更集合（必须在 freeze 前调用）。 */
    public void replaceFormVariableChanges(Map<String, FormVariableChange> updated) {
        assertMutable();
        formVarChanges.clear();
        if (updated != null && !updated.isEmpty()) {
            formVarChanges.putAll(updated);
        }
    }

    /** 读取审计日志条目。 */
    public List<AuditEntry> getAuditEntries() { return auditEntries; }

    /** 读取新任务列表（激活节点创建的任务）。 */
    public List<NewTask> getNewTasks() { return newTasks; }

    /** 读取加签/转办任务关系变更。 */
    public List<TaskRelationChange> getTaskRelationChanges() { return taskRelationChanges; }
    /** 方法说明：读取委托配对任务链接变更列表。 */
    public List<TaskPeerLinkChange> getTaskPeerLinkChanges() { return taskPeerLinkChanges; }
    /** 方法说明：追加委托配对任务链接变更。 */
    public void addTaskPeerLinkChange(TaskPeerLinkChange change) {
        assertMutable();
        if (change != null) {
            taskPeerLinkChanges.add(change);
        }
    }

    /** 追加加签/转办任务关系变更，必须与新任务和审计同一 WAL。 */
    public void addTaskRelationChange(TaskRelationChange change) {
        assertMutable();
        if (change == null) throw new IllegalArgumentException("task relation change is required");
        taskRelationChanges.add(change);
    }

    /** 读取流程实例状态变更（COMPLETED/CANCELED）。 */
    public InstanceStatusChange getInstanceStatusChange() { return instanceStatusChange; }

    /** 设置流程实例状态变更（撤回/终态收口时调用）。 */
    public void setInstanceStatusChange(InstanceStatusChange change) {
        assertMutable();
        this.instanceStatusChange = change;
    }

    /** 读取流程启动控制面变更。 */
    public InstanceStartChange getInstanceStartChange() { return instanceStartChange; }

    /** 设置流程启动控制面变更（start 命令时产生）。 */
    public void setInstanceStartChange(InstanceStartChange change) {
        assertMutable();
        this.instanceStartChange = change;
    }

    /** 读取当前节点控制面变更。 */
    public CurrentNodeChange getCurrentNodeChange() { return currentNodeChange; }

    /** 设置当前节点控制面变更。 */
    public void setCurrentNodeChange(CurrentNodeChange change) {
        assertMutable();
        this.currentNodeChange = change;
    }

    /** 读取流转记录变更列表。 */
    public List<TransitionLogChange> getTransitionLogChanges() { return transitionLogChanges; }

    /** 追加一条流转记录（节点 A → 节点 B）。 */
    public void addTransitionLogChange(TransitionLogChange change) {
        assertMutable();
        if (change != null) transitionLogChanges.add(change);
    }

    /** 读取子流程启动意图列表。 */
    public List<SubProcessLaunchChange> getSubProcessLaunches() { return subProcessLaunches; }

    /** 登记子流程启动意图（WAL 前落实，WAL 确认后启动）。 */
    public void addSubProcessLaunch(SubProcessLaunchChange launch) {
        assertMutable();
        if (launch != null) subProcessLaunches.add(launch);
    }

    /** 读取子流程父子关系变更。 */
    public List<SubProcessRelationChange> getSubProcessRelationChanges() { return subProcessRelationChanges; }

    /** 登记子流程父子关系变更（与父 ChangeSet 同批落库）。 */
    public void addSubProcessRelationChange(SubProcessRelationChange change) {
        assertMutable();
        if (change != null) subProcessRelationChanges.add(change);
    }

    /** 读取动作级撤回台账变更列表。 */
    public List<ActionRecallRecord> getActionRecallRecords() { return actionRecallRecords; }

    /** Jackson 反序列化恢复动作级撤回台账列表。 */
    public void setActionRecallRecords(List<ActionRecallRecord> records) {
        assertMutable();
        actionRecallRecords = records == null ? new ArrayList<>() : new ArrayList<>(records);
    }

    /** 追加动作级撤回台账记录（与源动作 ChangeSet 同一 WAL 原子提交）。 */
    public void addActionRecallRecord(ActionRecallRecord record) {
        assertMutable();
        if (record != null) actionRecallRecords.add(record);
    }

    /** 读取本次 RECALL 需标记为已撤回的源动作台账 ID 列表。 */
    public List<Long> getRecalledRecordIds() { return recalledRecordIds; }

    /** Jackson 反序列化恢复已撤回源动作台账 ID 列表。 */
    public void setRecalledRecordIds(List<Long> ids) {
        assertMutable();
        recalledRecordIds = ids == null ? new ArrayList<>() : new ArrayList<>(ids);
    }

    /** 追加需标记为 RECALLED 的源动作台账 ID。 */
    public void addRecalledRecordId(Long recordId) {
        assertMutable();
        if (recordId != null) recalledRecordIds.add(recordId);
    }

    /** 读取补偿恢复为 ACTIVE 的动作台账 ID 列表。 */
    public List<Long> getReactivatedRecordIds() { return reactivatedRecordIds; }

    /** 设置补偿恢复为 ACTIVE 的动作台账 ID 列表。 */
    public void setReactivatedRecordIds(List<Long> reactivatedRecordIds) {
        assertMutable();
        this.reactivatedRecordIds = reactivatedRecordIds == null
                ? new ArrayList<>() : new ArrayList<>(reactivatedRecordIds);
    }

    /** 追加需从 RECALLED 补偿恢复为 ACTIVE 的动作台账 ID。 */
    public void addReactivatedRecordId(Long recordId) {
        assertMutable();
        if (recordId != null) reactivatedRecordIds.add(recordId);
    }

    /** 读取动态指派变更列表。 */
    public List<NodeDesignationChange> getNodeDesignationChanges() { return nodeDesignationChanges; }

    /** Jackson 反序列化恢复动态指派变更列表。 */
    public void setNodeDesignationChanges(List<NodeDesignationChange> changes) {
        assertMutable();
        this.nodeDesignationChanges = changes == null ? new ArrayList<>() : new ArrayList<>(changes);
    }

    /** 追加动态指派变更（与源审批动作同一 WAL 原子提交）。 */
    public void addNodeDesignationChange(NodeDesignationChange change) {
        assertMutable();
        if (change != null) nodeDesignationChanges.add(change);
    }

    /** 读取退回路由状态变更列表。 */
    public List<ReturnRouteChange> getReturnRouteChanges() { return returnRouteChanges; }

    /** Jackson 反序列化恢复退回路由状态变更列表。 */
    public void setReturnRouteChanges(List<ReturnRouteChange> changes) {
        assertMutable();
        this.returnRouteChanges = changes == null ? new ArrayList<>() : new ArrayList<>(changes);
    }

    /** 追加退回路由状态变更（直送栈推入/消费、顺序清栈或退回开始节点等待态）。 */
    public void addReturnRouteChange(ReturnRouteChange change) {
        assertMutable();
        if (change != null) returnRouteChanges.add(change);
    }

    /** 读取本变更集对应的表单修订指针变更。 */
    public FormRevisionChange getFormRevisionChange() { return formRevisionChange; }

    /** 设置本变更集的表单修订指针变更（必须在 freeze 前调用）。 */
    public void setFormRevisionChange(FormRevisionChange change) {
        assertMutable();
        if (change == null) return;
        if (this.formRevisionChange == null) {
            this.formRevisionChange = change;
        } else {
            this.formRevisionChange = new FormRevisionChange(
                    change.instanceId() != null ? change.instanceId() : this.formRevisionChange.instanceId(),
                    change.tenantId() != null ? change.tenantId() : this.formRevisionChange.tenantId(),
                    change.formKey() != null ? change.formKey() : this.formRevisionChange.formKey(),
                    change.formVersion() > 0 ? change.formVersion() : this.formRevisionChange.formVersion(),
                    change.revisionId(),
                    this.formRevisionChange.previousRevisionId());
        }
    }

    /** 读取本变更集对应的实例定义重绑定变更。 */
    public InstanceDefinitionRebindChange getDefinitionRebindChange() { return definitionRebindChange; }

    /** 设置本变更集的实例定义重绑定变更（必须在 freeze 前调用）。 */
    public void setDefinitionRebindChange(InstanceDefinitionRebindChange change) {
        assertMutable();
        if (change != null) {
            this.definitionRebindChange = change;
        }
    }

    /** 读取跨节点激活命令列表（Kernel applySignals 消费）。 */
    public List<NodeActivationRecord> getNodeActivationRecords() { return nodeActivationRecords; }

    /** 方法说明：判断变更集中是否包含跨节点激活命令。 */
    public boolean hasCrossNodeCommands() {
        return !nodeActivationRecords.isEmpty();
    }

    /** 读取 Join 到达记录列表。 */
    public List<JoinArrivalChange> getJoinArrivals() { return joinArrivals; }

    /** 读取 Join 到达清理记录列表。 */
    public List<JoinArrivalRemoval> getJoinArrivalRemovals() { return joinArrivalRemovals; }

    /** 读取网关 fork 组配额变更列表。 */
    public List<ForkGroupChange> getForkGroupChanges() { return forkGroupChanges; }

    /** 追加网关 fork 组配额变更（与 fork/剔除同一 WAL 原子提交）。 */
    public void addForkGroupChange(ForkGroupChange change) {
        assertMutable();
        if (change != null) forkGroupChanges.add(change);
    }

    /** 读取网关 fork 组清理事件列表。 */
    public List<ForkGroupRemoval> getForkGroupRemovals() { return forkGroupRemovals; }

    /** 追加网关 fork 组清理事件（Join 收敛后删除持久化配额）。 */
    public void addForkGroupRemoval(ForkGroupRemoval removal) {
        assertMutable();
        if (removal != null) forkGroupRemovals.add(removal);
    }

    /** 读取全部 Token 快照。 */
    public List<ExecutionToken> getTokenSnapshots() { return tokenSnapshots; }

    /**
     * 方法说明：用新快照覆盖同一 Token 在本 ChangeSet 中的旧快照。
     *
     * <p>为什么需要覆盖而不是追加：同一 LSN 下若同时存在 ACTIVE 和 CANCELED 两条快照，
     * WAL 重放按 LSN 幂等保存时只会认第一条，后一条 CANCELED 可能被静默丢弃。
     * 实例终态取消兄弟 Token 时必须保证每个 Token 在本批次只有一条最终状态。</p>
     */
    public void replaceTokenSnapshot(ExecutionToken token) {
        assertMutable();
        if (token == null) {
            return;
        }
        tokenSnapshots.removeIf(snapshot -> snapshot.tokenId() == token.tokenId());
        tokenSnapshots.add(token);
    }

    /** 追加 Token 快照（与业务变更同一 WAL 确认）。 */
    public void addTokenSnapshot(ExecutionToken token) {
        assertMutable();
        if (token == null) throw new IllegalArgumentException("token is required");
        tokenSnapshots.add(token);
    }

    /** 读取持久化调度任务列表。 */
    public List<ScheduledJobChange> getScheduledJobChanges() { return scheduledJobChanges; }

    /** 追加持久化调度任务（节点超时，与激活同事务）。 */
    public void addScheduledJobChange(ScheduledJobChange change) {
        assertMutable();
        scheduledJobChanges.add(change);
    }

    /** 读取事件变更列表（Outbox 模式）。 */
    public List<EventChange> getEventChanges() { return eventChanges; }

    /** 追加业务事件（与业务变更同一 WAL 确认，不丢）。 */
    public void addEventChange(EventChange change) {
        assertMutable();
        eventChanges.add(change);
    }

    /** 读取异步激活意图列表（ASYNC 模式下随决策单元落库）。 */
    public List<ActivationIntent> getActivationIntents() { return activationIntents; }

    /** 追加异步激活意图（与决策单元同一 WAL 确认，下游续跑不丢）。 */
    public void addActivationIntent(ActivationIntent intent) {
        assertMutable();
        if (intent == null) throw new IllegalArgumentException("activation intent is required");
        activationIntents.add(intent);
    }

    // ────────────────────────────────────────────────────────────────
    // merge：调度链多轮 dispatch 的 ChangeSet 合并
    // ────────────────────────────────────────────────────────────────

    /**
     * 将另一个 ChangeSet 的全部条目并入当前变更集。
     *
     * <p><b>调用方</b>：DefaultWorkflowKernel.scheduleBranch——自动流转链每轮 dispatch
     * 产生独立的 ChangeSet，通过 merge 合并为一个（一次 WAL 写入承载整条链的全部变更）。</p>
     *
     * <p><b>必须在 freeze 前调用</b>（merge 内部调 assertMutable）。</p>
     *
     * <p><b>冲突策略</b>：单值字段（instanceStatusChange / instanceStartChange / currentNodeChange）
     * 如果两边都非 null 则抛异常（不应该发生——一条命令链只会终态一次）。
     * 集合字段直接 addAll（保留全部条目）。instanceId/nodeId/traceId 取先到者。</p>
     */
    public void merge(ChangeSet other) {
        if (other == null) return;
        assertMutable();
        taskChanges.addAll(other.getTaskChanges());
        formVarChanges.putAll(other.getFormVarChanges());
        auditEntries.addAll(other.getAuditEntries());
        newTasks.addAll(other.getNewTasks());
        taskRelationChanges.addAll(other.getTaskRelationChanges());
        taskPeerLinkChanges.addAll(other.getTaskPeerLinkChanges());
        nodeActivationRecords.addAll(other.getNodeActivationRecords());
        joinArrivals.addAll(other.getJoinArrivals());
        joinArrivalRemovals.addAll(other.getJoinArrivalRemovals());
        forkGroupChanges.addAll(other.getForkGroupChanges());
        forkGroupRemovals.addAll(other.getForkGroupRemovals());
        tokenSnapshots.addAll(other.getTokenSnapshots());
        scheduledJobChanges.addAll(other.getScheduledJobChanges());
        eventChanges.addAll(other.getEventChanges());
        activationIntents.addAll(other.getActivationIntents());
        for (NodeStatusChange change : other.getNodeStatusChanges()) {
            setNodeStatusChange(change);
        }
        if (other.getInstanceStatusChange() != null) {
            if (instanceStatusChange != null) {
                // 同一终态变更允许合并：并行分支可能在同一命令内各自到达 END，
                // 每个分支的 ChangeSet 都会显式落 RUNNING→COMPLETED；相同值幂等。
                if (!instanceStatusChange.equals(other.getInstanceStatusChange())) {
                    throw new IllegalStateException("merge conflict: instanceStatusChange already set");
                }
            } else {
                instanceStatusChange = other.getInstanceStatusChange();
            }
        }
        if (other.getInstanceStartChange() != null) {
            if (instanceStartChange != null) {
                throw new IllegalStateException("merge conflict: instanceStartChange already set");
            }
            instanceStartChange = other.getInstanceStartChange();
        }
        if (other.getCurrentNodeChange() != null) {
            if (currentNodeChange != null) {
                throw new IllegalStateException("merge conflict: currentNodeChange already set");
            }
            currentNodeChange = other.getCurrentNodeChange();
        }
        if (!other.getTransitionLogChanges().isEmpty()) {
            transitionLogChanges.addAll(other.getTransitionLogChanges());
        }
        subProcessLaunches.addAll(other.getSubProcessLaunches());
        subProcessRelationChanges.addAll(other.getSubProcessRelationChanges());
        actionRecallRecords.addAll(other.getActionRecallRecords());
        recalledRecordIds.addAll(other.getRecalledRecordIds());
        reactivatedRecordIds.addAll(other.getReactivatedRecordIds());
        nodeDesignationChanges.addAll(other.getNodeDesignationChanges());
        returnRouteChanges.addAll(other.getReturnRouteChanges());
        if (other.getFormRevisionChange() != null) {
            setFormRevisionChange(other.getFormRevisionChange());
        }
        if (other.getDefinitionRebindChange() != null) {
            setDefinitionRebindChange(other.getDefinitionRebindChange());
        }
        if (instanceId == null) instanceId = other.getInstanceId();
        if (nodeId == null) nodeId = other.getNodeId();
        if (traceId == null) traceId = other.getTraceId();
    }
}