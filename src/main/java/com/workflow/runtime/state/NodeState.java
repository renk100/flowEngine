/** 模块说明：流程引擎源码文件 NodeState.java。 */
package com.workflow.runtime.state;

import com.workflow.common.enums.TaskStatus;
import com.workflow.common.enums.AddSignStrategy;
import com.workflow.common.enums.AddSignRejectPolicy;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.Set;
import java.util.HashSet;
import java.util.stream.IntStream;


/**
 * Deterministic in-memory node aggregate. It stores task status as assignment
 * state, not counters, so WAL replaying the same ChangeSet twice is idempotent.
 *
 * 概念说明：NodeState 是"节点内部的任务状态"（不是 Token）：
 * Token（ExecutionToken）回答"流程走到哪"，NodeState 回答"这个节点的任务咋样了"。
 * 用 3-bit 位图（statusBitmap）按任务序号压缩存储任务状态（待办 / 已办 / 无效等），
 * 带 version（乐观锁）和 lastAppliedLsn（防重放）。
 * 因此 Kernel 发给节点的信封（NodeExecutionCommand）里 Token 和 NodeState 都要带。
 */
public class NodeState {
    private static final int STATUS_BITS = 3;
    private static final long STATUS_MASK = 0b111L;

    private Long nodeId;
    private Long instanceId;
    private String nodeDefKey;
    private long version;
    private long lastAppliedLsn;
    private long[] statusBitmap;
    private final Map<Integer, Long> ordinalToTaskId = new HashMap<>();
    private final Map<Long, Integer> taskIdToOrdinal = new HashMap<>();
    /** 任务行自己的乐观锁版本；不能复用节点聚合版本。 */
    private final Map<Long, Long> taskVersions = new HashMap<>();
    /** 加签关系：childTaskId -> (parentTaskId, strategy)；仅 ADD_SIGN 关系参与加签完成度判定。
     * 加签人必须完成签字后节点才允许按策略终态，否则会绕过新签批人直接结束。 */
    private final Map<Long, TaskRelation> addSignRelations = new HashMap<>();
    /** 最终决定任务 -> 被拒绝的加签任务；最终决定通过/拒绝直接结束节点。 */
    private final Map<Long, Long> addSignDecisionRelations = new HashMap<>();
    /** 原任务 -> 尚未通过的前加签数；作为 O(1) 门控索引，不保存到快照。 */
    private final Map<Long, Integer> pendingBeforeAddSignCounts = new HashMap<>();
    /** 原任务 -> 后加签子任务；仅在原任务通过时批量切换其阻塞计数。 */
    private final Map<Long, Set<Long>> afterAddSignChildren = new HashMap<>();
    /** 当前会阻止节点终态的加签数，保证签核策略检查为 O(1)。 */
    private int pendingBlockingAddSignCount;
    /** 当前待处理的最终决定任务数，通常最多一条。 */
    private int pendingAddSignDecisionCount;
    /** 双方均可处理模式下互斥配对任务（双向映射 taskA <-> taskB）：每对只计 1 个签核槽位。 */
    private final Map<Long, Long> delegationPeers = new HashMap<>();
    private int taskCount;
    private boolean terminated;

    /** 方法说明：登记一对互斥委托任务（双方均可处理模式）；两任务均已存在时建立双向映射。 */
    public void registerDelegationPeer(long taskA, long taskB) {
        if (taskA == taskB || !taskIdToOrdinal.containsKey(taskA) || !taskIdToOrdinal.containsKey(taskB)) {
            return;
        }
        delegationPeers.put(taskA, taskB);
        delegationPeers.put(taskB, taskA);
    }

    /** 方法说明：查询任务的互斥委托配对任务 ID（无配对返回 empty）。 */
    public java.util.Optional<Long> delegationPeerOf(long taskId) {
        return java.util.Optional.ofNullable(delegationPeers.get(taskId));
    }

    /** 方法说明：返回逻辑签核槽位数（扣除互斥委托配对的冗余任务，避免比例签分母膨胀）。 */
    public int effectiveTaskCount() {
        return Math.max(0, taskCount - (delegationPeers.size() / 2));
    }

    /** 方法说明：若指定任务存在仍待办的互斥委托配对任务，将其标记 VOIDED 并返回该对端任务 ID。 */
    public java.util.Optional<Long> voidPendingDelegationPeer(long taskId) {
        Long peerId = delegationPeers.get(taskId);
        if (peerId != null && taskIdToOrdinal.containsKey(peerId) && getStatus(peerId) == TaskStatus.PENDING) {
            setStatus(peerId, TaskStatus.VOIDED);
            return java.util.Optional.of(peerId);
        }
        return java.util.Optional.empty();
    }

    /** 加签关系值对象：记录原任务和三种可执行顺序策略。 */
    public record TaskRelation(long parentTaskId, AddSignStrategy strategy,
                               AddSignRejectPolicy rejectPolicy, Long decisionAssigneeId) {
    }

    /** 拒绝转交计划：作废任务、被拒绝加签任务和最终决定处理人。 */
    public record AddSignHandoff(long supersededTaskId, long rejectedAddSignTaskId, long decisionAssigneeId) {
    }

    /** 方法说明：登记加签任务关系，供策略判断加签链是否已全部完成。 */
    public void registerAddSignRelation(long parentTaskId, long childTaskId, String strategy) {
        registerAddSignRelation(parentTaskId, childTaskId, strategy, "TERMINATE", null);
    }

    /** 方法说明：登记含拒绝处置与最终决定人的加签关系，同时维护 O(1) 前加签门控索引。 */
    public void registerAddSignRelation(long parentTaskId, long childTaskId, String strategy,
                                        String rejectPolicy, Long decisionAssigneeId) {
        TaskRelation old = addSignRelations.get(childTaskId);
        if (old != null) {
            removeAddSignRelation(childTaskId);
        }
        TaskRelation added = new TaskRelation(parentTaskId,
                AddSignStrategy.parse(strategy), AddSignRejectPolicy.parse(rejectPolicy), decisionAssigneeId);
        addSignRelations.put(childTaskId, added);
        if (added.strategy() == AddSignStrategy.BEFORE && getStatus(childTaskId) != TaskStatus.APPROVED) {
            pendingBeforeAddSignCounts.merge(parentTaskId, 1, Integer::sum);
        }
        if (added.strategy() == AddSignStrategy.AFTER) {
            afterAddSignChildren.computeIfAbsent(parentTaskId, ignored -> new HashSet<>()).add(childTaskId);
        }
        if (isBlockingAddSign(added, getStatus(childTaskId))) {
            pendingBlockingAddSignCount++;
        }
    }

    /** 方法说明：登记最终决定任务关系，任务语义独立于常规会签/或签规则。 */
    public void registerAddSignDecisionRelation(long rejectedAddSignTaskId, long decisionTaskId) {
        Long old = addSignDecisionRelations.put(decisionTaskId, rejectedAddSignTaskId);
        if (old == null && getStatus(decisionTaskId) == TaskStatus.PENDING) {
            pendingAddSignDecisionCount++;
        }
    }

    /** 方法说明：移除被撤回/作废的加签任务关系，恢复原节点签核完成度判定。 */
    public void removeAddSignRelation(long childTaskId) {
        TaskRelation removed = addSignRelations.remove(childTaskId);
        if (removed != null) {
            TaskStatus childStatus = getStatus(childTaskId);
            if (removed.strategy() == AddSignStrategy.BEFORE && childStatus != TaskStatus.APPROVED) {
                decrementPendingBefore(removed.parentTaskId());
            }
            if (removed.strategy() == AddSignStrategy.AFTER) {
                afterAddSignChildren.computeIfPresent(removed.parentTaskId(), (ignored, children) -> {
                    children.remove(childTaskId);
                    return children.isEmpty() ? null : children;
                });
            }
            if (isBlockingAddSign(removed, childStatus)) {
                pendingBlockingAddSignCount--;
            }
        }
        if (addSignDecisionRelations.remove(childTaskId) != null && getStatus(childTaskId) == TaskStatus.PENDING) {
            pendingAddSignDecisionCount--;
        }
    }

    /** 方法说明：返回节点已登记的全部任务 ID 快照（含待办与已终态）。 */
    public List<Long> allTaskIds() {
        return List.copyOf(taskIdToOrdinal.keySet());
    }

    /** 方法说明：判断是否存在会阻止节点结束的加签任务。 */
    public boolean hasPendingAddSignTask() {
        return pendingBlockingAddSignCount > 0 || pendingAddSignDecisionCount > 0;
    }

    /** 方法说明：判断任务是否已满足加签顺序依赖，可用于所有人工操作入口的统一门控。 */
    public boolean canActOnTask(long taskId) {
        if (getStatus(taskId) != TaskStatus.PENDING) {
            return false;
        }
        TaskRelation self = addSignRelations.get(taskId);
        if (self != null && self.strategy() == AddSignStrategy.AFTER
                && getStatus(self.parentTaskId()) != TaskStatus.APPROVED) {
            return false;
        }
        return pendingBeforeAddSignCounts.getOrDefault(taskId, 0) == 0;
    }

    /** 方法说明：判断任务是否是加签拒绝后创建的最终决定任务。 */
    public boolean isAddSignDecisionTask(long taskId) {
        return addSignDecisionRelations.containsKey(taskId);
    }

    /**
     * 方法说明：根据拒绝任务解析是否需要创建最终决定任务。
     * 前加签拒绝时作废原任务；后加签模式下原任务拒绝时作废后加签任务。
     */
    public java.util.Optional<AddSignHandoff> handoffForRejectedTask(long rejectedTaskId) {
        TaskRelation self = addSignRelations.get(rejectedTaskId);
        if (self != null && self.strategy() == AddSignStrategy.BEFORE
                && self.rejectPolicy() == AddSignRejectPolicy.HANDOFF_TO_ADDER
                && self.decisionAssigneeId() != null) {
            return java.util.Optional.of(new AddSignHandoff(
                    self.parentTaskId(), rejectedTaskId, self.decisionAssigneeId()));
        }
        for (Map.Entry<Long, TaskRelation> entry : addSignRelations.entrySet()) {
            TaskRelation relation = entry.getValue();
            if (relation.parentTaskId() == rejectedTaskId && relation.strategy() == AddSignStrategy.AFTER
                    && relation.rejectPolicy() == AddSignRejectPolicy.HANDOFF_TO_ADDER
                    && relation.decisionAssigneeId() != null) {
                return java.util.Optional.of(new AddSignHandoff(
                        entry.getKey(), entry.getKey(), relation.decisionAssigneeId()));
            }
        }
        return java.util.Optional.empty();
    }

    /** 方法说明：防止同一源任务配置多个会竞争节点终态的最终决定加签。 */
    public boolean hasHandoffAddSignForParent(long parentTaskId) {
        return addSignRelations.values().stream().anyMatch(relation -> relation.parentTaskId() == parentTaskId
                && relation.rejectPolicy() == AddSignRejectPolicy.HANDOFF_TO_ADDER);
    }

    /** 方法说明：返回从指定任务集合派生、且当前仍处于 PENDING 的加签子任务 ID（含连续加签）。 */
    public java.util.Set<Long> pendingAddSignTaskIdsFor(java.util.Set<Long> seedTaskIds) {
        if (addSignRelations.isEmpty() || seedTaskIds == null || seedTaskIds.isEmpty()) {
            return java.util.Set.of();
        }
        java.util.Set<Long> result = new java.util.LinkedHashSet<>();
        for (Long childTaskId : addSignRelations.keySet()) {
            if (getStatus(childTaskId) != TaskStatus.PENDING) {
                continue;
            }
            Long cursor = childTaskId;
            for (int hop = 0; hop < 32 && cursor != null; hop++) {
                TaskRelation rel = addSignRelations.get(cursor);
                if (rel == null) {
                    break;
                }
                if (seedTaskIds.contains(rel.parentTaskId())) {
                    result.add(childTaskId);
                    break;
                }
                cursor = rel.parentTaskId();
            }
        }
        return java.util.Set.copyOf(result);
    }

/** 方法说明：创建指定流程节点的初始内存状态和任务容量。 */
public static NodeState freshInit(Long instanceId, Long nodeId, String nodeDefKey, int expectedCount) {
        NodeState state = new NodeState();
        state.instanceId = instanceId;
        state.nodeId = nodeId;
        state.nodeDefKey = nodeDefKey;
        state.statusBitmap = new long[Math.max(1, ((Math.max(expectedCount, 1) * STATUS_BITS) + 63) / 64)];
        return state;
    }

/** 方法说明：登记新任务并返回其在紧凑状态数组中的序号。 */
    public int registerTask(Long taskId) {
        if (taskIdToOrdinal.containsKey(taskId)) {
            return taskIdToOrdinal.get(taskId);
        }
        int ordinal = taskCount++;
        ensureCapacity(ordinal);
        ordinalToTaskId.put(ordinal, taskId);
        taskIdToOrdinal.put(taskId, ordinal);
        taskVersions.putIfAbsent(taskId, 0L);
        setStatusByOrdinal(ordinal, TaskStatus.PENDING);
        return ordinal;
    }

    /** 方法说明：判断任务是否已经属于当前节点，防止命令携带陌生任务 ID 改写节点计数。 */
    public boolean hasTask(Long taskId) {
        return taskId != null && taskIdToOrdinal.containsKey(taskId);
    }

/** 方法说明：更新任务状态，并同步维护状态计数。 */
public void setStatus(Long taskId, TaskStatus status) {
        Integer ordinal = taskIdToOrdinal.get(taskId);
        if (ordinal == null) {
            throw new IllegalStateException("Task does not belong to node, taskId=" + taskId);
        }
        TaskStatus oldStatus = getStatusByOrdinal(ordinal);
        TaskRelation relation = addSignRelations.get(taskId);
        if (relation != null && isBlockingAddSign(relation, oldStatus)) {
            pendingBlockingAddSignCount--;
        }
        if (addSignDecisionRelations.containsKey(taskId) && oldStatus == TaskStatus.PENDING) {
            pendingAddSignDecisionCount--;
        }
        if (oldStatus != TaskStatus.APPROVED && status == TaskStatus.APPROVED) {
            adjustAfterChildrenBlocking(taskId, 1);
        } else if (oldStatus == TaskStatus.APPROVED && status != TaskStatus.APPROVED) {
            adjustAfterChildrenBlocking(taskId, -1);
        }
        setStatusByOrdinal(ordinal, status);
        if (relation != null && isBlockingAddSign(relation, status)) {
            pendingBlockingAddSignCount++;
        }
        if (addSignDecisionRelations.containsKey(taskId) && status == TaskStatus.PENDING) {
            pendingAddSignDecisionCount++;
        }
        if (relation != null && relation.strategy() == AddSignStrategy.BEFORE) {
            if (oldStatus != TaskStatus.APPROVED && status == TaskStatus.APPROVED) {
                decrementPendingBefore(relation.parentTaskId());
            } else if (oldStatus == TaskStatus.APPROVED && status != TaskStatus.APPROVED) {
                pendingBeforeAddSignCounts.merge(relation.parentTaskId(), 1, Integer::sum);
            }
        }
    }

/** 方法说明：读取任务当前状态；未登记任务返回默认状态。 */
public TaskStatus getStatus(Long taskId) {
        Integer ordinal = taskIdToOrdinal.get(taskId);
        if (ordinal == null) {
            throw new IllegalStateException("Task does not belong to node, taskId=" + taskId);
        }
        return getStatusByOrdinal(ordinal);
    }

/** 方法说明：统计指定完成态下的任务数量。 */
public int doneCount(TaskStatus status) {
        int count = 0;
        for (int ordinal = 0; ordinal < taskCount; ordinal++) {
            if (getStatusByOrdinal(ordinal) == status) {
                count++;
            }
        }
        return count;
    }

/** 方法说明：统计已经进入完成态的任务数量。 */
public int completedCount() {
        int count = 0;
        for (int ordinal = 0; ordinal < taskCount; ordinal++) {
            if (getStatusByOrdinal(ordinal) != TaskStatus.PENDING) {
                count++;
            }
        }
        return count;
    }

/** 方法说明：判断节点下的全部任务是否已经完成。 */
    public boolean allDone() {
        if (taskCount == 0) {
            return false;
        }
        for (int ordinal = 0; ordinal < taskCount; ordinal++) {
            Long taskId = ordinalToTaskId.get(ordinal);
            if (getStatusByOrdinal(ordinal) == TaskStatus.PENDING && !isSkippedAfterSign(taskId)) {
                return false;
            }
        }
        return true;
    }

    /**
     * 方法说明：原任务已驳回时，其后加签永远不会被开放，节点完成判定将它视作待自动作废。
     * 这样单人或签/比例签不会留下一个不可操作的 PENDING 后加签任务。
     */
    private boolean isSkippedAfterSign(Long taskId) {
        TaskRelation relation = addSignRelations.get(taskId);
        return relation != null && relation.strategy() == AddSignStrategy.AFTER
                && getStatus(relation.parentTaskId()) == TaskStatus.REJECTED;
    }

    /** 方法说明：检测被驳回的前加签；其拒绝应直接拒绝所在审批节点。 */
    public boolean hasRejectedBeforeAddSignTask() {
        return addSignRelations.entrySet().stream()
                .anyMatch(entry -> entry.getValue().strategy() == AddSignStrategy.BEFORE
                        && getStatus(entry.getKey()) == TaskStatus.REJECTED);
    }

    /** 方法说明：减少原任务尚未满足的前加签数量，归零后删除索引项降低常驻内存。 */
    private void decrementPendingBefore(long parentTaskId) {
        pendingBeforeAddSignCounts.computeIfPresent(parentTaskId, (ignored, count) -> count <= 1 ? null : count - 1);
    }

    /** 方法说明：仅在原任务通过状态切换时调整其后加签的阻塞计数，成本与该任务的后签数量成正比。 */
    private void adjustAfterChildrenBlocking(long parentTaskId, int delta) {
        for (Long childTaskId : afterAddSignChildren.getOrDefault(parentTaskId, Set.of())) {
            if (getStatus(childTaskId) == TaskStatus.PENDING) {
                pendingBlockingAddSignCount += delta;
            }
        }
    }

    /** 方法说明：判断某条加签关系在给定子任务状态下是否会阻止节点结束。 */
    private boolean isBlockingAddSign(TaskRelation relation, TaskStatus childStatus) {
        return childStatus == TaskStatus.PENDING && (relation.strategy() != AddSignStrategy.AFTER
                || getStatus(relation.parentTaskId()) == TaskStatus.APPROVED);
    }

    /** 方法说明：返回当前仍待处理的任务 ID，供加签/转办校验唯一操作目标。 */
    public List<Long> pendingTaskIds() {
        return IntStream.range(0, taskCount)
                .filter(ordinal -> getStatusByOrdinal(ordinal) == TaskStatus.PENDING)
                .mapToObj(ordinalToTaskId::get)
                .toList();
    }

    /** 方法说明：读取任务行版本，供 task_instance 的 CAS 更新使用。 */
    public long getTaskVersion(Long taskId) {
        if (!taskIdToOrdinal.containsKey(taskId)) {
            throw new IllegalStateException("Task does not belong to node, taskId=" + taskId);
        }
        return taskVersions.getOrDefault(taskId, 0L);
    }

    /** 方法说明：推进任务行版本；节点聚合版本由节点级变更单独维护。 */
    public void advanceTaskVersion(Long taskId) {
        taskVersions.put(taskId, getTaskVersion(taskId) + 1L);
    }

    /** 方法说明：恢复数据库中的任务行版本，避免重启后 CAS 从零开始。 */
    public void setTaskVersion(Long taskId, long version) {
        if (!taskIdToOrdinal.containsKey(taskId)) {
            throw new IllegalStateException("Task does not belong to node, taskId=" + taskId);
        }
        taskVersions.put(taskId, version);
    }

/** 方法说明：判断给定任务是否应因节点终态而跳过后续处理。 */
public boolean shouldSkip(long changeSetLsn) {
        return changeSetLsn <= lastAppliedLsn;
    }

/** 方法说明：推进节点已经应用的 WAL 序号，防止日志重复回放。 */
public void advanceLsn(long lsn) {
        this.lastAppliedLsn = Math.max(this.lastAppliedLsn, lsn);
    }

/** 方法说明：生成当前节点状态的不可变快照，用于持久化或恢复校验。 */
    public NodeStateSnapshot snapshot() {
        return new NodeStateSnapshot(
                nodeId,
                instanceId,
                nodeDefKey,
                version,
                lastAppliedLsn,
                Arrays.copyOf(statusBitmap, statusBitmap.length),
                Map.copyOf(ordinalToTaskId),
                taskCount,
                terminated);
    }

    /** 方法说明：节点经退回/跳转/自环重新激活为新一轮周期时，清空上一周期历史任务与终态标记，保留乐观锁版本与 LSN。 */
    public void resetTasksForReactivation() {
        ordinalToTaskId.clear();
        taskIdToOrdinal.clear();
        taskVersions.clear();
        addSignRelations.clear();
        addSignDecisionRelations.clear();
        pendingBeforeAddSignCounts.clear();
        afterAddSignChildren.clear();
        pendingBlockingAddSignCount = 0;
        pendingAddSignDecisionCount = 0;
        delegationPeers.clear();
        Arrays.fill(statusBitmap, 0L);
        taskCount = 0;
        terminated = false;
    }

/** 方法说明：复制节点状态，供规划计算在隔离副本上执行。 */
    public NodeState copy() {
        NodeState copy = new NodeState();
        copy.nodeId = nodeId;
        copy.instanceId = instanceId;
        copy.nodeDefKey = nodeDefKey;
        copy.version = version;
        copy.lastAppliedLsn = lastAppliedLsn;
        copy.statusBitmap = Arrays.copyOf(statusBitmap, statusBitmap.length);
        copy.ordinalToTaskId.putAll(ordinalToTaskId);
        copy.taskIdToOrdinal.putAll(taskIdToOrdinal);
        copy.taskVersions.putAll(taskVersions);
        copy.addSignRelations.putAll(addSignRelations);
        copy.addSignDecisionRelations.putAll(addSignDecisionRelations);
        copy.pendingBeforeAddSignCounts.putAll(pendingBeforeAddSignCounts);
        afterAddSignChildren.forEach((parent, children) -> copy.afterAddSignChildren.put(parent, new HashSet<>(children)));
        copy.pendingBlockingAddSignCount = pendingBlockingAddSignCount;
        copy.pendingAddSignDecisionCount = pendingAddSignDecisionCount;
        copy.delegationPeers.putAll(delegationPeers);
        copy.taskCount = taskCount;
        copy.terminated = terminated;
        return copy;
    }

/** 方法说明：按任务序号写入紧凑状态编码，并维护对应计数。 */
private void setStatusByOrdinal(int ordinal, TaskStatus status) {
        int bitIndex = ordinal * STATUS_BITS;
        int wordIndex = bitIndex / Long.SIZE;
        int bitOffset = bitIndex % Long.SIZE;
        ensureWord(wordIndex);
        statusBitmap[wordIndex] &= ~(STATUS_MASK << bitOffset);
        statusBitmap[wordIndex] |= ((long) status.code) << bitOffset;
        if (bitOffset > Long.SIZE - STATUS_BITS) {
            int highBits = STATUS_BITS - (Long.SIZE - bitOffset);
            ensureWord(wordIndex + 1);
            statusBitmap[wordIndex + 1] &= ~((1L << highBits) - 1L);
            statusBitmap[wordIndex + 1] |= ((long) status.code) >>> (STATUS_BITS - highBits);
        }
    }

/** 方法说明：按任务序号读取紧凑状态编码并还原为任务状态。 */
private TaskStatus getStatusByOrdinal(int ordinal) {
        int bitIndex = ordinal * STATUS_BITS;
        int wordIndex = bitIndex / Long.SIZE;
        int bitOffset = bitIndex % Long.SIZE;
        long code = (statusBitmap[wordIndex] >>> bitOffset) & STATUS_MASK;
        if (bitOffset > Long.SIZE - STATUS_BITS) {
            int highBits = STATUS_BITS - (Long.SIZE - bitOffset);
            long high = statusBitmap[wordIndex + 1] & ((1L << highBits) - 1L);
            code |= high << (STATUS_BITS - highBits);
        }
        return TaskStatus.fromCode((int) code);
    }

/** 方法说明：扩展状态数组容量，确保可以容纳指定任务序号。 */
    private void ensureCapacity(int ordinal) {
        ensureWord((ordinal * STATUS_BITS) / Long.SIZE);
    }

/** 方法说明：扩展位图存储空间，确保可以访问指定 Long 单元。 */
    private void ensureWord(int wordIndex) {
        if (wordIndex < statusBitmap.length) {
            return;
        }
        statusBitmap = Arrays.copyOf(statusBitmap, wordIndex + 1);
    }

/** 方法说明：读取对象的 `nodeId` 属性，向调用方提供当前运行时数据。 */
public Long getNodeId() {
        return nodeId;
    }

/** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
public Long getInstanceId() {
        return instanceId;
    }

/** 方法说明：读取对象的 `nodeDefKey` 属性，向调用方提供当前运行时数据。 */
public String getNodeDefKey() {
        return nodeDefKey;
    }

/** 方法说明：读取对象的 `version` 属性，向调用方提供当前运行时数据。 */
public long getVersion() {
        return version;
    }

/** 方法说明：更新对象的 `version` 属性，保持后续处理使用最新运行时状态。 */
public void setVersion(long version) {
        this.version = version;
    }

/** 方法说明：读取对象的 `lastAppliedLsn` 属性，向调用方提供当前运行时数据。 */
public long getLastAppliedLsn() {
        return lastAppliedLsn;
    }

/** 方法说明：读取对象的 `taskCount` 属性，向调用方提供当前运行时数据。 */
public int getTaskCount() {
        return taskCount;
    }

/** 方法说明：判断 `isTerminated` 对应的流程或对象状态，为后续分支决策提供依据。 */
public boolean isTerminated() {
        return terminated;
    }

/** 方法说明：更新对象的 `terminated` 属性，保持后续处理使用最新运行时状态。 */
public void setTerminated(boolean terminated) {
        this.terminated = terminated;
    }
}
