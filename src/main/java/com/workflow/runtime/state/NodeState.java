/** 模块说明：流程引擎源码文件 NodeState.java。 */
package com.workflow.runtime.state;

import com.workflow.common.enums.TaskStatus;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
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
    /** 加签关系：childTaskId -> (parentTaskId, position)；仅 ADD_SIGN 关系参与加签完成度判定。
     * 加签人必须完成签字后节点才允许按策略终态，否则会绕过新签批人直接结束。 */
    private final Map<Long, TaskRelation> addSignRelations = new HashMap<>();
    private int taskCount;
    private boolean terminated;

    /** 加签关系值对象：记录原任务和加签位置（前加签 BEFORE / 后加签 AFTER）。 */
    public record TaskRelation(long parentTaskId, String position) {
    }

    /** 方法说明：登记加签任务关系，供策略判断加签链是否已全部完成。 */
    public void registerAddSignRelation(long parentTaskId, long childTaskId, String position) {
        addSignRelations.put(childTaskId, new TaskRelation(parentTaskId, position));
    }

    /** 方法说明：移除被撤回/作废的加签任务关系，恢复原节点签核完成度判定。 */
    public void removeAddSignRelation(long childTaskId) {
        addSignRelations.remove(childTaskId);
    }

    /** 方法说明：返回节点已登记的全部任务 ID 快照（含待办与已终态）。 */
    public List<Long> allTaskIds() {
        return List.copyOf(taskIdToOrdinal.keySet());
    }

    /** 方法说明：判断是否存在仍未完成的加签任务；存在时任何单一动作都不得提前结束节点。 */
    public boolean hasPendingAddSignTask() {
        for (Long childTaskId : addSignRelations.keySet()) {
            if (getStatus(childTaskId) == TaskStatus.PENDING) {
                return true;
            }
        }
        return false;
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
        setStatusByOrdinal(ordinal, status);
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
        return taskCount > 0 && completedCount() == taskCount;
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
