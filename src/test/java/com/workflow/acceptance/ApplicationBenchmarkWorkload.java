/** 模块说明：提供与真实流程启动请求同形状的 WAL/数据库 benchmark ChangeSet。 */
package com.workflow.acceptance;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.CurrentNodeChange;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.runtime.model.ExecutionToken;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Benchmark workload factory.
 *
 * <p>旧 benchmark 使用只包含 instanceId/nodeId 的空 ChangeSet，不能代表
 * {@code WorkflowInstanceService.startDirect} 产生的持久化载荷。本工厂保留真实启动
 * ChangeSet 的控制面、任务、事件和 Token 快照，使 WAL 序列化字节数及 StorageSink
 * 多表写入工作量与应用压测使用同一个业务单位。</p>
 *
 * <p>该类只用于验收测试，不改变生产业务逻辑；生产参数由测试显式传入，避免 benchmark
 * 默默使用另一套批次边界。</p>
 */
final class ApplicationBenchmarkWorkload {
    static final int DEFAULT_TOTAL = 2_000;
    static final int DEFAULT_WAL_CHANNELS = 1;
    static final int DEFAULT_WAL_BATCH_SIZE = 200;
    static final int DEFAULT_WAL_LINGER_MS = 2;
    static final int DEFAULT_CALLER_CONCURRENCY = 64;
    static final int DEFAULT_WRITE_BUFFER_QUEUE_CAPACITY = 2_000;
    static final int DEFAULT_WRITE_BUFFER_FLUSH_SIZE = 200;
    static final int DEFAULT_CROSS_SHARD_MAX_CHANGESETS = 32;
    static final int DEFAULT_CROSS_SHARD_MAX_WORK_UNITS = 256;
    static final int DEFAULT_CROSS_SHARD_LINGER_MS = 50;
    static final int DEFAULT_CROSS_SHARD_CONCURRENCY = 4;
    static final long PROCESS_DEFINITION_ID = 1L;

    /** 方法说明：工具类私有构造器，禁止实例化基准数据工厂。 */
    private ApplicationBenchmarkWorkload() {
    }

    /** 方法说明：按真实启动请求的业务形状生成独立实例 ChangeSet，避免跨请求共享可变状态。 */
    static List<ChangeSet> create(int total, long idBase, String tracePrefix) {
        List<ChangeSet> changeSets = new ArrayList<>(total);
        for (int sequence = 1; sequence <= total; sequence++) {
            long instanceId = idBase + sequence;
            changeSets.add(startChangeSet(instanceId, sequence, tracePrefix));
        }
        return changeSets;
    }

    /** 方法说明：构造与 WorkflowInstanceService 启动阶段一致的持久化信封。 */
    private static ChangeSet startChangeSet(long instanceId, int sequence, String tracePrefix) {
        long nodeId = instanceId + 1_000_000L;
        long tokenId = instanceId + 2_000_000L;
        long taskId = instanceId + 3_000_000L;
        long transitionId = instanceId + 4_000_000L;
        LocalDateTime startedAt = LocalDateTime.now();
        Map<String, Object> variables = Map.of("pressureTest", true, "sequence", sequence);

        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(nodeId);
        changeSet.setTraceId(tracePrefix);
        changeSet.getNewTasks().add(new NewTask(taskId, nodeId, 0L));
        changeSet.setInstanceStartChange(new InstanceStartChange(
                instanceId, PROCESS_DEFINITION_ID, 1, 0L, "RUNNING", variables, startedAt, tokenId));
        changeSet.setCurrentNodeChange(new CurrentNodeChange(
                instanceId, nodeId, "approve", "ACTIVE", startedAt));
        changeSet.addTransitionLogChange(new TransitionLogChange(
                transitionId, instanceId, null, "approve", "START", startedAt));
        changeSet.addEventChange(new EventChange(
                "PROCESS_STARTED", instanceId, null, List.of(taskId),
                Map.of("processDefId", PROCESS_DEFINITION_ID, "definitionVersion", 1, "startedBy", 0L)));
        changeSet.addTokenSnapshot(ExecutionToken.root(
                tokenId, "approve", PROCESS_DEFINITION_ID, 1));
        return changeSet;
    }

    /** 方法说明：为真实 StorageSink benchmark 模拟 WAL 已分配 LSN 且已冻结的输入。 */
    static void assignLsnsAndFreeze(List<ChangeSet> changeSets, long lsnBase) {
        for (int i = 0; i < changeSets.size(); i++) {
            changeSets.get(i).setLsn(lsnBase + i + 1L);
            changeSets.get(i).freeze();
        }
    }

    /** 方法说明：计算统一 workload 的 JSON 载荷平均字节数，核对 WAL 压测数据规模。 */
    static double averageSerializedBytes(ObjectMapper objectMapper, List<ChangeSet> changeSets) {
        long totalBytes = 0L;
        for (ChangeSet changeSet : changeSets) {
            try {
                totalBytes += objectMapper.writeValueAsBytes(changeSet).length;
            } catch (JacksonException error) {
                throw new IllegalStateException("Failed to serialize benchmark ChangeSet", error);
            }
        }
        return changeSets.isEmpty() ? 0.0 : totalBytes * 1.0 / changeSets.size();
    }

    /** 方法说明：该 workload 每条 ChangeSet 的 WriteBuffer 估算工作量。 */
    static int estimatedWorkUnits() {
        // 与 WriteBuffer.estimateWriteWork 保持同一公式：固定控制工作量 + 1 task + 1 event。
        return 6 + 1 + 1;
    }
}
