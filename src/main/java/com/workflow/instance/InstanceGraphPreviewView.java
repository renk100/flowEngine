/** 模块说明：定义实例运行图状态与下游路径/审批人预测读模型。 */
package com.workflow.instance;

import java.util.List;
import java.util.Map;

/**
 * 实例运行图全景读模型：一次性提供每个节点的状态、待办/子流程汇总以及未运行节点的尽力预测结果。
 *
 * @param instanceId        流程实例 ID
 * @param instanceStatus    实例当前状态（RUNNING / COMPLETED / REJECTED / CANCELED / TERMINATED）
 * @param nodes             各节点预览状态与预测信息（key = nodeDefKey）
 * @param predictedEdges    预测会流经的下游边列表（虚线紫色展示）
 * @param traversedEdges    实际已流转过的边列表（"from->to"）
 * @param completedNodeKeys 已完成节点 key 列表
 * @param activeNodeKeys    当前在途（含等待）节点 key 列表
 */
public record InstanceGraphPreviewView(
        Long instanceId,
        String instanceStatus,
        Map<String, NodeGraphPreview> nodes,
        List<PredictedEdge> predictedEdges,
        List<String> traversedEdges,
        List<String> completedNodeKeys,
        List<String> activeNodeKeys) {

    /** 方法说明：将可空的节点映射与预测列表规范化为不可变集合。 */
    public InstanceGraphPreviewView {
        nodes = nodes == null ? Map.of() : Map.copyOf(nodes);
        predictedEdges = predictedEdges == null ? List.of() : List.copyOf(predictedEdges);
        traversedEdges = traversedEdges == null ? List.of() : List.copyOf(traversedEdges);
        completedNodeKeys = completedNodeKeys == null ? List.of() : List.copyOf(completedNodeKeys);
        activeNodeKeys = activeNodeKeys == null ? List.of() : List.copyOf(activeNodeKeys);
    }

    /**
     * 单个节点的运行态与预测详情。
     *
     * @param nodeDefKey             节点 key
     * @param state                  视觉状态：ACTIVE / WAITING / COMPLETED / PREDICTED / UNSTARTED
     * @param predictable            未运行节点是否可给出确定预测（运行中/已完成节点为 true）
     * @param nodeType               节点类型名称
     * @param signStrategy           审批策略（OR_SIGN / COUNTERSIGN / PERCENTAGE 等）
     * @param percentageThreshold    比例签阈值
     * @param predictedAssignees     预计审批人 ID 列表
     * @param predictedAssigneeCount 预计审批人数（-1 表示暂无法预测）
     * @param assigneeSource         审批人来源：DESIGNATION / RETURN_ORIGINAL / STATIC_CONFIG / DYNAMIC_UNKNOWN / NONE
     * @param predictedTargets       预计下一跳目标节点 key 列表
     * @param routeSource            分支预测来源：DIRECT_RETURN / GATEWAY_DESIGNATION / CONDITION_EVAL / DEFAULT_EDGE / PARALLEL_ALL / STATIC_EDGE / UNKNOWN / NONE
     * @param summary                面向用户的中文摘要说明
     * @param subProcessSummary      子流程节点汇总（非子流程或尚无关联子实例时可为 null）
     */
    public record NodeGraphPreview(
            String nodeDefKey,
            String state,
            boolean predictable,
            String nodeType,
            String signStrategy,
            double percentageThreshold,
            List<Long> predictedAssignees,
            int predictedAssigneeCount,
            String assigneeSource,
            List<String> predictedTargets,
            String routeSource,
            String summary,
            SubProcessNodeSummary subProcessSummary) {

        /** 方法说明：将可空的预测审批人与目标节点列表规范化为不可变列表。 */
        public NodeGraphPreview {
            predictedAssignees = predictedAssignees == null ? List.of() : List.copyOf(predictedAssignees);
            predictedTargets = predictedTargets == null ? List.of() : List.copyOf(predictedTargets);
        }
    }

    /**
     * 预测下游连线。
     *
     * @param fromNodeKey 源节点 key
     * @param toNodeKey   目标节点 key
     * @param routeSource 预测来源
     * @param label       连线提示标签（如“网关指派”、“条件命中”、“退回直送”）
     */
    public record PredictedEdge(
            String fromNodeKey,
            String toNodeKey,
            String routeSource,
            String label) {
    }

    /**
     * 子流程节点下全部子流程实例的完成与阻塞汇总。
     *
     * @param completionCondition 完成策略：ALL / ANY / N_OF_M
     * @param requiredCount       配置要求完成数（N_OF_M 时生效）
     * @param totalCount          当前已启动的子流程条目总数
     * @param completedCount      已完成数量
     * @param waitingCount        仍在运行/等待中的数量
     * @param remainingRequired   距离放行主流程还需等待的子流程数量
     * @param children            全部子流程明细列表
     * @param waitForCompletion   是否同步等待子流程完成（false 为异步触发不阻塞主流程）
     */
    public record SubProcessNodeSummary(
            String completionCondition,
            int requiredCount,
            int totalCount,
            int completedCount,
            int waitingCount,
            int remainingRequired,
            List<SubProcessChildSnapshot> children,
            boolean waitForCompletion) {

        /** 方法说明：将可空的子流程明细列表规范化为不可变列表。 */
        public SubProcessNodeSummary {
            children = children == null ? List.of() : List.copyOf(children);
        }

        /** 兼容 7 参构造器：默认同步等待子流程完成。 */
        public SubProcessNodeSummary(
                String completionCondition,
                int requiredCount,
                int totalCount,
                int completedCount,
                int waitingCount,
                int remainingRequired,
                List<SubProcessChildSnapshot> children) {
            this(completionCondition, requiredCount, totalCount, completedCount,
                    waitingCount, remainingRequired, children, true);
        }
    }

    /**
     * 单条子流程实例（或内联片段）快照。
     *
     * @param childInstanceId   子流程实例 ID（内联模式为 null）
     * @param childProcessDefId 子流程定义 ID
     * @param childProcessKey   子流程 Key
     * @param childProcessName  子流程名称
     * @param status            状态（CREATED / RUNNING / COMPLETED / RECALLED / ...）
     * @param mode              INSTANCE 或 INLINE
     * @param blockingParent    是否正在阻塞主流程等待放行
     * @param currentNodeKeys   子流程当前活跃节点 key 列表
     * @param pendingTasks      子流程当前待办任务列表（含处理人）
     */
    public record SubProcessChildSnapshot(
            Long childInstanceId,
            Long childProcessDefId,
            String childProcessKey,
            String childProcessName,
            String status,
            String mode,
            boolean blockingParent,
            List<String> currentNodeKeys,
            List<ChildPendingTask> pendingTasks) {

        /** 方法说明：将可空的当前节点与待办任务列表规范化为不可变列表。 */
        public SubProcessChildSnapshot {
            currentNodeKeys = currentNodeKeys == null ? List.of() : List.copyOf(currentNodeKeys);
            pendingTasks = pendingTasks == null ? List.of() : List.copyOf(pendingTasks);
        }
    }

    /**
     * 子流程当前待办任务简要视图（供悬浮框直接展示处理人并点击打开抽屉）。
     */
    public record ChildPendingTask(
            Long taskId,
            Long instanceId,
            String nodeDefKey,
            Long assigneeId,
            int status) {
    }
}
