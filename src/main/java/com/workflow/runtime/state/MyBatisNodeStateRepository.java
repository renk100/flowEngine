/** 模块说明：使用 MyBatis 从节点聚合表和任务表恢复 NodeState。 */
package com.workflow.runtime.state;

import com.workflow.common.enums.TaskStatus;
import com.workflow.persistence.entity.NodeAggregateEntity;
import com.workflow.persistence.mapper.NodeAggregateMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.TaskRelationMapper;

import java.util.Optional;

/**
 * 生产 NodeState 恢复实现。
 *
 * 查询结果只接受同一 instanceId 的任务，避免 node_id 在历史数据或跨租户数据中
 * 重用时把其他流程实例的任务装入当前节点。
 *
 * 聚合行与任务行顺序读取（水合仅在节点状态缓存未命中时发生，每实例每节点至多一次）；
 * 并行读取的小线程池在命令并发下成为节流阀（4 线程 × 每查询 RTT 吞吐 << 命令到达率），
 * 顺序读直接吃满 Hikari 连接池（100 并发），实测更优。
 */
public class MyBatisNodeStateRepository implements NodeStateRepository {
    private final NodeAggregateMapper nodeAggregateMapper;
    private final TaskInstanceMapper taskInstanceMapper;
    private final TaskRelationMapper taskRelationMapper;

    /** 方法说明：注入节点聚合和任务实例 Mapper。 */
    public MyBatisNodeStateRepository(NodeAggregateMapper nodeAggregateMapper,
                                      TaskInstanceMapper taskInstanceMapper) {
        this(nodeAggregateMapper, taskInstanceMapper, null);
    }

    /** 方法说明：注入任务关系 Mapper，使重启恢复时保留加签顺序约束。 */
    public MyBatisNodeStateRepository(NodeAggregateMapper nodeAggregateMapper,
                                      TaskInstanceMapper taskInstanceMapper,
                                      TaskRelationMapper taskRelationMapper) {
        this.nodeAggregateMapper = nodeAggregateMapper;
        this.taskInstanceMapper = taskInstanceMapper;
        this.taskRelationMapper = taskRelationMapper;
    }

    @Override
    /** 方法说明：恢复节点版本、LSN、终态和全部任务状态，供签核策略计算。 */
    public Optional<NodeState> find(Long instanceId, Long nodeId, String nodeDefKey) {
        NodeAggregateEntity aggregate = nodeAggregateMapper.selectById(nodeId);
        if (aggregate != null && !instanceId.equals(aggregate.getInstanceId())) {
            return Optional.empty();
        }
        // 活动节点在首次终止前可能尚未创建 node_aggregate 行；任务表仍是可靠的恢复事实来源。
        var tasks = taskInstanceMapper.selectByNodeId(nodeId).stream()
                .filter(task -> instanceId.equals(task.getInstanceId()))
                .toList();
        if (aggregate == null && tasks.isEmpty()) {
            return Optional.empty();
        }
        boolean hasPendingTasks = tasks.stream().anyMatch(task -> task.getStatus() != null && task.getStatus() == 0);
        // 已终态聚合行下重新出现待办任务，视为节点进入新一轮激活周期
        boolean reenteredActiveCycle = hasPendingTasks && aggregate != null
                && aggregate.getStatus() != null && aggregate.getStatus() != 0;
        // 重入周期仅保留新周期任务（待办或晚于上次终态时间创建/完成的任务），避免混入旧轮次
        var effectiveTasks = reenteredActiveCycle
                ? tasks.stream()
                        .filter(task -> (task.getStatus() != null && task.getStatus() == 0)
                                || (aggregate.getTerminatedAt() != null
                                        && ((task.getCreatedAt() != null
                                                        && task.getCreatedAt().isAfter(aggregate.getTerminatedAt()))
                                                || (task.getFinishedAt() != null
                                                        && task.getFinishedAt().isAfter(aggregate.getTerminatedAt())))))
                        .toList()
                : tasks;
        String resolvedNodeDefKey = nodeDefKey != null
                ? nodeDefKey
                : aggregate == null ? null : aggregate.getNodeDefKey();
        int expectedCount = effectiveTasks.size();
        if (!reenteredActiveCycle && aggregate != null && aggregate.getExpectedCount() != null) {
            expectedCount = Math.max(expectedCount, aggregate.getExpectedCount());
        }
        // 以数据库行重建 NodeState 基线，版本/LSN/终态按聚合行恢复
        NodeState state = NodeState.freshInit(instanceId, nodeId, resolvedNodeDefKey,
                Math.max(1, expectedCount));
        effectiveTasks.forEach(task -> {
            state.registerTask(task.getId());
            state.setStatus(task.getId(), TaskStatus.fromCode(task.getStatus()));
            state.setTaskVersion(task.getId(), task.getVersion() == null ? 0L : task.getVersion());
        });
        effectiveTasks.forEach(task -> {
            if (task.getDelegationPeerTaskId() != null && state.hasTask(task.getDelegationPeerTaskId())) {
                state.registerDelegationPeer(task.getId(), task.getDelegationPeerTaskId());
            }
        });
        if (taskRelationMapper != null) {
            var relations = taskRelationMapper.selectByInstanceAndNode(instanceId, nodeId);
            relations.stream()
                    .filter(relation -> "ADD_SIGN".equals(relation.getRelationType()))
                    .filter(relation -> state.hasTask(relation.getParentTaskId()) && state.hasTask(relation.getChildTaskId()))
                    .forEach(relation -> state.registerAddSignRelation(
                            relation.getParentTaskId(), relation.getChildTaskId(), relation.getStrategy(),
                            relation.getRejectPolicy(), relation.getDecisionAssigneeId()));
            relations.stream()
                    .filter(relation -> "ADD_SIGN_DECISION".equals(relation.getRelationType()))
                    .filter(relation -> state.hasTask(relation.getParentTaskId()) && state.hasTask(relation.getChildTaskId()))
                    .forEach(relation -> state.registerAddSignDecisionRelation(
                            relation.getParentTaskId(), relation.getChildTaskId()));
        }
        if (aggregate != null) {
            state.setVersion(aggregate.getVersion() == null ? 0L : aggregate.getVersion());
            state.advanceLsn(aggregate.getLastAppliedLsn() == null ? 0L : aggregate.getLastAppliedLsn());
            state.setTerminated(!hasPendingTasks && (aggregate.getTerminatedAt() != null
                    || (aggregate.getStatus() != null && aggregate.getStatus() != 0)));
        }
        return Optional.of(state);
    }
}
