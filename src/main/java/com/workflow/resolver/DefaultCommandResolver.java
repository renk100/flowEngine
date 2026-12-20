/** 模块说明：补全命令路由并将其提交到实例所属分片 Worker。 */
package com.workflow.resolver;

import com.workflow.api.dto.Command;
import com.workflow.persistence.mapper.TaskInstanceMapper;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.workflow.common.NodeIdCodec;


/**
 * Resolves command routing through Redis index first and MySQL fallback second.
 */
public class DefaultCommandResolver implements CommandResolver {
    private static final Logger log = LoggerFactory.getLogger(DefaultCommandResolver.class);
    private final RouteIndex routeIndex;
    private final TaskRouteRepository taskRouteRepository;
    private final CommandSubmitter submitter;

    /** 方法说明：注入路由索引、任务路由仓库和命令提交器。 */
    public DefaultCommandResolver(RouteIndex routeIndex, TaskRouteRepository taskRouteRepository, CommandSubmitter submitter) {
        this.routeIndex = routeIndex;
        this.taskRouteRepository = taskRouteRepository;
        this.submitter = submitter;
    }

    @Override
    /** 方法说明：补全命令的实例与节点路由，并将命令提交到 WorkflowKernel。
     * 分段计时（debug 级）：路由耗时 + Kernel 提交耗时（含分片排队与命令执行全程）。 */
    public ResolveResult resolve(Command command) {
        long routeStartedNanos = System.nanoTime();
        log.debug("开始解析命令路由 commandId={} taskId={} instanceId={} nodeId={}",
                command.getCommandId(), command.getTaskId(), command.getInstanceId(), command.getNodeId());
        hydrateRoute(command);
        long routeEndedNanos = System.nanoTime();
        boolean accepted = submitter.submit(command);
        if (!accepted) {
            log.warn("Kernel 调度繁忙 commandId={} routingKey={}", command.getCommandId(), command.routingKey());
            throw new SystemBusyException("kernel dispatch is busy");
        }
        if (log.isDebugEnabled()) {
            long submitEndedNanos = System.nanoTime();
            log.debug("命令路由分段 commandId={} route={}us submit={}us",
                    command.getCommandId(),
                    (routeEndedNanos - routeStartedNanos) / 1000,
                    (submitEndedNanos - routeEndedNanos) / 1000);
        }
        // 每命令一条，高吞吐下 INFO 会显著放大日志 I/O；排障用 DEBUG（异常路径仍有 WARN/ERROR）
        log.debug("命令已提交到 Kernel commandId={} instanceId={} nodeId={}",
                command.getCommandId(), command.getInstanceId(), command.getNodeId());
        return new ResolveResult(true, command.getInstanceId(), command.getNodeId());
    }

    /** 方法说明：按任务、实例和节点标识逐级补全命令路由信息。 */
    private void hydrateRoute(Command command) {
        if (command.getNodeId() != null && command.getInstanceId() != null) {
            // 实例+节点已明确但缺 tokenId（如 add-sign/加签类命令）：用任务路由补齐。
            // 为什么必须补：fork/网关父 Token 场景下同一节点 ID 可能对应多个分支执行，
            // 且 WAL 异步落库窗口内 DB 查不到 Token——只有路由索引持有权威的所属分支。
            if (command.getTokenId() == null && command.getTaskId() != null) {
                routeIndex.getTaskRoute(command.getTaskId()).ifPresent(route -> {
                    if (route.tokenId() != null) {
                        command.setTokenId(route.tokenId());
                    }
                });
            }
            return;
        }
        if (command.getTaskId() != null) {
            resolveByTaskId(command);
            return;
        }
        if (command.getInstanceId() != null) {
            resolveByInstanceId(command);
            return;
        }
        throw new IllegalArgumentException("command lacks route identifiers");
    }

    /** 方法说明：优先从路由索引读取任务归属，未命中时查询数据库并回填索引。 */
    private void resolveByTaskId(Command command) {
        routeIndex.getTaskRoute(command.getTaskId()).ifPresentOrElse(route -> {
            command.setInstanceId(route.instanceId());
            command.setNodeId(route.nodeId());
            if (route.tokenId() != null) {
                command.setTokenId(route.tokenId());
            }
        }, () -> {
            var row = taskRouteRepository.selectRouteInfoById(command.getTaskId());
            if (row == null) {
                log.warn("任务路由不存在 taskId={}", command.getTaskId());
                throw new IllegalArgumentException("taskId not found: " + command.getTaskId());
            }
            RouteInfo route = new RouteInfo(row.getInstanceId(), row.getNodeId());
            routeIndex.putTaskRoute(command.getTaskId(), route);
            command.setInstanceId(route.instanceId());
            command.setNodeId(route.nodeId());
        });
    }

    /** 方法说明：根据实例当前活动节点确定唯一命令目标，发现多目标时拒绝隐式选择。
     * 路由索引未命中时以 execution_token 的活跃 Token 为兜底事实源，并回填索引，
     * 避免实例级命令（如撤回）在索引缺失时错误失败。 */
    private void resolveByInstanceId(Command command) {
        if (routeIndex == null) {
            // 轻量装配无路由索引时，交由提交器直接按 instanceId 解析活动 Token（如测试夹具/实例级撤回）
            return;
        }
        boolean isWholeInstanceWithdraw = command.getAction() == com.workflow.common.enums.ActionType.WITHDRAW;
        List<Long> activeNodes = routeIndex.getActiveNodes(command.getInstanceId());
        if (activeNodes.size() == 1 || (isWholeInstanceWithdraw && !activeNodes.isEmpty())) {
            command.setNodeId(activeNodes.get(0));
            return;
        }
        if (activeNodes.isEmpty()) {
            List<TaskInstanceMapper.ActiveNodeRow> rows = taskRouteRepository.selectActiveNodeRows(command.getInstanceId());
            if (rows.isEmpty()) {
                log.warn("流程实例没有活动节点 instanceId={}", command.getInstanceId());
                throw new IllegalStateException("instance has no active node: " + command.getInstanceId());
            }
            if (rows.size() == 1 || isWholeInstanceWithdraw) {
                long nodeId = nodeIdFor(rows.getFirst());
                command.setNodeId(nodeId);
                routeIndex.putActiveNode(command.getInstanceId(), nodeId);
                return;
            }
            log.warn("流程实例存在多个活动节点且命令未指定节点 instanceId={} nodeCount={}",
                    command.getInstanceId(), rows.size());
            throw new AmbiguousTargetException("instance has multiple active nodes, nodeId is required");
        }
        log.warn("流程实例存在多个活动节点且命令未指定节点 instanceId={} nodeCount={}",
                command.getInstanceId(), activeNodes.size());
        throw new AmbiguousTargetException("instance has multiple active nodes, nodeId is required");
    }

    /** 方法说明：节点聚合 ID 推导——统一走 NodeIdCodec（与内核/提交器公式一致）。 */
    private long nodeIdFor(TaskInstanceMapper.ActiveNodeRow row) {
        return NodeIdCodec.nodeIdFor(row.tokenId(), row.currentNodeKey());
    }
}
