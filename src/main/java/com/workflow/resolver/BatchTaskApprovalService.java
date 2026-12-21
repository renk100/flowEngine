/** 模块说明：实现并发安全的批量审批通过/驳回服务（同实例严格串行 + 跨实例有界并行 + 去重保序）。 */
package com.workflow.resolver;

import com.workflow.api.dto.BatchConfirmResult;
import com.workflow.api.dto.BatchTaskItemResult;
import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.delegation.DelegationForbiddenException;
import com.workflow.instance.WorkflowInstanceNotFoundException;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.runtime.kernel.LoopGuardExceededException;
import com.workflow.runtime.kernel.WorkflowInstanceTerminalException;
import com.workflow.runtime.kernel.WorkflowNodeTerminalException;
import com.workflow.runtime.ownership.InstanceNotLocalException;
import com.workflow.runtime.token.ExecutionTokenConflictException;
import com.workflow.tenant.TenantContext;
import com.workflow.wal.WalCapacityExceededException;
import com.workflow.writebuffer.RetryableStorageException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 批量审批通过/驳回服务。
 *
 * <p>核心并发安全保障：</p>
 * <ul>
 *   <li>全部动作经由标准 {@link CommandResolver} → {@code KernelCommandSubmitter} → {@code SerialShardExecutor}
 *       → {@code Kernel} → WAL / {@code PendingChangeStore} / {@code PendingTaskFeed} 主链路提交，
 *       不绕过任何乐观锁、待办流或审计写入逻辑。</li>
 *   <li>按 {@code instanceId} 预归组：<b>同一实例内严格串行逐条执行</b>（防止会签/或签/比例签同批并发互相踩踏），
 *       <b>不同实例间通过有界线程池并行执行</b>（最多 {@value #MAX_CONCURRENCY} 并发，兼顾吞吐与数据库/WAL 背压）。</li>
 *   <li>单条失败严格隔离，映射为与 {@code WorkflowExceptionHandler} 一致的错误码，按去重后原始顺序返回汇总结果。</li>
 * </ul>
 */
public class BatchTaskApprovalService implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(BatchTaskApprovalService.class);

    public static final int MAX_BATCH_SIZE = 100;
    public static final int MAX_CONCURRENCY = 8;

    private final CommandResolver resolver;
    private final RouteIndex routeIndex;
    private final TaskRouteRepository taskRouteRepository;
    private final ExecutorService executor;

    /** 方法说明：注入命令解析器、路由索引与任务路由仓库，并创建有界批量审批线程池。 */
    public BatchTaskApprovalService(CommandResolver resolver,
                                    RouteIndex routeIndex,
                                    TaskRouteRepository taskRouteRepository) {
        if (resolver == null) {
            throw new IllegalArgumentException("resolver is required");
        }
        this.resolver = resolver;
        this.routeIndex = routeIndex;
        this.taskRouteRepository = taskRouteRepository;
        AtomicInteger seq = new AtomicInteger(1);
        this.executor = Executors.newFixedThreadPool(MAX_CONCURRENCY, runnable -> {
            Thread thread = new Thread(runnable, "batch-approval-" + seq.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        });
    }

    /** 方法说明：执行批量审批通过或批量驳回，返回与去重后 taskIds 严格同序的逐条结果。 */
    public BatchConfirmResult execute(ActionType action,
                                      String batchCommandId,
                                      List<Long> rawTaskIds,
                                      Long operatorId,
                                      String opinion,
                                      Map<String, Object> variables) {
        if (action != ActionType.APPROVE && action != ActionType.REJECT) {
            throw new IllegalArgumentException("batch action only supports APPROVE or REJECT: " + action);
        }
        if (batchCommandId == null || batchCommandId.isBlank()) {
            throw new IllegalArgumentException("commandId is required");
        }
        if (rawTaskIds == null || rawTaskIds.isEmpty()) {
            throw new IllegalArgumentException("taskIds must not be empty");
        }
        if (rawTaskIds.size() > MAX_BATCH_SIZE) {
            throw new IllegalArgumentException("taskIds size exceeds limit: " + MAX_BATCH_SIZE);
        }

        // ① 顺序去重：防止同一任务在同批被重复提交
        Set<Long> uniqueTaskIds = new LinkedHashSet<>(rawTaskIds.size());
        for (Long taskId : rawTaskIds) {
            if (taskId == null || taskId <= 0) {
                throw new IllegalArgumentException("taskId must be positive: " + taskId);
            }
            uniqueTaskIds.add(taskId);
        }

        // ② 预解析路由并按 instanceId 归组（同实例严格串行，跨实例有界并行）
        Map<Long, ResolvedRoute> resolvedRoutes = new HashMap<>(uniqueTaskIds.size());
        Map<Long, List<Long>> groupsByInstance = new LinkedHashMap<>();
        List<Long> unknownGroup = new ArrayList<>();
        for (Long taskId : uniqueTaskIds) {
            ResolvedRoute route = preResolveRoute(taskId);
            if (route != null && route.instanceId() != null) {
                resolvedRoutes.put(taskId, route);
                groupsByInstance.computeIfAbsent(route.instanceId(), k -> new ArrayList<>()).add(taskId);
            } else {
                unknownGroup.add(taskId);
            }
        }

        List<List<Long>> allGroups = new ArrayList<>(groupsByInstance.values());
        if (!unknownGroup.isEmpty()) {
            allGroups.add(unknownGroup);
        }

        Map<Long, BatchTaskItemResult> resultsByTaskId = new ConcurrentHashMap<>(uniqueTaskIds.size());
        Map<String, Object> immutableVars = (action == ActionType.APPROVE && variables != null && !variables.isEmpty())
                ? new HashMap<>(variables) : null;

        // ③ 仅 1 个组直接在当前线程按序执行，避免不必要的线程切换；多组时有界并行（每组内部仍严格串行）
        if (allGroups.size() == 1) {
            runGroup(allGroups.getFirst(), action, batchCommandId, operatorId, opinion,
                    immutableVars, resolvedRoutes, resultsByTaskId);
        } else {
            // 跨线程透传调用方租户上下文，避免 batch-approval-* 工作线程丢失租户并回退到 legacy
            String callerTenant = TenantContext.currentOrLegacy();
            List<CompletableFuture<Void>> futures = new ArrayList<>(allGroups.size());
            for (List<Long> group : allGroups) {
                futures.add(CompletableFuture.runAsync(() -> {
                    try (TenantContext.Scope ignored = TenantContext.open(callerTenant)) {
                        runGroup(group, action, batchCommandId, operatorId, opinion,
                                immutableVars, resolvedRoutes, resultsByTaskId);
                    }
                }, executor));
            }
            // 等待全部分组完成（单条异常已在 runGroup 内隔离捕获，此处不会因业务失败中断其他分组）
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        }

        // ④ 严格按去重后的原始输入顺序汇总结果，确保调用方可与提交列表逐项对应
        List<BatchTaskItemResult> orderedResults = new ArrayList<>(uniqueTaskIds.size());
        int succeeded = 0;
        for (Long taskId : uniqueTaskIds) {
            BatchTaskItemResult item = resultsByTaskId.get(taskId);
            if (item == null) {
                // 理论兜底：避免极端情况缺失某条任务结果
                item = BatchTaskItemResult.fail(taskId, null, null, "WF-3301", "internal workflow error", true);
            }
            if (item.success()) {
                succeeded++;
            }
            orderedResults.add(item);
        }
        int total = orderedResults.size();
        int failed = total - succeeded;
        log.info("批量审批完成 action={} commandId={} total={} succeeded={} failed={}",
                action, batchCommandId, total, succeeded, failed);
        return new BatchConfirmResult(action.name(), total, succeeded, failed, List.copyOf(orderedResults));
    }

    /**
     * 方法说明：单个实例组内严格顺序逐条执行，确保上一条命令 ACK 与内存态发布完成后再执行下一条。
     * <p>为什么必须按实例串行：同一实例的或签/比例签/会签节点多条待办若并行提交，可能出现状态互相覆盖或误判；
     * 通过记录 {@code succeededNodeIds}，还能在后续兄弟任务命中 {@code WF-3203} 时准确区分“同批前序任务已完成该节点”。</p>
     */
    private void runGroup(List<Long> taskIds,
                          ActionType action,
                          String batchCommandId,
                          Long operatorId,
                          String opinion,
                          Map<String, Object> variables,
                          Map<Long, ResolvedRoute> resolvedRoutes,
                          Map<Long, BatchTaskItemResult> resultsByTaskId) {
        // 记录本实例组内已成功提交的节点 ID，用于区分“同批前序任务已完成节点”与其他终态原因
        Set<Long> succeededNodeIds = new HashSet<>();
        for (Long taskId : taskIds) {
            ResolvedRoute preRoute = resolvedRoutes.get(taskId);
            Long instanceId = preRoute == null ? null : preRoute.instanceId();
            Long nodeId = preRoute == null ? null : preRoute.nodeId();
            try {
                // 派生稳定子幂等键（batchCommandId:taskId），防止同批子命令之间幂等冲突
                Command command = new Command();
                command.setCommandId(batchCommandId + ":" + taskId);
                command.setTaskId(taskId);
                if (preRoute != null) {
                    command.setInstanceId(preRoute.instanceId());
                    command.setNodeId(preRoute.nodeId());
                    if (preRoute.tokenId() != null) {
                        command.setTokenId(preRoute.tokenId());
                    }
                }
                command.setAction(action);
                command.setOperatorId(operatorId == null ? 0L : operatorId);
                command.setOpinion(opinion);
                // 为每条子命令拷贝独立变量 Map，避免下游修改互相污染
                if (variables != null) {
                    command.getExtra().put("variables", new HashMap<>(variables));
                }
                ResolveResult result = resolver.resolve(command);
                Long finalInstanceId = result.instanceId() != null ? result.instanceId() : instanceId;
                Long finalNodeId = result.nodeId() != null ? result.nodeId() : nodeId;
                if (!result.accepted()) {
                    log.warn("批量审批子命令被队列背压拒绝 batchCommandId={} taskId={} instanceId={}",
                            batchCommandId, taskId, finalInstanceId);
                    resultsByTaskId.put(taskId, BatchTaskItemResult.fail(
                            taskId, finalInstanceId, finalNodeId, "WF-3501", "worker queue is full", true));
                } else {
                    if (finalNodeId != null) {
                        succeededNodeIds.add(finalNodeId);
                    }
                    resultsByTaskId.put(taskId, BatchTaskItemResult.ok(taskId, finalInstanceId, finalNodeId));
                }
            } catch (Exception error) {
                // 单条异常隔离：记录诊断日志并映射为明确中文错误原因，不中断同组后续任务
                boolean sameNodeSucceeded = nodeId != null && succeededNodeIds.contains(nodeId);
                BatchTaskItemResult failed = mapFailure(taskId, instanceId, nodeId, sameNodeSucceeded, error);
                log.debug("批量审批单条未通过 batchCommandId={} taskId={} instanceId={} nodeId={} code={} reason={}",
                        batchCommandId, taskId, instanceId, nodeId, failed.errorCode(), failed.errorMessage());
                resultsByTaskId.put(taskId, failed);
            }
        }
    }

    /**
     * 方法说明：预解析任务所属实例与节点路由（优先读 RouteIndex，未命中回查 DB 并回填缓存）。
     * <p>若查询异常或未命中，返回 null 交由后续 {@link CommandResolver} 兜底处理并返回标准错误。</p>
     */
    private ResolvedRoute preResolveRoute(Long taskId) {
        try {
            if (routeIndex != null) {
                RouteInfo cached = routeIndex.getTaskRoute(taskId).orElse(null);
                if (cached != null && cached.instanceId() != null) {
                    return new ResolvedRoute(cached.instanceId(), cached.nodeId(), cached.tokenId());
                }
            }
            if (taskRouteRepository != null) {
                TaskInstanceEntity row = taskRouteRepository.selectRouteInfoById(taskId);
                if (row != null && row.getInstanceId() != null) {
                    RouteInfo route = new RouteInfo(row.getInstanceId(), row.getNodeId());
                    if (routeIndex != null) {
                        routeIndex.putTaskRoute(taskId, route);
                    }
                    return new ResolvedRoute(route.instanceId(), route.nodeId(), null);
                }
            }
        } catch (Exception error) {
            log.debug("批量审批预解析任务路由失败，交由 CommandResolver 兜底 taskId={} error={}",
                    taskId, error.getMessage());
        }
        return null;
    }

    /**
     * 方法说明：将单条子命令异常映射为与 {@code WorkflowExceptionHandler} 一致的错误码与清晰的中文原因。
     *
     * @param sameNodeSucceededInBatch 同批前序命令是否已成功推进该任务所属节点（用于精准解释或签/比例签冲突）
     */
    private BatchTaskItemResult mapFailure(Long taskId, Long instanceId, Long nodeId,
                                           boolean sameNodeSucceededInBatch, Exception error) {
        String rawMsg = error.getMessage() == null ? "" : error.getMessage();
        // 节点/实例终态类错误区分同批前序任务导致与外部并发操作，映射 WF-3203
        if (error instanceof WorkflowNodeTerminalException) {
            String message;
            if (sameNodeSucceededInBatch) {
                // 同批中前面任务已触发节点完成（如或签/比例签达标或驳回），后续兄弟任务被作废属正常并发保护
                message = "同批前序任务已使该节点完成（如或签/比例签达标或驳回），本任务已自动作废，无需重复处理（nodeId="
                        + nodeId + "）";
            } else if (rawMsg.contains("already completed")) {
                message = "该任务已完成或作废，无法重复操作（taskId=" + taskId + "）";
            } else {
                message = "该节点已结束（可能已由他人审批、退回或跳审），无法继续操作（nodeId=" + nodeId + "）";
            }
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3203", message, false);
        }
        if (error instanceof WorkflowInstanceTerminalException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3203",
                    "所属流程实例已结束，无法继续操作", false);
        }
        // 参数/不存在类错误按原因细化为 WF-1001 提示
        if (error instanceof IllegalArgumentException || error instanceof WorkflowInstanceNotFoundException) {
            String message = rawMsg;
            if (rawMsg.contains("taskId not found")) {
                message = "任务不存在（taskId=" + taskId + "）";
            } else if (rawMsg.contains("does not belong to active node")) {
                message = "该任务已不属于当前活跃节点，可能已流转或作废";
            }
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-1001", message, false);
        }
        if (error instanceof DelegationForbiddenException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3403",
                    !rawMsg.isBlank() ? rawMsg : "当前操作人无权执行该审批动作", false);
        }
        if (error instanceof SecurityException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3403",
                    "当前操作人无权执行该审批动作", false);
        }
        if (error instanceof InstanceNotLocalException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3102",
                    "所属流程实例归属其他集群节点，请转发至归属节点处理", false);
        }
        if (error instanceof AmbiguousTargetException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3101",
                    "流程实例存在多个活跃节点，无法定位唯一目标", false);
        }
        // 可重试错误：Token 并发冲突、系统繁忙/背压、存储瞬时故障与未知内部异常
        if (error instanceof ExecutionTokenConflictException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3201",
                    "流程状态发生并发变更，请稍后重试", true);
        }
        if (error instanceof SystemBusyException
                || error instanceof RejectedExecutionException
                || error instanceof WalCapacityExceededException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3501",
                    "流程引擎繁忙，请使用相同 commandId 重试", true);
        }
        if (error instanceof RetryableStorageException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3502",
                    "存储服务暂时不可用，请稍后重试", true);
        }
        if (error instanceof LoopGuardExceededException) {
            return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-2201",
                    "节点循环次数超过配置的 loopGuard 上限，已触发防死循环保护（" + rawMsg + "）", false);
        }
        log.warn("批量审批单条任务执行异常 taskId={} instanceId={}", taskId, instanceId, error);
        return BatchTaskItemResult.fail(taskId, instanceId, nodeId, "WF-3301", "内部处理异常，请稍后重试", true);
    }

    /** 方法说明：优雅关闭跨实例批量并发线程池（由 Spring 容器销毁钩子触发）。 */
    @Override
    public void close() {
        executor.shutdown();
    }

    /** 方法说明：任务预解析路由结果（实例、节点与可选分支 Token）。 */
    private record ResolvedRoute(Long instanceId, Long nodeId, Long tokenId) {
    }
}
