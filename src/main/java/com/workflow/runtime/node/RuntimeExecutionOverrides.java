/** 模块说明：定义节点执行期的动态覆盖上下文（指派审批人、指派网关分支、退回路由栈与历史审批人）。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NodeDesignationChange;
import com.workflow.changeset.ReturnRouteChange;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * 运行时动态覆盖上下文：随 {@link NodeExecutionCommand} 在单次调度链中不可变传递，
 * 避免单例 NodeExecutor 访问数据库或持有可变实例字段。
 */
public record RuntimeExecutionOverrides(
        Map<String, List<Long>> assigneeDesignations,
        Map<String, List<String>> gatewayDesignations,
        List<ActiveReturnRoute> activeReturnRoutes,
        Map<String, List<Long>> returnTargetAssignees,
        Long startedBy,
        boolean returningToStart,
        Set<String> visitedNodeKeys) {

    /** 方法说明：深拷贝并冻结动态覆盖集合，保证跨调度链共享时不可变。 */
    public RuntimeExecutionOverrides {
        assigneeDesignations = copyLongListMap(assigneeDesignations);
        gatewayDesignations = copyStringListMap(gatewayDesignations);
        activeReturnRoutes = activeReturnRoutes == null ? List.of() : List.copyOf(activeReturnRoutes);
        returnTargetAssignees = copyLongListMap(returnTargetAssignees);
        visitedNodeKeys = visitedNodeKeys == null ? null : Collections.unmodifiableSet(new java.util.LinkedHashSet<>(visitedNodeKeys));
    }

    /** 空覆盖上下文（默认无动态指派、无退回直送栈、不限制历史校验以兼容纯内存单测）。 */
    public static RuntimeExecutionOverrides empty() {
        return new RuntimeExecutionOverrides(Map.of(), Map.of(), List.of(), Map.of(), null, false, null);
    }

    /** 活跃退回路由条目（按 triggerLsn, id 升序保存，末尾为栈顶最新）。 */
    public record ActiveReturnRoute(
            long id,
            long tokenId,
            String returnFromNodeKey,
            String returnToNodeKey,
            ReturnMode returnMode,
            ReturnAssigneeMode assigneeMode) {
    }

    /** 查询当前 Token 上位于指定节点（returnToNodeKey）的最新一条活跃退回路由。 */
    public Optional<ActiveReturnRoute> topReturnRouteFor(long tokenId, String nodeKey) {
        if (nodeKey == null || activeReturnRoutes.isEmpty()) {
            return Optional.empty();
        }
        for (int i = activeReturnRoutes.size() - 1; i >= 0; i--) {
            ActiveReturnRoute route = activeReturnRoutes.get(i);
            if (route.tokenId() == tokenId && nodeKey.equals(route.returnToNodeKey())) {
                return Optional.of(route);
            }
        }
        return Optional.empty();
    }

    /** 查询指定节点是否存在任意活跃的退回路由（用于跨节点/跨批次重入 START 节点判定）。 */
    public boolean hasActiveReturnTo(long tokenId, String nodeKey) {
        return topReturnRouteFor(tokenId, nodeKey).isPresent();
    }

    /** 替换 returnTargetAssignees（用于 REJECT_TO_NODE 选择 HISTORICAL_APPROVERS 时注入预解析人选）。 */
    public RuntimeExecutionOverrides withReturnTargetAssignees(Map<String, List<Long>> targetAssignees) {
        return new RuntimeExecutionOverrides(
                assigneeDesignations,
                gatewayDesignations,
                activeReturnRoutes,
                targetAssignees,
                startedBy,
                returningToStart,
                visitedNodeKeys);
    }

    /** 设置 returningToStart 标记（续跑或重入开始节点时使用）。 */
    public RuntimeExecutionOverrides withReturningToStart(boolean returning) {
        return new RuntimeExecutionOverrides(
                assigneeDesignations,
                gatewayDesignations,
                activeReturnRoutes,
                returnTargetAssignees,
                startedBy,
                returning,
                visitedNodeKeys);
    }

    /**
     * 将本步骤 ChangeSet 新产生的动态指派与退回路由变更合并进下一跳的覆盖上下文，
     * 保证同一调度链内（如审批通过+指派 → 紧邻网关/审批节点）立即可见最新值。
     */
    public RuntimeExecutionOverrides withMergedChanges(ChangeSet changeSet, long nextTokenId,
                                                       String nextNodeKey, String startNodeKey) {
        if (changeSet == null) {
            return returningToStart ? withReturningToStart(false) : this;
        }
        List<NodeDesignationChange> desChanges = changeSet.getNodeDesignationChanges();
        List<ReturnRouteChange> routeChanges = changeSet.getReturnRouteChanges();
        boolean hasNewDes = desChanges != null && !desChanges.isEmpty();
        boolean hasNewRoutes = routeChanges != null && !routeChanges.isEmpty();
        boolean nextIsStart = startNodeKey != null && startNodeKey.equals(nextNodeKey);
        // ① 仅在当前步骤没有产生新的指派/退回变更时做轻量复用，避免每跳自动节点分配新对象
        if (!hasNewDes && !hasNewRoutes) {
            boolean stayStartReturn = nextIsStart && hasActiveReturnTo(nextTokenId, startNodeKey);
            return stayStartReturn == returningToStart ? this : withReturningToStart(stayStartReturn);
        }

        // ② 叠加本步骤新产生的动态指派：同目标以最新写入覆盖旧值（最新为准）
        Map<String, List<Long>> mergedAssignees = new LinkedHashMap<>(assigneeDesignations);
        Map<String, List<String>> mergedGateways = new LinkedHashMap<>(gatewayDesignations);
        if (hasNewDes) {
            for (NodeDesignationChange change : desChanges) {
                if (change.targetNodeKey() == null || change.targetNodeKey().isBlank()) {
                    continue;
                }
                String typeStr = change.designationType() == null ? "" : change.designationType().toUpperCase(Locale.ROOT);
                if (DesignationType.ASSIGNEE.name().equals(typeStr)) {
                    List<Long> parsed = change.values().stream()
                            .map(RuntimeExecutionOverrides::parsePositiveLong)
                            .filter(id -> id != null && id > 0)
                            .distinct()
                            .toList();
                    if (!parsed.isEmpty()) {
                        mergedAssignees.put(change.targetNodeKey(), parsed);
                    }
                } else if (DesignationType.GATEWAY_BRANCH.name().equals(typeStr)) {
                    List<String> branches = change.values().stream()
                            .filter(v -> v != null && !v.isBlank())
                            .map(String::trim)
                            .distinct()
                            .toList();
                    if (!branches.isEmpty()) {
                        mergedGateways.put(change.targetNodeKey(), branches);
                    }
                }
            }
        }

        // ③ 叠加退回路由栈变更：先按 cancelExistingOnToken 清栈，再推入 ACTIVE 或移除 CONSUMED/CANCELED
        List<ActiveReturnRoute> mergedRoutes = new ArrayList<>(activeReturnRoutes);
        boolean newlyReturningToStart = false;
        if (hasNewRoutes) {
            for (ReturnRouteChange rc : routeChanges) {
                long rcTokenId = rc.tokenId() == null ? nextTokenId : rc.tokenId();
                if (rc.cancelExistingOnToken()) {
                    mergedRoutes.removeIf(r -> r.tokenId() == rcTokenId);
                }
                String status = rc.status() == null ? "" : rc.status().toUpperCase(Locale.ROOT);
                if ("ACTIVE".equals(status)) {
                    ReturnMode mode = parseReturnMode(rc.returnMode());
                    ReturnAssigneeMode assigneeMode = parseAssigneeMode(rc.assigneeMode());
                    mergedRoutes.add(new ActiveReturnRoute(
                            rc.id(), rcTokenId, rc.returnFromNodeKey(), rc.returnToNodeKey(), mode, assigneeMode));
                    if (nextIsStart && startNodeKey.equals(rc.returnToNodeKey())) {
                        newlyReturningToStart = true;
                    }
                } else if ("CONSUMED".equals(status) || "CANCELED".equals(status)) {
                    if (rc.id() > 0L) {
                        mergedRoutes.removeIf(r -> r.id() == rc.id());
                    }
                }
            }
        }
        // ④ 仅当下一跳本身是开始节点且存在指向开始节点的活跃退回路由时才标记 returningToStart，避免离开 START 后污染后续节点
        boolean finalReturningToStart = nextIsStart
                && (newlyReturningToStart || mergedRoutes.stream()
                .anyMatch(r -> r.tokenId() == nextTokenId && startNodeKey.equals(r.returnToNodeKey())));
        return new RuntimeExecutionOverrides(
                mergedAssignees,
                mergedGateways,
                mergedRoutes,
                returnTargetAssignees,
                startedBy,
                finalReturningToStart,
                visitedNodeKeys);
    }

    /** 方法说明：将字符串解析为正 Long，空白、非法或非正数返回 null。 */
    private static Long parsePositiveLong(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            long val = Long.parseLong(raw.trim());
            return val > 0 ? val : null;
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    /** 方法说明：大小写不敏感解析退回模式，空值或非法值按 SEQUENTIAL 兜底。 */
    public static ReturnMode parseReturnMode(String raw) {
        if (raw == null || raw.isBlank()) {
            return ReturnMode.SEQUENTIAL;
        }
        try {
            return ReturnMode.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ignored) {
            return ReturnMode.SEQUENTIAL;
        }
    }

    /** 方法说明：大小写不敏感解析退回审批人模式，空值或非法值按 CONFIGURED_ASSIGNEES 兜底。 */
    public static ReturnAssigneeMode parseAssigneeMode(String raw) {
        if (raw == null || raw.isBlank()) {
            return ReturnAssigneeMode.CONFIGURED_ASSIGNEES;
        }
        try {
            return ReturnAssigneeMode.valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ignored) {
            return ReturnAssigneeMode.CONFIGURED_ASSIGNEES;
        }
    }

    /** 方法说明：拷贝键到 Long 列表的映射为不可变结构并过滤空键值。 */
    private static Map<String, List<Long>> copyLongListMap(Map<String, List<Long>> src) {
        if (src == null || src.isEmpty()) {
            return Map.of();
        }
        Map<String, List<Long>> out = new HashMap<>(src.size());
        src.forEach((k, v) -> {
            if (k != null && v != null) {
                out.put(k, List.copyOf(v));
            }
        });
        return Collections.unmodifiableMap(out);
    }

    /** 方法说明：拷贝键到字符串列表的映射为不可变结构并过滤空键值。 */
    private static Map<String, List<String>> copyStringListMap(Map<String, List<String>> src) {
        if (src == null || src.isEmpty()) {
            return Map.of();
        }
        Map<String, List<String>> out = new HashMap<>(src.size());
        src.forEach((k, v) -> {
            if (k != null && v != null) {
                out.put(k, List.copyOf(v));
            }
        });
        return Collections.unmodifiableMap(out);
    }
}
