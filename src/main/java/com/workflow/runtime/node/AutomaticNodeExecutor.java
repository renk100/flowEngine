/** 模块说明：执行受控的 SERVICE_TASK、SCRIPT、TIMER 节点，支持低层 AutomaticNodeHandler 与业务级 JavaTaskHandler（Bean / SPI / 白名单 Class）。 */
package com.workflow.runtime.node;

import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.FormVariableChange;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.AutomaticNodeConfig;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.common.VariableCodec;
import com.workflow.tenant.TenantContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 自动节点执行器。
 *
 * <p>处理器由 {@link AutomaticHandlerRegistry} 统一解析（Spring Bean、Java SPI、白名单自定义 Class
 * 及兼容旧模式的 {@code nodeDefKey} 映射），缺少注册时 fail-closed，绝不静默跳过。</p>
 *
 * <ul>
 *   <li>命中低层 {@link AutomaticNodeHandler} 时原样委托并校验返回非空 {@link ChangeSet}；</li>
 *   <li>命中业务级 {@link JavaTaskHandler} 时自动将输出变量写入 {@code ChangeSet}（随 WAL 原子提交）、
 *       记录脱敏审计条目，并按合并新变量后的变量帧自动求值出边路由（支持条件边、单边 MOVE 与多边 FORK）。</li>
 * </ul>
 */
public class AutomaticNodeExecutor implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(AutomaticNodeExecutor.class);

    private final AutomaticHandlerRegistry registry;

    /** 方法说明：注入旧式自动节点处理器 Map（兼容既有构造与测试调用，不触发 ServiceLoader）。 */
    public AutomaticNodeExecutor(Map<String, AutomaticNodeHandler> handlers) {
        this(AutomaticHandlerRegistry.fromLegacyHandlers(handlers));
    }

    /** 方法说明：注入统一自动节点处理器注册中心（支持 Spring Bean、Java SPI 与受控自定义 Class）。 */
    public AutomaticNodeExecutor(AutomaticHandlerRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry is required");
    }

    /** 方法说明：暴露当前关联的处理器注册中心，供控制面查询与测试使用。 */
    public AutomaticHandlerRegistry registry() {
        return registry;
    }

    @Override
    /**
     * 方法说明：按节点定义配置解析并执行受控 Java 处理器，未注册或返回空结果均 fail-closed 拒绝。
     */
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        // ① 校验节点类型，确保只处理 SERVICE_TASK / SCRIPT / TIMER
        CompiledDefinition compiled = command.compiledDefinition();
        String nodeKey = command.token().currentNodeKey();
        ExecutionGraphNode node = compiled == null ? null : compiled.graph().node(nodeKey).orElse(null);
        NodeType type = node == null ? null : node.nodeType();
        if (type != NodeType.SERVICE_TASK && type != NodeType.SCRIPT && type != NodeType.TIMER) {
            throw new IllegalArgumentException("AutomaticNodeExecutor received unsupported node type=" + type);
        }

        // ② 通过注册中心解析处理器（支持 AUTO / BEAN / SPI / CLASS 及旧 nodeDefKey 兼容）
        AutomaticNodeConfig automaticConfig = node.automaticConfig();
        AutomaticHandlerRegistry.ResolvedHandler resolved = registry.resolve(nodeKey, type, automaticConfig);

        // ③ 低层 AutomaticNodeHandler 原样委托（保留完全自定义 ChangeSet / KernelSignal 能力）
        if (!resolved.isJavaTask()) {
            NodeExecutionResult result = resolved.lowLevelHandler().execute(command);
            if (result == null || result.changeSet() == null) {
                throw new IllegalStateException("Automatic node handler returned no durable result node=" + nodeKey);
            }
            return result;
        }

        // ④ 业务级 JavaTaskHandler：组装只读上下文 → 执行 → 原子写入变量/审计/路由信号
        return executeJavaTask(command, node, automaticConfig, resolved);
    }

    /** 方法说明：执行业务级 JavaTaskHandler 并将输出变量、审计日志与路由信号封装为原子 ChangeSet。 */
    private NodeExecutionResult executeJavaTask(NodeExecutionCommand command,
                                                ExecutionGraphNode node,
                                                AutomaticNodeConfig automaticConfig,
                                                AutomaticHandlerRegistry.ResolvedHandler resolved) {
        long instanceId = command.nodeState().getInstanceId();
        long nodeId = command.nodeState().getNodeId();
        String nodeKey = node.nodeDefKey();
        NodeType type = node.nodeType();
        CompiledDefinition compiled = command.compiledDefinition();
        Long processDefId = compiled != null && compiled.graph() != null
                ? compiled.graph().processDefId()
                : command.token().processDefId();
        int version = compiled != null && compiled.graph() != null
                ? compiled.graph().version()
                : command.token().definitionVersion();

        JavaTaskContext context = new JavaTaskContext(
                instanceId,
                command.token().tokenId(),
                nodeId,
                nodeKey,
                type,
                TenantContext.currentOrLegacy(),
                processDefId,
                version,
                command.variables(),
                automaticConfig == null ? Map.of() : automaticConfig.params());

        long startNanos = System.nanoTime();
        JavaTaskResult taskResult = resolved.javaTaskHandler().execute(context);
        long elapsedMs = Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
        if (taskResult == null) {
            throw new IllegalStateException("JavaTaskHandler returned null result handler="
                    + resolved.resolvedName() + " node=" + nodeKey);
        }

        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(nodeId);

        // 写入输出变量（使用 VariableCodec 无损编码，供后续网关 FEEL 求值与重启恢复）
        Map<String, Object> effectiveVariables = new HashMap<>(command.variables());
        List<String> writtenKeys = new java.util.ArrayList<>();
        for (Map.Entry<String, Object> entry : taskResult.outputVariables().entrySet()) {
            String rawKey = entry.getKey();
            if (rawKey == null) {
                continue;
            }
            String key = rawKey.replaceAll("\\p{Cntrl}", "").trim();
            if (key.isEmpty() || entry.getValue() == null) {
                continue;
            }
            Object oldVal = command.variables().get(key);
            Object newVal = entry.getValue();
            changeSet.addFormVariableChange(new FormVariableChange(
                    key,
                    oldVal == null ? null : VariableCodec.encode(oldVal),
                    VariableCodec.encode(newVal),
                    null));
            effectiveVariables.put(key, newVal);
            writtenKeys.add(key);
        }

        // 记录脱敏审计日志：仅记处理器名、来源、耗时、写入变量键名与安全说明，不打印敏感变量明文
        String auditOpinion = formatAuditOpinion(resolved, elapsedMs, writtenKeys, taskResult.opinion());
        changeSet.getAuditEntries().add(new AuditEntry(
                nodeId, null, 0L, auditActionFor(type), auditOpinion, true));

        List<KernelSignal> signals = resolveSignals(compiled, node, taskResult, effectiveVariables);
        log.info("自动节点 Java 处理器执行完成 instanceId={} nodeKey={} type={} source={} handler={} elapsedMs={} writtenVarKeys={}",
                instanceId, nodeKey, type, resolved.source(), resolved.resolvedName(), elapsedMs, writtenKeys);
        return new NodeExecutionResult(changeSet, signals);
    }

    /** 方法说明：按任务结果与最新变量帧计算下游调度信号（等待 / 定向目标 / 条件出边 / 默认出边或扇出）。 */
    private List<KernelSignal> resolveSignals(CompiledDefinition compiled,
                                              ExecutionGraphNode node,
                                              JavaTaskResult taskResult,
                                              Map<String, Object> effectiveVariables) {
        if (taskResult.suspend()) {
            return List.of(KernelSignal.none());
        }
        int depth = node.defaultChainDepth();
        String nodeKey = node.nodeDefKey();
        if (taskResult.nextNodeKey() != null) {
            String target = taskResult.nextNodeKey();
            if (compiled != null && compiled.graph().node(target).isEmpty()) {
                throw new IllegalStateException("JavaTaskHandler returned unknown nextNodeKey=" + target
                        + " at node=" + nodeKey);
            }
            return List.of(KernelSignal.moveTo(target, depth));
        }
        if (compiled == null || compiled.routeTable() == null) {
            return List.of(KernelSignal.none());
        }
        // 优先用包含本次输出变量的最新变量帧求值条件边，支持脚本节点直接按计算结果分流
        String conditionalTarget = RouteTableReader
                .firstMatchingConditionalTarget(nodeKey, compiled.routeTable(), effectiveVariables)
                .orElse(null);
        if (conditionalTarget != null && !conditionalTarget.isBlank()) {
            return List.of(KernelSignal.moveTo(conditionalTarget, depth));
        }
        List<String> passTargets = RouteTableReader.passTargets(nodeKey, compiled.routeTable());
        if (passTargets.isEmpty()) {
            return List.of(KernelSignal.none());
        }
        if (passTargets.size() == 1) {
            return List.of(KernelSignal.moveTo(passTargets.getFirst(), depth));
        }
        return List.of(KernelSignal.fork(passTargets, null, depth));
    }

    /** 方法说明：按自动节点类型映射审计动作名。 */
    private static String auditActionFor(NodeType type) {
        return switch (type) {
            case SCRIPT -> "SCRIPT_EXEC";
            case SERVICE_TASK -> "SERVICE_EXEC";
            case TIMER -> "TIMER_EXEC";
            default -> "AUTO_EXEC";
        };
    }

    /** 方法说明：格式化脱敏审计摘要并截断至 500 字符以内。 */
    private static String formatAuditOpinion(AutomaticHandlerRegistry.ResolvedHandler resolved,
                                             long elapsedMs,
                                             List<String> writtenKeys,
                                             String customOpinion) {
        StringBuilder sb = new StringBuilder();
        sb.append("执行 ").append(resolved.source()).append(" 处理器【").append(resolved.resolvedName()).append("】");
        sb.append("（").append(elapsedMs).append("ms");
        if (!writtenKeys.isEmpty()) {
            sb.append("，写入变量：").append(String.join(",", writtenKeys));
        }
        sb.append("）");
        if (customOpinion != null && !customOpinion.isBlank()) {
            sb.append(" · ").append(customOpinion.trim());
        }
        return sb.length() <= 500 ? sb.toString() : sb.substring(0, 497) + "...";
    }
}
