/** 模块说明：定义子流程节点执行器 (SubProcessNodeExecutor)，支持内联片段与独立实例双模式。 */
package com.workflow.runtime.node;

import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.SubProcessLaunchChange;
import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.SubProcessNodeConfig;
import com.workflow.runtime.model.ScopeType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 子流程节点执行器。双模式：内联片段（默认）/ 独立实例。
 * 共享模式从 NodeExecutionCommand 的编译定义读取当前节点配置；保留构造器参数模式，
 * 兼容不携带编译定义的直接测试和旧调用。
 */
public class SubProcessNodeExecutor implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(SubProcessNodeExecutor.class);
    private final String subProcessStartNodeKey;
    private final SubProcessNodeConfig instanceConfig;

    /** 方法说明：创建不持有任何流程定义配置的共享子流程运行时。 */
    public SubProcessNodeExecutor() { this(null, SubProcessNodeConfig.empty()); }

    /** 方法说明：创建仅指定内联子流程起始节点、无独立实例配置的执行器。 */
    public SubProcessNodeExecutor(String subProcessStartNodeKey) { this(subProcessStartNodeKey, SubProcessNodeConfig.empty()); }
    /** 方法说明：创建兼容旧调用、同时持有内联子流程起点与独立实例配置的执行器。 */
    public SubProcessNodeExecutor(String subProcessStartNodeKey, SubProcessNodeConfig instanceConfig) {
        this.subProcessStartNodeKey = subProcessStartNodeKey;
        this.instanceConfig = instanceConfig == null ? SubProcessNodeConfig.empty() : instanceConfig;
    }
    /** 方法说明：返回子流程分支使用的 Token 作用域类型。 */
    public ScopeType scopeType() { return ScopeType.SUB_PROCESS; }

    @Override
    /** 方法说明：按子流程模式分派执行。
     *  核心逻辑：
     *  - 双模式：内联片段（父定义内嵌子图，SPAWN_SCOPE 新建 scope 子 Token 直接跑子起点）；
     *    独立实例（subProcessKeys 静态/动态解析，由 SubProcessCoordinator 落子实例）。
     *  - 配置一律从命令携带的编译制品现读（共享实例跨定义安全），构造器字段仅作兼容回退。 */
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        SubProcessConfiguration configuration = configurationFor(command);
        log.debug("子流程节点执行 instanceId={} nodeKey={} mode={}",
                command.nodeState().getInstanceId(), command.token().currentNodeKey(),
                configuration.instanceConfig().isInstanceMode() ? "INSTANCE" : "INLINE");
        if (configuration.instanceConfig().isInstanceMode()) return executeInstanceMode(command, configuration);
        return executeInlineFragment(command, configuration);
    }

    /** 方法说明：命令携带定义时以当前图节点为准，避免构造器配置跨定义复用。
     *  核心逻辑：从编译图取当前 SUBPROCESS 节点的配置；内联片段要求 subProcessStartNodeKey
     *  非空，独立实例要求 SubProcessNodeConfig 非空，否则 fail-closed（定义缺配置即拒绝）。 */
    private SubProcessConfiguration configurationFor(NodeExecutionCommand command) {
        CompiledDefinition definition = command.compiledDefinition();
        if (definition == null) return new SubProcessConfiguration(subProcessStartNodeKey, instanceConfig);
        ExecutionGraphNode node = definition.graph().node(command.token().currentNodeKey())
                .orElseThrow(() -> new IllegalStateException("Subprocess node definition not found node="
                        + command.token().currentNodeKey()));
        if (node.nodeType() != NodeType.SUBPROCESS) {
            throw new IllegalStateException("Node is not a subprocess node=" + node.nodeDefKey());
        }
        SubProcessNodeConfig config = node.subProcessConfig();
        boolean instanceMode = config != null && config.isInstanceMode();
        if (!instanceMode && (node.subProcessStartNodeKey() == null || node.subProcessStartNodeKey().isBlank())) {
            throw new IllegalStateException("Subprocess configuration missing node=" + node.nodeDefKey());
        }
        return new SubProcessConfiguration(node.subProcessStartNodeKey(), config);
    }

    /** 内联片段模式：发 SPAWN_SCOPE 信号，让 Kernel 为子流程新建 scope 子 Token 并激活子起点节点。
     *  子 Token 与父 Token 构成父子树，子完成时父 Token 由 propagate 推进。 */
    private NodeExecutionResult executeInlineFragment(NodeExecutionCommand command,
                                                       SubProcessConfiguration configuration) {
        String key = command.token().currentNodeKey();
        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(command.nodeState().getInstanceId());
        cs.setNodeId(command.nodeState().getNodeId());
        NodeDefinitionProvider p = command.nodeDefinitionProvider();
        int depth = p != null ? p.resolve(key).defaultChainDepth() : 0;
        return new NodeExecutionResult(cs, List.of(KernelSignal.spawnScope(
                configuration.subProcessStartNodeKey(), ScopeType.SUB_PROCESS, depth)));
    }

    /** 独立实例模式：区分"首次进入"与"子流程完成恢复"两个时机。
     *  - 首次进入：登记 SubProcessLaunchChange（coordinator 据此解析 key/预生成子实例/挂起父 Token），
     *    父 Token 停在子流程节点等子实例完成。
     *  - 恢复（SUB_PROCESS_RESUME）：按子流程结果移动父 Token——子流程要求终止父实例则终态化，
     *    否则按 extra 携带的 subProcessMoveTo 目标 MOVE 继续。 */
    private NodeExecutionResult executeInstanceMode(NodeExecutionCommand command,
                                                    SubProcessConfiguration configuration) {
        String key = command.token().currentNodeKey();
        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(command.nodeState().getInstanceId());
        cs.setNodeId(command.nodeState().getNodeId());
        boolean withdraw = command.commands().stream().anyMatch(c -> c.getAction() == ActionType.WITHDRAW);
        if (withdraw) {
            // 子流程挂起在嵌套孙子流程节点上时收到级联取消/撤回：直接终止实例并记录审计，绝不重新触发启动分支
            Command wc = command.commands().stream().filter(c -> c.getAction() == ActionType.WITHDRAW).findFirst().orElseThrow();
            String opinion = wc.getOpinion() == null || wc.getOpinion().isBlank() ? "子流程撤回/取消" : wc.getOpinion();
            cs.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "CANCELED"));
            cs.getAuditEntries().add(new AuditEntry(command.nodeState().getNodeId(),
                    wc.getTaskId(), wc.getOperatorId(), ActionType.WITHDRAW.name(), opinion, true));
            return new NodeExecutionResult(cs, List.of(KernelSignal.none()));
        }
        boolean resume = command.commands().stream().anyMatch(c -> c.getAction() == ActionType.SUB_PROCESS_RESUME);
        if (!resume) {
            // ① 首次进入：登记触发分支的 tokenId 与节点 key，避免并行网关下挂起错误分支
            int chainDepth = defaultChainDepth(command);
            cs.addSubProcessLaunch(new SubProcessLaunchChange(
                    key, chainDepth, command.token().tokenId()));
            // ② 异步不阻塞模式：启动意图已登记，主流程不等待子流程完成，立即按出边继续向下流转
            if (!configuration.instanceConfig().waitForCompletion()) {
                return advanceAsync(command, cs, key, Math.max(chainDepth, 1));
            }
            return new NodeExecutionResult(cs, List.of(KernelSignal.none()));
        }
        // ② 子流程完成恢复：读取恢复命令
        var rc = command.commands().stream().filter(c -> c.getAction() == ActionType.SUB_PROCESS_RESUME).findFirst().orElseThrow();
        // ③ 子流程要求终止父实例（如 WAIT/TERMINATE_PARENT 策略）→ 父实例终态化
        if (Boolean.parseBoolean(String.valueOf(rc.getExtra().getOrDefault("subProcessTerminateParent", "false")))) {
            cs.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "TERMINATED"));
            return new NodeExecutionResult(cs, List.of(KernelSignal.none()));
        }
        // ④ 常规恢复：按 coordinator 计算好的下一节点 MOVE（写回变量在 coordinator 侧已完成）
        String moveTo = String.valueOf(rc.getExtra().getOrDefault("subProcessMoveTo", ""));
        if (moveTo.isBlank()) return new NodeExecutionResult(cs, List.of(KernelSignal.none()));
        return new NodeExecutionResult(cs, List.of(KernelSignal.moveTo(moveTo, defaultChainDepth(command))));
    }

    /** 方法说明：异步不阻塞子流程触发后立即解析非驳回出边并推进父流程 Token。 */
    private NodeExecutionResult advanceAsync(NodeExecutionCommand command, ChangeSet cs, String nodeKey, int depth) {
        CompiledDefinition definition = command.compiledDefinition();
        if (definition == null || definition.routeTable() == null) {
            return new NodeExecutionResult(cs, List.of(KernelSignal.none()));
        }
        List<String> targets = RouteTableReader.passTargets(nodeKey, definition.routeTable());
        if (targets.isEmpty() && definition.graph() != null) {
            targets = definition.graph().nodes().values().stream()
                    .filter(node -> node.nodeType() == NodeType.END)
                    .map(ExecutionGraphNode::nodeDefKey)
                    .findFirst()
                    .map(List::of)
                    .orElse(List.of());
        }
        if (targets.isEmpty()) {
            return new NodeExecutionResult(cs, List.of(KernelSignal.none()));
        }
        if (targets.size() == 1) {
            return new NodeExecutionResult(cs, List.of(KernelSignal.moveTo(targets.getFirst(), depth)));
        }
        return new NodeExecutionResult(cs, List.of(KernelSignal.fork(targets, command.token().scopeType(), depth)));
    }

    /** 方法说明：解析当前节点默认自动流转链深度，定义提供者缺失时返回 0。 */
    private int defaultChainDepth(NodeExecutionCommand command) {
        NodeDefinitionProvider p = command.nodeDefinitionProvider();
        return p != null ? p.resolve(command.token().currentNodeKey()).defaultChainDepth() : 0;
    }

    /** 命令级子流程配置，来自不可变编译定义或兼容构造器。 */
    private record SubProcessConfiguration(String subProcessStartNodeKey, SubProcessNodeConfig instanceConfig) {
    }
}
