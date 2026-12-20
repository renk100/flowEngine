/** 模块说明：按编译制品作用域组装 NodeExecutor 路由的定义级调度器。 */
package com.workflow.runtime.node;

import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumMap;
import java.util.Map;

/**
 * 按编译制品作用域组装 NodeExecutor 路由的定义级调度器。
 *
 * <p>路由表按 NodeType 只组装一次。定义级网关、子流程和多实例配置不保存在 Router 中，
 * 而是由共享 NodeExecutor 在执行时从 NodeExecutionCommand.compiledDefinition 读取。</p>
 *
 * <p>审批、起始、终止、网关、子流程、多实例和自动节点都由共享 NodeExecutor 处理；
 * 编译制品不可变且已随命令传递，不增加数据库查询或跨版本共享可变状态。</p>
 */
public class DefinitionScopedNodeExecutorRouter implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(DefinitionScopedNodeExecutorRouter.class);

    private final NodeExecutor approvalExecutor;
    private final NodeExecutor startExecutor;
    private final NodeExecutor endExecutor;
    private final NodeExecutor automaticExecutor;
    private final NodeExecutor fallbackExecutor;
    private final Map<NodeType, NodeExecutor> executorsByType;

    /** 方法说明：构造不含自动节点执行器的定义级路由器，自动节点类型默认走 fail-closed 桩。 */
    public DefinitionScopedNodeExecutorRouter(
            NodeExecutor approvalExecutor, NodeExecutor startExecutor,
            NodeExecutor endExecutor, NodeExecutor fallbackExecutor) {
        this.approvalExecutor = approvalExecutor;
        this.startExecutor = startExecutor;
        this.endExecutor = endExecutor;
        this.fallbackExecutor = fallbackExecutor != null ? fallbackExecutor : approvalExecutor;
        this.automaticExecutor = null;
        this.executorsByType = buildExecutorMap();
    }

    /** 方法说明：构造包含自动节点执行器的定义级路由器，按节点类型共享执行器实例。 */
    public DefinitionScopedNodeExecutorRouter(
            NodeExecutor approvalExecutor, NodeExecutor startExecutor,
            NodeExecutor endExecutor, NodeExecutor fallbackExecutor,
            NodeExecutor automaticExecutor) {
        this.approvalExecutor = approvalExecutor;
        this.startExecutor = startExecutor;
        this.endExecutor = endExecutor;
        this.fallbackExecutor = fallbackExecutor != null ? fallbackExecutor : approvalExecutor;
        this.automaticExecutor = automaticExecutor;
        this.executorsByType = buildExecutorMap();
    }


    /** 方法说明：按当前节点类型把命令路由到共享 NodeExecutor 执行。
     *  核心逻辑：
     *  - 所有类型共用一份 NodeType→NodeExecutor 映射（共享实例），无定义级装配；
     *    定义级配置（网关 RouteTable、子流程/多实例字段）由被调用的共享执行器
     *    在执行时从 command.compiledDefinition() 现读，因此跨定义/版本安全。
     *  - 双回退：命令无编译制品、或当前节点不在编译图中 → 回退 fallbackExecutor（fail-closed
     *    场景或兼容直连测试），避免对不存在的节点硬路由。 */
    @Override
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        // ① 无编译制品即无定义上下文，无法判断节点类型，回退默认执行器
        CompiledDefinition definition = command.compiledDefinition();
        if (definition == null || definition.graph() == null || definition.graph().processDefId() == null) {
            log.debug("DefinitionScopedRouter 命令无编译制品，回退默认执行器");
            return fallbackExecutor.execute(command);
        }
        // ② 从编译图解析当前节点；节点不在图中（异常/旧数据）也回退
        ExecutionGraphNode node = definition.graph().node(command.token().currentNodeKey()).orElse(null);
        if (node == null) {
            log.debug("DefinitionScopedRouter 当前节点不在编译图中，回退默认执行器 nodeKey={} processDefId={} version={}",
                    command.token().currentNodeKey(), definition.graph().processDefId(), definition.graph().version());
            return fallbackExecutor.execute(command);
        }
        // ③ 按节点类型命中共享执行器（START/END/APPROVAL/网关/子流程/多实例/自动节点）
        NodeExecutor executor = executorsByType.getOrDefault(node.nodeType(), fallbackExecutor);
        log.debug("DefinitionScopedRouter 命中共享执行器 processDefId={} version={} nodeKey={} nodeType={}",
                definition.graph().processDefId(), definition.graph().version(), node.nodeDefKey(), node.nodeType());
        return executor.execute(command);
    }

    /** 方法说明：按节点类型建立一次共享映射，定义级数据由命令中的编译制品提供。
     *  核心逻辑：网关/子流程/多实例用共享实例（各自从命令现读配置），
     *  自动节点未注入时用 fail-closed 桩拒绝执行，杜绝误当排他网关静默推进。 */
    private Map<NodeType, NodeExecutor> buildExecutorMap() {
        EnumMap<NodeType, NodeExecutor> executors = new EnumMap<>(NodeType.class);
        executors.put(NodeType.START, startExecutor);
        executors.put(NodeType.END, endExecutor);
        executors.put(NodeType.APPROVAL, approvalExecutor);
        NodeExecutor gatewayExecutor = new GatewayNodeExecutor();
        executors.put(NodeType.EXCLUSIVE_GATEWAY, gatewayExecutor);
        executors.put(NodeType.INCLUSIVE_GATEWAY, gatewayExecutor);
        executors.put(NodeType.PARALLEL_GATEWAY, gatewayExecutor);
        executors.put(NodeType.JOIN_GATEWAY, gatewayExecutor);
        executors.put(NodeType.SUBPROCESS, new SubProcessNodeExecutor());
        executors.put(NodeType.MULTI_INSTANCE, new MultiInstanceNodeExecutor());
        NodeExecutor automatic = automaticExecutor == null ? FAIL_CLOSED_AUTOMATIC : automaticExecutor;
        executors.put(NodeType.SERVICE_TASK, automatic);
        executors.put(NodeType.SCRIPT, automatic);
        executors.put(NodeType.TIMER, automatic);
        return Map.copyOf(executors);
    }

    private static final NodeExecutor FAIL_CLOSED_AUTOMATIC = command -> {
        throw new IllegalStateException("No automatic executor configured for automatic node="
                + command.token().currentNodeKey());
    };
}
