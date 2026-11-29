/** 模块说明：执行受控的 SERVICE_TASK、SCRIPT、TIMER 节点，不再误用网关运行时。 */
package com.workflow.runtime.node;

import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.ExecutionGraphNode;

import java.util.Map;

/**
 * 自动节点执行器。
 *
 * 处理器按 nodeDefKey 显式注册，缺少注册时 fail-closed。这样服务任务、脚本和定时器
 * 不会被当成普通 Exclusive Gateway 静默推进；生产部署必须为每个副作用节点提供
 * 幂等、超时、重试和补偿边界明确的处理器。
 */
public class AutomaticNodeExecutor implements NodeExecutor {
    private final Map<String, AutomaticNodeHandler> handlers;

    /** 方法说明：注入定义级自动节点处理器白名单。 */
    public AutomaticNodeExecutor(Map<String, AutomaticNodeHandler> handlers) {
        this.handlers = Map.copyOf(handlers == null ? Map.of() : handlers);
    }

    @Override
    /** 方法说明：按节点 key 执行受控副作用，未注册处理器直接拒绝。
     *  核心逻辑：
     *  - SERVICE_TASK/SCRIPT/TIMER 是"有副作用的自动节点"（调外部服务/写数据/定时触发），
     *    不能像网关那样静默推进，必须由显式注册的幂等处理器执行。
     *  - 三重 fail-closed：节点类型不合法拒绝；处理器未注册拒绝；处理器返回空结果拒绝。
     *  - 处理器按 nodeDefKey 注册，保证副作用有明确幂等/超时/重试/补偿边界。 */
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        // ① 从编译制品解析当前节点类型，确认是自动节点（SERVICE_TASK/SCRIPT/TIMER）
        ExecutionGraphNode node = command.compiledDefinition() == null ? null
                : command.compiledDefinition().graph().node(command.token().currentNodeKey()).orElse(null);
        NodeType type = node == null ? null : node.nodeType();
        if (type != NodeType.SERVICE_TASK && type != NodeType.SCRIPT && type != NodeType.TIMER) {
            throw new IllegalArgumentException("AutomaticNodeExecutor received unsupported node type=" + type);
        }
        // ② 查处理器白名单：按 nodeDefKey 找注册的副作用执行器
        AutomaticNodeHandler handler = handlers.get(command.token().currentNodeKey());
        if (handler == null) {
            throw new IllegalStateException("No idempotent handler registered for automatic node="
                    + command.token().currentNodeKey() + " type=" + type);
        }
        // ③ 执行处理器：它负责真正副作用 + 产出可持久化 ChangeSet（+ 可能的流转信号）
        NodeExecutionResult result = handler.execute(command);
        if (result == null || result.changeSet() == null) {
            throw new IllegalStateException("Automatic node handler returned no durable result node="
                    + command.token().currentNodeKey());
        }
        return result;
    }
}
