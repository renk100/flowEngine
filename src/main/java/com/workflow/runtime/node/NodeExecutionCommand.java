/** 模块说明：定义 Workflow Kernel 传入 Node Executor 的执行命令。 */
package com.workflow.runtime.node;

import com.workflow.api.dto.Command;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.state.NodeState;

import java.util.List;
import java.util.Map;

/**
 * Node Executor input frame.
 *
 * 概念说明：这是 Kernel 递给 NodeExecutor 的"信封"——节点执行的全部输入：
 * - token：Token（当前位置 / Scope / 定义绑定）。
 * - nodeState：该节点的内部任务位图（Task 状态，回答"任务咋样了"）。
 * - commands：命令批次（一次审批操作 = 一条 Command）。
 * - variables：变量帧（流程变量快照）。
 * - compiledDefinition：当前实例绑定的编译制品（JumpTable / JoinDependency / 分支表），
 *   用于网关按"这个实例对应的定义版本"路由，避免多版本串用。
 * - nodeDefinitionProvider：节点定义解析器（按定义版本作用域）。
 * 节点执行期间只看这个信封，不碰 DB、不碰其他节点。
 *
 * 依赖说明：
 * - `ExecutionToken` 提供 Token 位置、Scope 和定义绑定信息。
 * - `NodeState` 提供节点内部任务状态。
 * - `Command` 批次来自 Worker / Kernel 调度入口。
 * - `compiledDefinition` 可选，提供当前实例绑定的编译制品（JumpTable / JoinDependency / 分支表）。
 * - `nodeDefinitionProvider` 可选，提供当前实例绑定的节点定义解析器（按定义版本作用域）。
 */
public record NodeExecutionCommand(
        ExecutionToken token,
        NodeState nodeState,
        List<Command> commands,
        Map<String, Object> variables,
        CompiledDefinition compiledDefinition,
        NodeDefinitionProvider nodeDefinitionProvider,
        RuntimeExecutionOverrides overrides) {

    /** 兼容 6 参构造函数：无动态覆盖上下文（默认空覆盖）。 */
    public NodeExecutionCommand(
            ExecutionToken token,
            NodeState nodeState,
            List<Command> commands,
            Map<String, Object> variables,
            CompiledDefinition compiledDefinition,
            NodeDefinitionProvider nodeDefinitionProvider) {
        this(token, nodeState, commands, variables, compiledDefinition, nodeDefinitionProvider,
                RuntimeExecutionOverrides.empty());
    }

    /** 兼容构造函数：无编译制品和节点定义提供者（测试和旧调用使用）。 */
    public NodeExecutionCommand(
            ExecutionToken token,
            NodeState nodeState,
            List<Command> commands,
            Map<String, Object> variables) {
        this(token, nodeState, commands, variables, null, null, RuntimeExecutionOverrides.empty());
    }

    /** 方法说明：校验输入并复制批次和变量帧，避免节点执行期间外部修改。 */
    public NodeExecutionCommand {
        if (token == null) {
            throw new IllegalArgumentException("token is required");
        }
        if (nodeState == null) {
            throw new IllegalArgumentException("nodeState is required");
        }
        commands = List.copyOf(commands == null ? List.of() : commands);
        variables = Map.copyOf(variables == null ? Map.of() : variables);
        overrides = overrides == null ? RuntimeExecutionOverrides.empty() : overrides;
    }
}