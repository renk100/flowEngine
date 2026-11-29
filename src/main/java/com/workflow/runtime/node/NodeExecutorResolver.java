/** 模块说明：定义按当前节点命令选择 NodeExecutor 的扩展 SPI。 */
package com.workflow.runtime.node;

/**
 * 自定义节点执行器解析 SPI。
 *
 * <p>Kernel 在 dispatch 前先询问本接口：返回非 null 时直接使用该执行器，
 * 返回 null 时回退到 {@link DefinitionScopedNodeExecutorRouter} 的 NodeType 默认路由。</p>
 *
 * <p>为什么入参是 {@link NodeExecutionCommand} 而不是 nodeKey：
 * nodeKey 只在“某个流程定义的某个版本”内唯一，只看 key 无法区分不同定义或版本。
 * 自定义实现可以从 {@code command.compiledDefinition()} 读取节点类型和定义上下文，
 * 避免同名 key 串语义。</p>
 *
 * 依赖说明：
 * - 输入是 Kernel 即将 dispatch 的完整命令信封。
 * - 输出是负责该节点的 NodeExecutor，或 null 表示使用默认路由。
 */
@FunctionalInterface
public interface NodeExecutorResolver {

    /** 方法说明：按当前命令选择 NodeExecutor，找不到时返回 null 以回退默认路由。 */
    NodeExecutor resolve(NodeExecutionCommand command);
}
