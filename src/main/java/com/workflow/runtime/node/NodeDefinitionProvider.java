/** 模块说明：定义 Node Executor 读取编译后节点定义的接口。 */
package com.workflow.runtime.node;

import com.workflow.definition.model.ExecutionGraphNode;

/**
 * “按节点 key 查编译后节点定义”的函数式接口
 * <p>
 * 依赖说明：
 * - 只依赖 definition/model 的不可变节点定义。
 * - 避免 Node Executor 反向依赖 Worker 包中的解析器实现。
 */
@FunctionalInterface
public interface NodeDefinitionProvider {

    /** 方法说明：按节点定义 key 读取编译后的节点元数据。 */
    ExecutionGraphNode resolve(String nodeDefKey);
}
