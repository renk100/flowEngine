/** 模块说明：定义流程定义注册中心接口。 */
package com.workflow.definition.registry;

import com.workflow.definition.model.CompiledDefinition;
import com.workflow.runtime.node.NodeDefinitionProvider;

import java.util.Optional;

/**
 * Registry for compiled workflow definitions.
 */
public interface ProcessDefinitionRegistry {

    /** 方法说明：注册编译后的流程定义制品。 */
    void register(CompiledDefinition compiledDefinition);

    /** 方法说明：移除未再允许新实例使用的流程定义版本，历史实例仍由其版本事实恢复。 */
    default void unregister(Long processDefId, int version) {
        // 兼容只读注册中心；可选实现负责移除内存编译制品。
    }

    /** 方法说明：解析并注册 JSON 格式流程定义。 */
    CompiledDefinition registerJson(String json);

    /** 方法说明：按流程定义编号和版本号查询编译后的流程定义。 */
    Optional<CompiledDefinition> find(Long processDefId, int version);

    /** 方法说明：获取指定流程定义和版本的起始节点 Key。 */
    String getStartNodeKey(Long processDefId, int version);

    /** 方法说明：获取指定流程定义上下文的节点定义提供者。 */
    NodeDefinitionProvider getNodeDefinitionProvider(Long processDefId, int version);
}
