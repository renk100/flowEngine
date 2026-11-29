/** 模块说明：定义注册中心缓存未命中时的持久化兜底加载器。 */
package com.workflow.definition.registry;

import com.workflow.definition.model.CompiledDefinition;

/**
 * 注册中心兜底加载器：缓存未命中（TTL/容量淘汰、启动顺序等）时按 (processDefId, version)
 * 从持久化定义读取并编译恢复，保证历史实例绑定的定义版本永远可执行。
 */
@FunctionalInterface
public interface DefinitionFallbackLoader {

    /** 方法说明：按定义 ID 与版本加载编译制品，不存在时返回 null。 */
    CompiledDefinition load(Long processDefId, int version);
}