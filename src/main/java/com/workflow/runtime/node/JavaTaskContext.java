/** 模块说明：封装传入业务级 JavaTaskHandler 的只读执行上下文。 */
package com.workflow.runtime.node;

import com.workflow.common.enums.NodeType;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 业务级 Java 自动节点执行上下文（只读快照）。
 *
 * <p>隔离底层 {@link NodeExecutionCommand}、{@code NodeState} 与 {@code ChangeSet} 细节，
 * 让业务侧只关注实例上下文、租户边界、当前流程变量与节点静态参数。</p>
 */
public record JavaTaskContext(
        long instanceId,
        long tokenId,
        long nodeId,
        String nodeDefKey,
        NodeType nodeType,
        String tenantId,
        Long processDefId,
        int definitionVersion,
        Map<String, Object> variables,
        Map<String, Object> params) {

    /** 方法说明：防御性包装变量与参数映射，防止处理器意外修改共享集合。 */
    public JavaTaskContext {
        if (nodeDefKey == null || nodeDefKey.isBlank()) {
            throw new IllegalArgumentException("nodeDefKey is required");
        }
        if (nodeType == null) {
            throw new IllegalArgumentException("nodeType is required");
        }
        tenantId = (tenantId == null || tenantId.isBlank()) ? "legacy" : tenantId;
        variables = variables == null || variables.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(variables));
        params = params == null || params.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(params));
    }

    /** 方法说明：按 key 读取流程变量，不存在返回 null。 */
    public Object variable(String key) {
        return key == null ? null : variables.get(key);
    }

    /** 方法说明：按 key 读取节点静态参数，不存在返回 null。 */
    public Object param(String key) {
        return key == null ? null : params.get(key);
    }
}
