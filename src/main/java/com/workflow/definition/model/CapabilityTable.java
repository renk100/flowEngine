/** 模块说明：定义编译期节点能力表，避免运行时解释原始 JSON。 */
package com.workflow.definition.model;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;


/** 不可变节点能力索引，供 Workflow Kernel 做能力校验和路由。 */
public record CapabilityTable(Map<String, List<String>> capabilities) {
    /** 方法说明：复制能力映射及其列表，防止编译产物被篡改。 */
    public CapabilityTable {
        capabilities = capabilities == null ? Map.of() : capabilities.entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(
                        Map.Entry::getKey, entry -> List.copyOf(entry.getValue())));
    }

    /** 方法说明：读取节点能力列表，未命中返回空列表。 */
    public List<String> capabilitiesFor(String nodeKey) {
        return capabilities.getOrDefault(nodeKey, List.of());
    }

    /** 方法说明：创建空能力表。 */
    public static CapabilityTable empty() {
        return new CapabilityTable(Map.of());
    }
}
