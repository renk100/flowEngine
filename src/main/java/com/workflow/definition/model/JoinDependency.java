/** 模块说明：定义编译期生成的 Join 依赖集合。 */
package com.workflow.definition.model;

import java.util.Map;
import java.util.Set;
import com.workflow.runtime.model.ForkGroupInfo;
import java.util.stream.Collectors;


/**
 * Precomputed join dependencies.
 */
public record JoinDependency(
        String targetNodeKey,
        int requiredCount,
        Map<String, Set<String>> dependencies,
        ForkGroupInfo.JoinMode joinMode) {

    /** 方法说明：创建无依赖集合、默认 WAIT_ALL 模式的 Join 依赖。 */
    public JoinDependency(String targetNodeKey, int requiredCount) {
        this(targetNodeKey, requiredCount, Map.of(), ForkGroupInfo.JoinMode.WAIT_ALL);
    }

    /** 方法说明：创建指定等待模式的空依赖集合 Join 依赖。 */
    public JoinDependency(String targetNodeKey, int requiredCount,
                          ForkGroupInfo.JoinMode joinMode) {
        this(targetNodeKey, requiredCount, Map.of(), joinMode);
    }

    /** 方法说明：仅凭依赖集合创建 Join 依赖，默认目标为空且 WAIT_ALL 模式。 */
    public JoinDependency(Map<String, Set<String>> dependencies) {
        this(null, 0, dependencies, ForkGroupInfo.JoinMode.WAIT_ALL);
    }

    /** 方法说明：深复制 Join 依赖，保证编译产物不可变。 */
    public JoinDependency {
        dependencies = dependencies == null ? Map.of() : dependencies.entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(
                        Map.Entry::getKey,
                        entry -> Set.copyOf(entry.getValue())));
        if (joinMode == null) {
            joinMode = ForkGroupInfo.JoinMode.WAIT_ALL;
        }
    }

    /** 方法说明：创建空 Join 依赖，用于尚无并行网关的流程定义。 */
    public static JoinDependency empty() {
        return new JoinDependency(null, 0, Map.of(), ForkGroupInfo.JoinMode.WAIT_ALL);
    }
}
