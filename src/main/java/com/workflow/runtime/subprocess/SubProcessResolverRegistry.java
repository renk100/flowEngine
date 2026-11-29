/** 模块说明：管理已注册的动态子流程解析器 SPI。 */
package com.workflow.runtime.subprocess;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 子流程解析器注册中心：节点通过 subProcessResolver 配置的 bean 名查找解析器。
 *
 * 概念说明：
 * - 静态解析（无 resolver）由 SubProcessCoordinator 直接使用节点 subProcessKeys；
 * - 动态解析按 bean 名查表，未注册的 bean 名在父流程持久化前抛错（解析失败即拒绝父命令，
 *   不会产生"父流程已挂起但子流程无法启动"的孤儿状态）。
 */
public class SubProcessResolverRegistry {
    private final Map<String, SubProcessResolver> resolvers = new ConcurrentHashMap<>();

    /** 方法说明：注册一个命名解析器，供流程定义按 bean 名引用。 */
    public void register(String name, SubProcessResolver resolver) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("resolver name is required");
        }
        if (resolver == null) {
            throw new IllegalArgumentException("resolver is required for " + name);
        }
        resolvers.put(name, resolver);
    }

    /** 方法说明：按 bean 名查找解析器，未注册返回 Optional.empty。 */
    public Optional<SubProcessResolver> find(String name) {
        return name == null || name.isBlank() ? Optional.empty() : Optional.ofNullable(resolvers.get(name));
    }

    /** 方法说明：返回全部已注册解析器名称，供配置诊断。 */
    public List<String> names() {
        return List.copyOf(resolvers.keySet());
    }
}