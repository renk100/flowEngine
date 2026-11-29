/** 模块说明：路由策略注册表/解析器——按节点类型或自定义策略名解析到 RouteStrategy 实现。 */
package com.workflow.runtime.route;

import com.workflow.common.enums.NodeType;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 路由策略注册表。统一入口：把一个节点（由其 {@link NodeType} 或显式策略名）解析到对应的
 * {@link RouteStrategy}，NodeExecutor 据此决策流向。
 *
 * <p>两层解析：</p>
 * <ul>
 *   <li><strong>by name</strong>：按定义级策略名（如 JSON 的 {@code strategy:"myBossRule"}）
 *       从注册表查询——用于自定义路由逻辑（后端实现 {@link RouteStrategy} 并注册）。</li>
 *   <li><strong>by nodeType</strong>：未指定自定义名时按节点类型回退到内置策略
 *       （START→start、PARALLEL_GATEWAY→parallel、EXCLUSIVE_GATEWAY→exclusive、…）。</li>
 * </ul>
 *
 * <p>为什么集中注册而非 NodeExecutor 内 if/else：策略可插拔、可单测、可扩展，
 * 新增节点类型或自定义路由只需注册一个策略，不动内核与既有策略。</p>
 */
public class RouteStrategyResolver {

    /** 策略注册表：名 → 实现。用 ConcurrentHashMap 支持运行期注册，保证线程安全。 */
    private final Map<String, RouteStrategy> strategies = new ConcurrentHashMap<>();
    /** 默认策略：节点类型 → 内置策略（未指定自定义名时回退）。 */
    private final Map<NodeType, RouteStrategy> byNodeType = new ConcurrentHashMap<>();

    /** 方法说明：构建仅含内置默认策略的解析器（自定义注册表为空）。 */
    public RouteStrategyResolver() {
        this(Map.of());
    }

    /** 方法说明：注入自定义策略注册表，创建解析器（并装配全部内置默认策略）。 */
    public RouteStrategyResolver(Map<String, RouteStrategy> customStrategies) {
        registerBuiltins();
        (customStrategies == null ? Map.<String, RouteStrategy>of() : customStrategies)
                .forEach(this::register);
    }

    /** 方法说明：装配默认内置策略（节点类型 → 策略，同时注册到名表）。 */
    private void registerBuiltins() {
        register(NodeType.START, new StartRouteStrategy());
        register(NodeType.PARALLEL_GATEWAY, new ParallelRouteStrategy());
        register(NodeType.EXCLUSIVE_GATEWAY, new ExclusiveRouteStrategy());
        register(NodeType.INCLUSIVE_GATEWAY, new InclusiveRouteStrategy());
        register(NodeType.JOIN_GATEWAY, new JoinRouteStrategy());
    }

    /** 方法说明：把某策略注册为某个节点类型的默认策略（并按其名登记，便于按名引用）。 */
    public void register(NodeType nodeType, RouteStrategy strategy) {
        if (nodeType == null || strategy == null) {
            throw new IllegalArgumentException("nodeType and strategy are required");
        }
        byNodeType.put(nodeType, strategy);
        if (strategy instanceof NamedRouteStrategy named) {
            strategies.put(named.name(), strategy);
        }
    }

    /** 方法说明：按<strong>策略名</strong>注册自定义策略（供定义级 strategy 字段引用）。 */
    public void register(String name, RouteStrategy strategy) {
        if (name == null || name.isBlank() || strategy == null) {
            throw new IllegalArgumentException("name and strategy are required");
        }
        strategies.put(name, strategy);
    }

    /**
     * 方法说明：按<strong>策略名</strong>解析（定义级 strategy 字段）。
     * 优先查注册表（自定义或内置名），命中返回；未命中返回 null（调用方决定兜底）。
     */
    public RouteStrategy byName(String strategyName) {
        return strategyName == null || strategyName.isBlank() ? null : strategies.get(strategyName);
    }

    /** 方法说明：按<strong>节点类型</strong>解析默认策略（无自定义名时的兜底）。 */
    public RouteStrategy byNodeType(NodeType nodeType) {
        return nodeType == null ? null : byNodeType.get(nodeType);
    }

    /** 标记策略带名字（内置策略实现此接口，便于按名反查）。 */
    public interface NamedRouteStrategy {
        /** 方法说明：返回策略名。 */
        String name();
    }
}
