/** 模块说明：实现基于 Caffeine 的流程定义注册中心，LRU 容量 + TTL 兜底淘汰。 */
package com.workflow.definition.registry;

import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.runtime.node.NodeDefinitionProvider;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.time.Duration;
import java.util.Optional;

/**
 * Caffeine 本地缓存注册中心。
 *
 * 设计说明：
 * - 编译制品不可变，注册后仅按容量和 TTL 淘汰，命中率优先。
 * - 容量上限防御大量定义部署导致的内存膨胀；TTL 仅作为长期不访问的兜底回收。
 * - 淘汰只影响性能（find 未命中时由 fallbackLoader 从 DB 读取并重新编译注册），不影响正确性。
 */
public class InMemoryProcessDefinitionRegistry implements ProcessDefinitionRegistry {
    private final Cache<String, CompiledDefinition> definitions;
    private final JsonDefinitionCompiler compiler;
    /** 缓存未命中时的 DB 兜底加载器：淘汰/启动顺序问题导致注册缺失时自动恢复。 */
    private volatile DefinitionFallbackLoader fallbackLoader;
    /** 编译失败负缓存：旧 DSL/坏定义的兜底加载失败只重试一次，5 分钟内直接判空，
     * 避免列表接口/路由查表每次触发全量重编译（曾实测 1900 条旧定义列表 16 秒）。 */
    private final Cache<String, Boolean> failedLoads =
            Caffeine.newBuilder()
                    .maximumSize(50_000)
                    .expireAfterWrite(Duration.ofMinutes(5))
                    .build();

    /** 方法说明：初始化默认注册中心（5 万条容量，1 小时 TTL 兜底）。 */
    public InMemoryProcessDefinitionRegistry() {
        this(new JsonDefinitionCompiler(), 50_000, Duration.ofHours(1));
    }

    /** 方法说明：注入自定义编译器初始化注册中心。 */
    public InMemoryProcessDefinitionRegistry(JsonDefinitionCompiler compiler) {
        this(compiler, 50_000, Duration.ofHours(1));
    }

    /** 方法说明：显式指定容量与 TTL 的注册中心，供测试与生产调优。 */
    public InMemoryProcessDefinitionRegistry(JsonDefinitionCompiler compiler, int maxEntries, Duration ttl) {
        if (compiler == null) {
            throw new IllegalArgumentException("compiler is required");
        }
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive");
        }
        this.compiler = compiler;
        this.definitions = Caffeine.newBuilder()
                .maximumSize(maxEntries)
                .expireAfterWrite(ttl)
                .build();
    }

    /** 方法说明：绑定定义持久化兜底加载器；绑定后缓存淘汰/启动顺序问题可自动从 DB 恢复。 */
    public void setFallbackLoader(DefinitionFallbackLoader fallbackLoader) {
        this.fallbackLoader = fallbackLoader;
    }

    /** 方法说明：注册已编译的流程定义制品，按定义 ID 与版本缓存。 */
    @Override
    public void register(CompiledDefinition compiledDefinition) {
        if (compiledDefinition == null || compiledDefinition.graph() == null) {
            throw new IllegalArgumentException("compiledDefinition and graph are required");
        }
        String key = key(compiledDefinition.graph().processDefId(), compiledDefinition.graph().version());
        definitions.put(key, compiledDefinition);
    }

    @Override
    /** 方法说明：从注册表移除指定版本，防止删除后继续发起新实例。 */
    public void unregister(Long processDefId, int version) {
        if (processDefId != null) {
            definitions.invalidate(key(processDefId, version));
        }
    }

    /** 方法说明：编译 JSON 流程定义并注册，返回编译制品。 */
    @Override
    public CompiledDefinition registerJson(String json) {
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        register(compiled);
        return compiled;
    }

    /** 方法说明：按流程定义 ID 与版本查找编译制品，未命中时通过兜底加载器恢复并记录失败负缓存。 */
    @Override
    public Optional<CompiledDefinition> find(Long processDefId, int version) {
        if (processDefId == null) {
            return Optional.empty();
        }
        CompiledDefinition definition = definitions.getIfPresent(key(processDefId, version));
        if (definition != null) {
            return Optional.of(definition);
        }
        // 缓存未命中（TTL/容量淘汰、启动顺序等）时从持久化定义恢复编译制品，
        // 保证"淘汰只影响性能"的语义：历史实例绑定的版本永远可恢复执行。
        String cacheKey = key(processDefId, version);
        // 负缓存命中：编译失败的历史定义不再重复兜底编译（避免列表接口被迫全量重试）
        if (failedLoads.getIfPresent(cacheKey) != null) {
            return Optional.empty();
        }
        DefinitionFallbackLoader loader = fallbackLoader;
        if (loader != null) {
            try {
                CompiledDefinition recovered = loader.load(processDefId, version);
                if (recovered != null) {
                    failedLoads.invalidate(cacheKey);
                    register(recovered);
                    return Optional.of(recovered);
                }
            } catch (RuntimeException recoveryError) {
                // 失败记负缓存：下次 find 直接判空，不重复走兜底编译（旧 DSL 等不可恢复定义）
                failedLoads.put(cacheKey, Boolean.TRUE);
                org.slf4j.LoggerFactory.getLogger(InMemoryProcessDefinitionRegistry.class)
                        .warn("流程定义缓存兜底加载失败（已记负缓存 5 分钟） processDefId={} version={} error={}",
                                processDefId, version, recoveryError.getMessage());
            }
        }
        // 定义版本是运行时语义的一部分，不能用同一 processDefId 的其他版本兜底。
        // 否则实例声明 version=2 却实际执行 version=1，会造成节点、变量条件和跳转表串版本。
        return Optional.empty();
    }

    /** 方法说明：获取指定版本的起始节点 Key，定义不存在或未配置时抛出异常。 */
    @Override
    public String getStartNodeKey(Long processDefId, int version) {
        return find(processDefId, version)
                .map(CompiledDefinition::startNodeKey)
                .filter(key -> key != null && !key.isBlank())
                .orElseThrow(() -> new IllegalArgumentException("No compiled definition found for processDefId=" + processDefId + ", version=" + version));
    }

    /** 方法说明：基于已编译定义提供节点定义查询器，定义或节点缺失时抛出异常。 */
    @Override
    public NodeDefinitionProvider getNodeDefinitionProvider(Long processDefId, int version) {
        CompiledDefinition compiled = find(processDefId, version)
                .orElseThrow(() -> new IllegalArgumentException("No compiled definition found for processDefId=" + processDefId + ", version=" + version));
        return nodeDefKey -> compiled.graph().node(nodeDefKey)
                .orElseThrow(() -> new IllegalArgumentException("Node definition not found: " + nodeDefKey));
    }

    /** 方法说明：拼接流程定义 ID 与版本的缓存键。 */
    private String key(Long processDefId, int version) {
        return processDefId + ":" + version;
    }
}