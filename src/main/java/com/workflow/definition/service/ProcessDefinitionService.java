/** 模块说明：实现流程定义部署、注册与查询服务。 */
package com.workflow.definition.service;

import com.workflow.api.dto.DeployProcessDefinitionRequest;
import com.workflow.api.dto.ProcessDefinitionView;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.function.LongSupplier;

/**
 * Service for process definition management.
 */
public class ProcessDefinitionService {
    private static final Logger log = LoggerFactory.getLogger(ProcessDefinitionService.class);
    private final ProcessDefinitionRepository repository;
    private final ProcessDefinitionRegistry registry;
    private final JsonDefinitionCompiler compiler;
    private final LongSupplier idGenerator;
    private final ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
    /** 定义列表快照缓存：deploy/delete 已主动失效缓存，60 秒 TTL 避免控制台切页反复回源。 */
    private final Cache<String, List<ProcessDefinitionView>> listCache = Caffeine.newBuilder()
            .maximumSize(1)
            .expireAfterWrite(Duration.ofSeconds(60))
            .build();

    public ProcessDefinitionService(
            ProcessDefinitionRepository repository,
            ProcessDefinitionRegistry registry,
            JsonDefinitionCompiler compiler,
            LongSupplier idGenerator) {
        if (repository == null) {
            throw new IllegalArgumentException("repository is required");
        }
        if (registry == null) {
            throw new IllegalArgumentException("registry is required");
        }
        if (compiler == null) {
            throw new IllegalArgumentException("compiler is required");
        }
        if (idGenerator == null) {
            throw new IllegalArgumentException("idGenerator is required");
        }
        this.repository = repository;
        this.registry = registry;
        this.compiler = compiler;
        this.idGenerator = idGenerator;
    }

    /** 方法说明：发布流程定义。编译 JSON、持久化 DB、并注册至 Kernel 注册中心。 */
    public ProcessDefinitionView deploy(DeployProcessDefinitionRequest request) {
        long id = idGenerator.getAsLong();
        LocalDateTime now = LocalDateTime.now();

        // 数据库 ID/version 是流程身份事实来源，先归一化 DSL 后再编译、持久化和注册。
        PersistedDefinition persisted = persistWithRetry(request, id, now);
        // 以落库行 id 为准返回：并发部署下 ON DUPLICATE 可能复用旧行，响应 id 必须与注册中心一致，
        // 否则调用方按响应 id 启动实例会命中“编译制品未注册”而失败。
        long storedId = repository.findByKeyAndVersion(request.keyName(), persisted.version())
                .map(ProcessDefinitionEntity::getId)
                .orElse(id);
        registry.register(persisted.compiled());
        listCache.invalidateAll();
        log.info("流程定义部署完成 keyName={} version={} id={} nodeCount={}",
                request.keyName(), persisted.version(), storedId, persisted.compiled().graph().nodes().size());

        return new ProcessDefinitionView(
                storedId,
                request.keyName(),
                request.name(),
                persisted.version(),
                persisted.compiled().startNodeKey(),
                persisted.compiled().graph().nodes().size(),
                persisted.definitionJson(),
                1,
                now);
    }

    /** 方法说明：按唯一键约束重试持久化流程定义，冲突时递增版本号，最多重试 3 次。 */
    private PersistedDefinition persistWithRetry(DeployProcessDefinitionRequest request, long id, LocalDateTime now) {
        int attempts = 0;
        int version = repository.getNextVersion(request.keyName());
        while (true) {
            String definitionJson = normalizeIdentity(request.definitionJson(), id, version);
            CompiledDefinition compiled = compiler.compileArtifacts(definitionJson);
            ProcessDefinitionEntity entity = new ProcessDefinitionEntity(
                    id,
                    request.keyName(),
                    request.name(),
                    version,
                    compiled.startNodeKey(),
                    compiled.graph().nodes().size(),
                    definitionJson,
                    1,
                    now,
                    now);
            try {
                repository.save(entity);
                return new PersistedDefinition(version, definitionJson, compiled);
            } catch (org.springframework.dao.DuplicateKeyException conflict) {
                attempts++;
                version = repository.getNextVersion(request.keyName());
                log.warn("流程定义并发部署冲突，重试递增版本 keyName={} attempts={}",
                        request.keyName(), attempts);
                if (attempts >= 3) {
                    throw new IllegalStateException(
                            "流程定义并发部署冲突，请稍后重试 keyName=" + request.keyName(), conflict);
                }
            }
        }
    }

    /** 方法说明：把 DSL 顶层流程身份改为数据库最终身份，保留节点和扩展字段。 */
    private String normalizeIdentity(String definitionJson, long processDefId, int version) {
        try {
            ObjectNode root = (ObjectNode) objectMapper.readTree(definitionJson);
            root.put("processDefId", processDefId);
            root.put("version", version);
            return objectMapper.writeValueAsString(root);
        } catch (Exception error) {
            throw new IllegalArgumentException("definitionJson must be a JSON object", error);
        }
    }

    /** 部署成功后同时保留规范化 JSON、版本和编译制品，保证三者身份一致。 */
    private record PersistedDefinition(int version, String definitionJson, CompiledDefinition compiled) {
    }

    /** 方法说明：查询所有已部署的流程定义列表（TTL 快照缓存，部署/删除时失效）。
     * 用 Caffeine.get(key, loader) 原子加载：并发未命中时同 key 只有一个线程回源，
     * 避免缓存击穿（历史实测 32 并发冷启动时每线程都全量回源，P95 达 3.3s）。 */
    public List<ProcessDefinitionView> listAll() {
        // 列表只读取元数据列（完全不拉取也不解析 definitionJson）：消除大字段网络传输与逐条 readTree 开销；
        // 编辑器与运行图按需通过 GET /definitions/{id} 拉取完整 definitionJson。
        return listCache.get("all", ignored -> repository.findAllSummaries().stream()
                .map(this::toSummary)
                .toList());
    }

    /** 方法说明：按编号查询流程定义详情。 */
    public ProcessDefinitionView getById(Long id) {
        ProcessDefinitionEntity entity = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found for id=" + id));
        return toView(entity);
    }

    /** 方法说明：软删除流程定义版本并从内存注册表移除，历史实例不受影响。 */
    public void delete(Long id) {
        ProcessDefinitionEntity entity = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found for id=" + id));
        if (!repository.disable(id)) {
            throw new IllegalStateException("Process definition is already disabled for id=" + id);
        }
        registry.unregister(entity.getId(), entity.getVersion());
        listCache.invalidateAll();
        log.info("流程定义已停用 id={} keyName={} version={}", id, entity.getKeyName(), entity.getVersion());
    }

    /** 列表用摘要元信息。 */
    private record DefinitionSummaryMeta(String startNodeKey, int nodeCount) {
    }

    /** 方法说明：优先直接读取数据库冗余摘要列（零 JSON 解析）；仅历史未回填或内存测试缺省时回退解析 JSON。 */
    private DefinitionSummaryMeta resolveMeta(ProcessDefinitionEntity entity) {
        if (entity.getStartNodeKey() != null && entity.getNodeCount() != null) {
            return new DefinitionSummaryMeta(entity.getStartNodeKey(), entity.getNodeCount());
        }
        String startNodeKey = entity.getStartNodeKey() != null ? entity.getStartNodeKey() : "start";
        int nodeCount = entity.getNodeCount() != null ? entity.getNodeCount() : 0;
        String rawJson = entity.getDefinitionJson();
        if (rawJson != null && !rawJson.isBlank()) {
            try {
                var root = objectMapper.readTree(rawJson);
                if (entity.getStartNodeKey() == null) {
                    var startNode = root.path("startNodeKey");
                    if (!startNode.isMissingNode() && startNode.isTextual()) {
                        startNodeKey = startNode.asString();
                    }
                }
                if (entity.getNodeCount() == null) {
                    var nodes = root.path("nodes");
                    if (nodes.isArray()) {
                        nodeCount = nodes.size();
                    }
                }
            } catch (Exception ignored) {
                // JSON 异常按默认元数据返回，列表接口不因此失败
            }
        }
        return new DefinitionSummaryMeta(startNodeKey, nodeCount);
    }

    /** 方法说明：列表用轻量视图——直接消费摘要列构造，不携带也不解析 definitionJson。 */
    private ProcessDefinitionView toSummary(ProcessDefinitionEntity entity) {
        DefinitionSummaryMeta meta = resolveMeta(entity);
        return new ProcessDefinitionView(
                entity.getId(),
                entity.getKeyName(),
                entity.getName(),
                entity.getVersion(),
                meta.startNodeKey(),
                meta.nodeCount(),
                null,
                entity.getStatus(),
                entity.getCreatedAt());
    }

    private ProcessDefinitionView toView(ProcessDefinitionEntity entity) {
        DefinitionSummaryMeta meta = resolveMeta(entity);
        return new ProcessDefinitionView(
                entity.getId(),
                entity.getKeyName(),
                entity.getName(),
                entity.getVersion(),
                meta.startNodeKey(),
                meta.nodeCount(),
                entity.getDefinitionJson(),
                entity.getStatus(),
                entity.getCreatedAt());
    }
}
