/** 模块说明：实现流程定义部署、注册与查询服务。 */
package com.workflow.definition.service;

import com.workflow.api.dto.DeployProcessDefinitionRequest;
import com.workflow.api.dto.ProcessDefinitionView;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.tenant.TenantContext;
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
    /** 待刷盘变更缓存：删除校验叠加 WAL 已确认但尚未落库的实例启动变更，避免刷盘窗口误删。 */
    private volatile PendingChangeStore pendingChangeStore;
    /** 表单定义服务（可选注入）：部署时校验绑定表单已发布、锁定版本号并检测变量名冲突。 */
    private volatile com.workflow.form.FormDefinitionService formDefinitionService;
    /** 定义列表快照缓存：deploy/delete/status 已主动失效缓存，60 秒 TTL 避免控制台切页反复回源。 */
    private final Cache<String, List<ProcessDefinitionView>> listCache = Caffeine.newBuilder()
            .maximumSize(1)
            .expireAfterWrite(Duration.ofSeconds(60))
            .build();

    /** 方法说明：注入待落库缓存，供删除流程定义时校验尚未落库的实例启动变更。 */
    public void setPendingChangeStore(PendingChangeStore pendingChangeStore) {
        this.pendingChangeStore = pendingChangeStore;
    }

    /** 方法说明：注入表单定义服务（可选），部署时校验绑定表单版本与变量命名唯一性。 */
    public void setFormDefinitionService(com.workflow.form.FormDefinitionService formDefinitionService) {
        this.formDefinitionService = formDefinitionService;
    }

    /** 方法说明：注入仓库、注册中心、编译器与 ID 生成器，并校验依赖非空。 */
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
            // 每次重试都按最新版本号重写定义身份并重新编译，保证 JSON、版本与编译制品一致
            String definitionJson = normalizeIdentity(request.definitionJson(), id, version);
            CompiledDefinition compiled = compiler.compileArtifacts(definitionJson);
            if (compiled.formBinding().isBound() && formDefinitionService != null) {
                var boundForm = formDefinitionService.getByKey(
                        compiled.formBinding().startFormKey(), compiled.formBinding().startFormVersion());
                if (boundForm.status() != 1) {
                    throw new IllegalArgumentException(
                            "流程绑定的发起表单尚未发布: " + boundForm.formKey() + " v" + boundForm.version());
                }
                // 校验表单字段 key 不与自动节点 writes 或子流程回写变量重名
                java.util.Set<String> otherWriters = new java.util.LinkedHashSet<>();
                for (var node : compiled.graph().nodes().values()) {
                    if (node.automaticConfig() != null) {
                        otherWriters.addAll(node.automaticConfig().writes());
                    }
                    if (node.subProcessConfig() != null && node.subProcessConfig().writebackVariables() != null) {
                        otherWriters.addAll(node.subProcessConfig().writebackVariables());
                    }
                }
                for (var field : boundForm.schema().fields()) {
                    if (field.type() != com.workflow.form.FormFieldType.VARIABLE_VIEW && otherWriters.contains(field.key())) {
                        throw new IllegalArgumentException(
                                "表单字段与自动节点/子流程回写变量重名: " + field.key());
                    }
                }
                // 若未显式指定 startFormVersion，发布时自动锁定为当前最新已发布版本
                if (compiled.formBinding().startFormVersion() == null) {
                    definitionJson = pinStartFormVersion(definitionJson, boundForm.version());
                    compiled = compiler.compileArtifacts(definitionJson);
                }
            }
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
            entity.setTenantId(TenantContext.currentOrLegacy());
            try {
                repository.save(entity);
                return new PersistedDefinition(version, definitionJson, compiled);
            } catch (org.springframework.dao.DuplicateKeyException conflict) {
                // 并发部署撞唯一键时递增版本重试，超过 3 次直接失败由调用方稍后重试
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

    /** 方法说明：发布时将未显式指定版本的 startFormVersion 锁定到最新已发布表单版本。 */
    private String pinStartFormVersion(String definitionJson, int formVersion) {
        try {
            ObjectNode root = (ObjectNode) objectMapper.readTree(definitionJson);
            if (root.has("form") && root.get("form").isObject()) {
                ((ObjectNode) root.get("form")).put("startFormVersion", formVersion);
            } else {
                root.put("startFormVersion", formVersion);
            }
            return objectMapper.writeValueAsString(root);
        } catch (Exception error) {
            throw new IllegalArgumentException("无法锁定 startFormVersion", error);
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

    /** 方法说明：按编号查询流程定义详情（已删除/归档版本按不存在处理）。 */
    public ProcessDefinitionView getById(Long id) {
        ProcessDefinitionEntity entity = repository.findById(id)
                .filter(found -> found.getStatus() != 2)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found for id=" + id));
        return toView(entity);
    }

    /**
     * 方法说明：删除流程定义版本——仅允许删除从未创建过流程实例的版本。
     * <p>存在历史实例（含 WAL 已确认尚未刷盘的启动变更）时拒绝删除并提示；
     * 删除采用归档 status=2 保留版本号单调递增与审计追溯，同时从注册中心移除。</p>
     */
    public void delete(Long id) {
        ProcessDefinitionEntity entity = repository.findById(id)
                .filter(found -> found.getStatus() != 2)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found for id=" + id));
        long persistedInstances = repository.countInstances(id);
        boolean pendingStart = hasPendingInstanceStart(id);
        if (persistedInstances > 0 || pendingStart) {
            throw new IllegalStateException("该流程定义已创建过流程实例，不能删除；只能删除从未创建过流程实例的版本 "
                    + entity.getKeyName() + " v" + entity.getVersion());
        }
        if (!repository.archive(id)) {
            throw new IllegalStateException("流程定义删除失败，可能已被删除或状态已变化 id=" + id);
        }
        registry.unregister(entity.getId(), entity.getVersion());
        listCache.invalidateAll();
        log.info("流程定义已删除 id={} keyName={} version={}", id, entity.getKeyName(), entity.getVersion());
    }

    /**
     * 方法说明：切换流程定义启用状态（0=停用，1=启用）。
     * <p>停用后只禁止发起新实例，已有实例仍使用内存注册制品继续流转；重新启用恢复可发起。</p>
     */
    public ProcessDefinitionView updateStatus(Long id, int status) {
        if (status != 0 && status != 1) {
            throw new IllegalArgumentException("status must be 0 (disabled) or 1 (enabled)");
        }
        ProcessDefinitionEntity entity = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found for id=" + id));
        if (entity.getStatus() == 2) {
            throw new IllegalStateException("流程定义已删除，不能修改启用状态 id=" + id);
        }
        CompiledDefinition compiled = null;
        if (status == 1 && registry.find(id, entity.getVersion()).isEmpty()) {
            // 重新启用前先编译校验，避免把坏定义注册进运行时
            compiled = compiler.compileArtifacts(normalizeIdentity(
                    entity.getDefinitionJson(), entity.getId(), entity.getVersion()));
        }
        if (!repository.updateStatus(id, status)) {
            throw new IllegalStateException("流程定义启用状态更新失败 id=" + id);
        }
        if (compiled != null) {
            registry.register(compiled);
        }
        listCache.invalidateAll();
        log.info("流程定义启用状态已更新 id={} keyName={} version={} status={}",
                id, entity.getKeyName(), entity.getVersion(), status);
        return getById(id);
    }

    /** 方法说明：检查 WAL 已确认但尚未落库的变更中是否存在该定义的实例启动记录。 */
    private boolean hasPendingInstanceStart(Long processDefId) {
        PendingChangeStore store = pendingChangeStore;
        if (store == null || processDefId == null) {
            return false;
        }
        return store.snapshotAll().values().stream()
                .flatMap(List::stream)
                .map(changeSet -> changeSet.getInstanceStartChange())
                .filter(java.util.Objects::nonNull)
                .anyMatch(start -> java.util.Objects.equals(processDefId, start.processDefId()));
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
        // 摘要列缺失时回退解析 JSON，仅提取缺失的起始节点或节点数，解析异常保持默认值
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

    /** 方法说明：将持久化实体转换为携带完整定义 JSON 的流程定义视图。 */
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
