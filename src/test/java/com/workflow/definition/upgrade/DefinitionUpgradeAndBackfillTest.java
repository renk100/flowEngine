/** 模块说明：验证 B5 版本差异对比、Dry-Run 预检、5 步变量回填、未收敛 Fork-Join 拒绝、job_key 幂等及 WAL 模拟宕机恢复。 */
package com.workflow.definition.upgrade;

import com.workflow.api.dto.DeployProcessDefinitionRequest;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.FormRevisionChange;
import com.workflow.common.VariableCodec;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.definition.service.ProcessDefinitionService;
import com.workflow.definition.upgrade.DefinitionUpgradeModels.UpgradeInstancesRequest;
import com.workflow.form.FormDataService;
import com.workflow.form.FormDefinitionService;
import com.workflow.form.FormFieldType;
import com.workflow.form.FormModels;
import com.workflow.form.FormSubmissionCoordinator;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.CurrentNodeEntity;
import com.workflow.persistence.entity.DefinitionUpgradeJobEntity;
import com.workflow.persistence.entity.ForkGroupEntity;
import com.workflow.persistence.entity.FormDataEntity;
import com.workflow.persistence.entity.FormDataHeadEntity;
import com.workflow.persistence.entity.FormDefinitionEntity;
import com.workflow.persistence.entity.JoinArrivalEntity;
import com.workflow.persistence.entity.NodeTransitionLogEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TrajectoryEdgeCountEntity;
import com.workflow.persistence.entity.TrajectorySummaryEntity;
import com.workflow.persistence.mapper.DefinitionUpgradeJobMapper;
import com.workflow.persistence.mapper.ForkGroupMapper;
import com.workflow.persistence.mapper.FormDataMapper;
import com.workflow.persistence.mapper.FormDefinitionMapper;
import com.workflow.persistence.mapper.JoinArrivalMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.recovery.RecoveryOrchestrator;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.tenant.TenantContext;
import com.workflow.wal.FileWalRepository;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefinitionUpgradeAndBackfillTest {
    private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();
    private final JsonDefinitionCompiler compiler = new JsonDefinitionCompiler();

    private AtomicLong ids;
    private StubProcessDefRepo defRepo;
    private InMemoryProcessDefinitionRegistry registry;
    private ProcessDefinitionService defService;
    private StubFormDefMapper formDefMapper;
    private StubFormDataMapper formDataMapper;
    private FormDefinitionService formDefService;
    private FormDataService formDataService;
    private FormSubmissionCoordinator formCoordinator;
    private StubUpgradeJobMapper jobMapper;
    private StubWorkflowInstanceMapper instanceMapper;
    private StubInstanceRepo instanceRepo;
    private StubTokenRepo tokenRepo;
    private L1ExecutionTokenCache tokenCache;
    private PendingChangeStore pendingChangeStore;
    private KernelCommandSubmitter submitter;
    private DefinitionVersionDiffService diffService;
    private DefinitionUpgradeService upgradeService;
    private StubForkGroupMapper forkGroupMapper;

    @BeforeEach
    void setUp() {
        ids = new AtomicLong(50_000L);
        defRepo = new StubProcessDefRepo();
        registry = new InMemoryProcessDefinitionRegistry();
        defService = new ProcessDefinitionService(defRepo, registry, compiler, ids::incrementAndGet);
        formDefMapper = new StubFormDefMapper();
        formDataMapper = new StubFormDataMapper();
        pendingChangeStore = new PendingChangeStore();
        formDefService = new FormDefinitionService(formDefMapper, ids::incrementAndGet, mapper);
        formDataService = new FormDataService(formDataMapper, pendingChangeStore, ids::incrementAndGet, mapper);
        formCoordinator = new FormSubmissionCoordinator(formDefService, formDataService);
        defService.setFormDefinitionService(formDefService);

        jobMapper = new StubUpgradeJobMapper();
        instanceMapper = new StubWorkflowInstanceMapper();
        instanceRepo = new StubInstanceRepo(instanceMapper);
        tokenRepo = new StubTokenRepo();
        tokenCache = new L1ExecutionTokenCache(1000);
        DefaultWorkflowKernel kernel = new DefaultWorkflowKernel(
                command -> new com.workflow.runtime.node.NodeExecutionResult(
                        new ChangeSet(), List.of()));
        submitter = new KernelCommandSubmitter(
                kernel, tokenRepo, tokenCache, null, null, pendingChangeStore, registry, instanceRepo);
        forkGroupMapper = new StubForkGroupMapper();

        diffService = new DefinitionVersionDiffService(defRepo, compiler);
        upgradeService = new DefinitionUpgradeService(
                jobMapper, instanceMapper, defRepo, registry, compiler, submitter,
                formDefService, formDataService, ids::incrementAndGet, mapper);
        upgradeService.setForkGroupMapper(forkGroupMapper);
        upgradeService.setPendingChangeStore(pendingChangeStore);
    }

    /** 方法说明：验证 v1→v2 差异分析、Dry-Run、5 步回填、幂等重入与 InstanceQueryService 重绑定覆盖。 */
    @Test
    void diffDryRunFiveStepBackfillAndIdempotencyWork() {
        try (TenantContext.Scope ignored = TenantContext.open("tenant-b5")) {
            // 表单 v1：包含 items, region（v1 流程未引用 region，因此不进热层变量）
            var f1 = formDefService.createDraft(new FormDefinitionService.UpsertFormRequest(
                    "exp_upg", "升级报销单", formV1(), "v1"), 88L);
            formDefService.publish(f1.id());
            // 表单 v2：新增 COMPUTED taxTotal、带默认值 defaultCurrency、无默认值 complianceCode
            var f2Draft = formDefService.createNextDraftVersion("exp_upg", 88L);
            formDefService.updateDraft(f2Draft.id(), new FormDefinitionService.UpsertFormRequest(
                    "exp_upg", "升级报销单v2", formV2(), "v2"));
            var f2 = formDefService.publish(f2Draft.id());

            var v1 = defService.deploy(new DeployProcessDefinitionRequest("upg_proc", "报销流程", dslV1()));
            var v2 = defService.deploy(new DeployProcessDefinitionRequest("upg_proc", "报销流程v2", dslV2(f2.version())));
            CompiledDefinition v1Compiled = compiler.compileArtifacts(v1.definitionJson());

            // 1. 差异报告
            var diff = diffService.diff(v1.id(), v2.id());
            assertTrue(diff.addedRootVariables().contains("region"));
            assertTrue(diff.addedRootVariables().contains("taxTotal"));
            assertTrue(diff.addedRootVariables().contains("complianceCode"));
            assertTrue(diff.addedRootVariables().contains("defaultCurrency"));
            assertTrue(diff.addedRootVariables().contains("costCenter"));
            assertTrue(diff.formBindingChanged());

            // 2. 启动 v1 实例：region="OVERSEAS" 只存于 form_data，不进入热层变量
            long instanceId = 60_001L;
            var stagedStart = formCoordinator.prepareStartSubmission("tenant-b5", instanceId, v1Compiled, Map.of(
                    "applicant", "张三",
                    "region", "OVERSEAS",
                    "items", List.of(Map.of("price", "100", "qty", 2))),
                    Map.of(), 88L);
            assertFalse(stagedStart.projectedVariables().containsKey("region"));
            assertTrue(stagedStart.ignoredVariableKeys().contains("region"));
            formDataMapper.batchCommitRevisions(List.of(stagedStart.revisionId()));
            formDataMapper.batchUpsertHeads(List.of(new FormDataHeadEntity(
                    instanceId, "tenant-b5", "exp_upg", 1, stagedStart.revisionId(), 1L)));

            ProcessInstanceEntity pe = new ProcessInstanceEntity(
                    instanceId, v1.id(), v1.version(), 0, 88L,
                    mapper.writeValueAsString(stagedStart.projectedVariables()),
                    LocalDateTime.now(), null);
            pe.setTenantId("tenant-b5");
            instanceMapper.insertInstance(pe);
            tokenRepo.save(instanceId, 1L, ExecutionToken.root(instanceId, "ap1", v1.id(), v1.version()));

            // 3. Dry-Run 预检：不改动任何版本绑定
            var dry = upgradeService.runUpgrade(v2.id(),
                    new UpgradeInstancesRequest(v1.id(), List.of(instanceId), true, "dry-1"), 88L);
            assertEquals("DRY_RUN_COMPLETED", dry.status());
            assertEquals(1, dry.succeededCount());
            assertEquals("COMPATIBLE", dry.results().getFirst().status());
            assertEquals(v1.id(), tokenRepo.findById(instanceId).orElseThrow().token().processDefId());

            // 4. 正式升级：执行 5 步回填 + Token 原子重绑定 + 审计
            var live = upgradeService.runUpgrade(v2.id(),
                    new UpgradeInstancesRequest(v1.id(), List.of(instanceId), false, "live-1"), 88L);
            assertEquals("COMPLETED", live.status());
            assertEquals(1, live.succeededCount());
            assertEquals("UPGRADED", live.results().getFirst().status());

            // 幂等重入同一 jobKey 直接返回既有结果
            var replay = upgradeService.runUpgrade(v2.id(),
                    new UpgradeInstancesRequest(v1.id(), List.of(instanceId), false, "live-1"), 88L);
            assertEquals(live.jobId(), replay.jobId());

            // 校验 Token 已重绑定到 v2
            ExecutionToken rebound = tokenRepo.findById(instanceId).orElseThrow().token();
            assertEquals(v2.id(), rebound.processDefId());
            assertEquals(v2.version(), rebound.definitionVersion());

            // 校验 ChangeSet 中的 5 步回填变量与 pendingBackfillVars
            ChangeSet upgradeCs = pendingChangeStore.get(instanceId).orElseThrow();
            assertEquals(v2.id(), upgradeCs.getDefinitionRebindChange().newProcessDefId());
            assertEquals(List.of("complianceCode"), upgradeCs.getDefinitionRebindChange().pendingBackfillVars());
            assertEquals("OVERSEAS", VariableCodec.decode(upgradeCs.getFormVarChanges().get("region").newValue()));
            assertEquals(0, new BigDecimal("20.00").compareTo(new BigDecimal(
                    String.valueOf(VariableCodec.decode(upgradeCs.getFormVarChanges().get("taxTotal").newValue())))));
            assertEquals("CNY", VariableCodec.decode(upgradeCs.getFormVarChanges().get("defaultCurrency").newValue()));
            assertEquals("CC-001", VariableCodec.decode(upgradeCs.getFormVarChanges().get("costCenter").newValue()));
            assertTrue(upgradeCs.getAuditEntries().stream().anyMatch(a -> "DEFINITION_UPGRADE".equals(a.action())));

            // 校验表单迁移新修订保留了所有旧字段（applicant/region/items）并新增 taxTotal/defaultCurrency
            long migratedRevId = upgradeCs.getFormRevisionChange().revisionId();
            Map<String, Object> migratedData = formDataService.loadRevisionData("tenant-b5", migratedRevId);
            assertEquals("张三", migratedData.get("applicant"));
            assertEquals("OVERSEAS", migratedData.get("region"));
            assertEquals("CNY", migratedData.get("defaultCurrency"));
            assertEquals(0, new BigDecimal("20.00").compareTo(new BigDecimal(String.valueOf(migratedData.get("taxTotal")))));

            // 校验 InstanceQueryService.queryDetail 立即叠加 v2 与 pendingBackfillVars（即便 DB 尚未刷盘）
            InstanceQueryService queryService = new InstanceQueryService(
                    tokenRepo, tokenCache, pendingChangeStore, instanceRepo);
            WorkflowInstanceView detail = queryService.queryDetail(instanceId).orElseThrow();
            assertEquals(v2.id(), detail.processDefId());
            assertEquals(v2.version(), detail.definitionVersion());
            assertEquals(List.of("complianceCode"), detail.pendingBackfillVars());
        }
    }

    /** 方法说明：未收敛 Fork-Join 且目标版本改变汇聚拓扑时必须拒绝升级并保留原版本。 */
    @Test
    void rejectsIncompatibleMidConvergenceForkJoinUpgrade() {
        try (TenantContext.Scope ignored = TenantContext.open("tenant-b5")) {
            var v1 = defService.deploy(new DeployProcessDefinitionRequest("fj_proc", "并行v1", forkJoinV1()));
            var v2 = defService.deploy(new DeployProcessDefinitionRequest("fj_proc", "并行v2", forkJoinV2()));

            long instanceId = 60_002L;
            ProcessInstanceEntity pe = new ProcessInstanceEntity(
                    instanceId, v1.id(), v1.version(), 0, 88L, "{}", LocalDateTime.now(), null);
            pe.setTenantId("tenant-b5");
            instanceMapper.insertInstance(pe);
            tokenRepo.save(instanceId, 1L, new ExecutionToken(
                    instanceId, null, List.of(60_003L), "fork", TokenState.WAITING, ScopeType.ROOT, 0, 0, v1.id(), v1.version()));
            tokenRepo.save(instanceId, 1L, new ExecutionToken(
                    60_003L, instanceId, List.of(), "branchA", TokenState.ACTIVE, ScopeType.ROOT, 0, 0, v1.id(), v1.version()));
            ForkGroupEntity fg = new ForkGroupEntity();
            fg.setForkTokenId(instanceId);
            fg.setInstanceId(instanceId);
            fg.setExpectedCount(2);
            fg.setDroppedCount(0);
            forkGroupMapper.rows.add(fg);

            var res = upgradeService.runUpgrade(v2.id(),
                    new UpgradeInstancesRequest(v1.id(), List.of(instanceId), false, "fj-upgrade"), 88L);
            assertEquals("PARTIAL", res.status());
            assertEquals(1, res.incompatibleCount());
            assertEquals("INCOMPATIBLE", res.results().getFirst().status());
            assertTrue(res.results().getFirst().reason().contains("汇聚"));
            assertEquals(v1.id(), tokenRepo.findById(instanceId).orElseThrow().token().processDefId());
        }
    }

    /** 方法说明：模拟写完 WAL 尚未刷入 MySQL 时宕机重启，验证重绑定、Token 快照与待补录清单经 RecoveryOrchestrator 完整恢复。 */
    @Test
    void walOnlyUpgradeSurvivesSimulatedCrashRecovery(@TempDir Path walDir) {
        try (TenantContext.Scope ignored = TenantContext.open("tenant-b5");
             FileWalRepository wal = new FileWalRepository(walDir, 64, 1, mapper, ids::incrementAndGet)) {
            long instanceId = 60_009L;
            ChangeSet cs = new ChangeSet();
            cs.setInstanceId(instanceId);
            cs.replaceTokenSnapshot(ExecutionToken.root(instanceId, "ap1", 2002L, 2));
            cs.setDefinitionRebindChange(new com.workflow.changeset.InstanceDefinitionRebindChange(
                    instanceId, 1001L, 1, 2002L, 2, List.of("complianceCode")));
            cs.setFormRevisionChange(new FormRevisionChange(instanceId, "tenant-b5", "exp_upg", 2, 7777L, 6666L));
            cs.addFormVariableChange(new com.workflow.changeset.FormVariableChange(
                    "region", null, VariableCodec.encode("OVERSEAS"), null));
            cs.getAuditEntries().add(new com.workflow.changeset.AuditEntry(
                    1L, null, 88L, "DEFINITION_UPGRADE", "v1->v2", true));
            cs.freeze();
            long lsn = wal.appendBatch(0, List.of(cs)).getFirst();

            // 模拟宕机重启：清空所有内存容器与 Token 仓库，仅通过 FileWalRepository + RecoveryOrchestrator 重建
            PendingChangeStore recoveredPending = new PendingChangeStore();
            StubTokenRepo recoveredTokens = new StubTokenRepo();
            StorageSink noopSink = new StorageSink() {
                @Override public void write(int shardKey, List<ChangeSet> batch) { }
                @Override public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) { }
                @Override public long lastCheckpoint(int shardKey) { return 0L; }
            };
            try (WriteBuffer wb = new WriteBuffer(noopSink, 100, recoveredPending)) {
                RecoveryOrchestrator orchestrator = new RecoveryOrchestrator(
                        wal, noopSink, wb, null, null, null, recoveredTokens);
                orchestrator.setPendingChangeStore(recoveredPending);
                orchestrator.recover();

                ExecutionToken recoveredToken = recoveredTokens.findById(instanceId).orElseThrow().token();
                assertEquals(2002L, recoveredToken.processDefId());
                assertEquals(2, recoveredToken.definitionVersion());

                ChangeSet replayed = recoveredPending.get(instanceId).orElseThrow();
                assertEquals(lsn, replayed.getLsn());
                assertEquals(2002L, replayed.getDefinitionRebindChange().newProcessDefId());
                assertEquals(List.of("complianceCode"), replayed.getDefinitionRebindChange().pendingBackfillVars());
                assertEquals(7777L, replayed.getFormRevisionChange().revisionId());
                assertEquals("OVERSEAS", VariableCodec.decode(replayed.getFormVarChanges().get("region").newValue()));
            }
        }
    }

    private static FormModels.FormSchema formV1() {
        return new FormModels.FormSchema(List.of(
                field("applicant", "申请人", FormFieldType.TEXT, null, null),
                field("region", "区域", FormFieldType.TEXT, null, null),
                subTableItems()));
    }

    private static FormModels.FormSchema formV2() {
        return new FormModels.FormSchema(List.of(
                field("applicant", "申请人", FormFieldType.TEXT, null, null),
                field("region", "区域", FormFieldType.TEXT, null, null),
                subTableItems(),
                field("taxTotal", "税额", FormFieldType.COMPUTED, null, "sum(items.price * items.qty) * 0.1"),
                field("defaultCurrency", "币种", FormFieldType.TEXT, "CNY", null),
                field("complianceCode", "合规码", FormFieldType.TEXT, null, null)));
    }

    private static FormModels.FormFieldDef field(String key, String label, FormFieldType type,
                                                 Object defaultValue, String expr) {
        return new FormModels.FormFieldDef(key, label, type, false, defaultValue, null,
                type == FormFieldType.COMPUTED ? 2 : null, List.of(), List.of(),
                null, null, null, expr, null, null, false);
    }

    private static FormModels.FormFieldDef subTableItems() {
        return new FormModels.FormFieldDef("items", "明细", FormFieldType.SUB_TABLE, false, null, null, null,
                List.of(),
                List.of(
                        new FormModels.FormSubColumnDef("price", "单价", FormFieldType.CURRENCY, true, 2, List.of(), null),
                        new FormModels.FormSubColumnDef("qty", "数量", FormFieldType.NUMBER, true, 0, List.of(), null)),
                20, null, null, null, null, null, true);
    }

    private static String dslV1() {
        return """
                {
                  "startNodeKey": "start",
                  "variableMode": "USED_ONLY",
                  "startFormKey": "exp_upg",
                  "startFormVersion": 1,
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
    }

    private static String dslV2(int formVer) {
        return """
                {
                  "startNodeKey": "start",
                  "variableMode": "USED_ONLY",
                  "startFormKey": "exp_upg",
                  "startFormVersion": %d,
                  "declaredVariables": ["taxTotal", "defaultCurrency", "costCenter", "complianceCode"],
                  "variableDefaults": { "costCenter": "CC-001" },
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "gw" }] },
                    {
                      "key": "gw", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "overseasAp", "condition": "region == 'OVERSEAS'" },
                        { "target": "end", "condition": "region != 'OVERSEAS'" }
                      ]
                    },
                    { "key": "overseasAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [202], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """.formatted(formVer);
    }

    private static String forkJoinV1() {
        return """
                {
                  "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "fork" }] },
                    { "key": "fork", "type": "PARALLEL_GATEWAY", "edges": [{ "target": "branchA" }, { "target": "branchB" }] },
                    { "key": "branchA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "join" }] },
                    { "key": "branchB", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102], "edges": [{ "target": "join" }] },
                    { "key": "join", "type": "JOIN_GATEWAY", "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
    }

    private static String forkJoinV2() {
        return """
                {
                  "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "fork" }] },
                    { "key": "fork", "type": "PARALLEL_GATEWAY", "edges": [{ "target": "branchA" }, { "target": "branchB" }, { "target": "branchC" }] },
                    { "key": "branchA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "join" }] },
                    { "key": "branchB", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102], "edges": [{ "target": "join" }] },
                    { "key": "branchC", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [103], "edges": [{ "target": "join" }] },
                    { "key": "join", "type": "JOIN_GATEWAY", "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
    }

    // ---- lightweight deterministic test doubles ----

    private static final class StubProcessDefRepo implements ProcessDefinitionRepository {
        final Map<Long, ProcessDefinitionEntity> store = new ConcurrentHashMap<>();
        @Override public void save(ProcessDefinitionEntity e) { store.put(e.getId(), e); }
        @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.ofNullable(store.get(id)); }
        @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) {
            return store.values().stream().filter(e -> keyName.equals(e.getKeyName()) && e.getVersion() == version).findFirst();
        }
        @Override public Optional<ProcessDefinitionEntity> findLatestActiveByKey(String keyName) {
            return store.values().stream().filter(e -> keyName.equals(e.getKeyName()) && e.getStatus() == 1)
                    .max(Comparator.comparingInt(ProcessDefinitionEntity::getVersion));
        }
        @Override public List<ProcessDefinitionEntity> findAll() { return List.copyOf(store.values()); }
        @Override public int getNextVersion(String keyName) {
            return store.values().stream().filter(e -> keyName.equals(e.getKeyName()))
                    .mapToInt(ProcessDefinitionEntity::getVersion).max().orElse(0) + 1;
        }
    }

    private static final class StubFormDefMapper implements FormDefinitionMapper {
        final Map<Long, FormDefinitionEntity> rows = new ConcurrentHashMap<>();
        @Override public int insert(FormDefinitionEntity e) { rows.put(e.getId(), e); return 1; }
        @Override public int updateDraft(FormDefinitionEntity e) {
            FormDefinitionEntity cur = rows.get(e.getId());
            if (cur == null || !Objects.equals(0, cur.getStatus())) return 0;
            cur.setName(e.getName());
            cur.setSchemaJson(e.getSchemaJson());
            return 1;
        }
        @Override public int updateStatus(String t, Long id, int s) { rows.get(id).setStatus(s); return 1; }
        @Override public FormDefinitionEntity selectById(String t, Long id) { return rows.get(id); }
        @Override public FormDefinitionEntity selectByKeyAndVersion(String t, String k, int v) {
            return rows.values().stream().filter(e -> k.equals(e.getFormKey()) && e.getVersion() == v).findFirst().orElse(null);
        }
        @Override public FormDefinitionEntity selectLatestPublishedByKey(String t, String k) {
            return rows.values().stream().filter(e -> k.equals(e.getFormKey()) && Objects.equals(1, e.getStatus()))
                    .max(Comparator.comparingInt(FormDefinitionEntity::getVersion)).orElse(null);
        }
        @Override public List<FormDefinitionEntity> selectAll(String t) { return List.copyOf(rows.values()); }
        @Override public int selectMaxVersionByKey(String t, String k) {
            return rows.values().stream().filter(e -> k.equals(e.getFormKey())).mapToInt(FormDefinitionEntity::getVersion).max().orElse(0);
        }
    }

    private static final class StubFormDataMapper implements FormDataMapper {
        final Map<Long, FormDataEntity> revs = new ConcurrentHashMap<>();
        final Map<Long, FormDataHeadEntity> heads = new ConcurrentHashMap<>();
        @Override public int insertRevision(FormDataEntity e) { revs.put(e.getRevisionId(), e); return 1; }
        @Override public FormDataEntity selectRevisionById(String t, Long id) { return revs.get(id); }
        @Override public FormDataHeadEntity selectHead(String t, Long instId) { return heads.get(instId); }
        @Override public FormDataEntity selectLatestCommittedForTask(String t, Long i, Long taskId) { return null; }
        @Override public List<FormDataEntity> selectCommittedRange(String t, Long i, Long b, Long h) { return List.of(); }
        @Override public int batchCommitRevisions(List<Long> ids) {
            ids.forEach(id -> { if (revs.get(id) != null) revs.get(id).setStatus("COMMITTED"); });
            return ids.size();
        }
        @Override public int batchUpsertHeads(List<FormDataHeadEntity> list) {
            list.forEach(h -> heads.put(h.getInstanceId(), h));
            return list.size();
        }
        @Override public int claimStaleStagedRevisions(LocalDateTime a, LocalDateTime b, LocalDateTime c, int l) { return 0; }
        @Override public List<Long> selectClaimedStagedRevisions(LocalDateTime c) { return List.of(); }
        @Override public int deleteOrphanStagedRevisions(List<Long> ids) { return 0; }
    }

    private static final class StubUpgradeJobMapper implements DefinitionUpgradeJobMapper {
        final Map<Long, DefinitionUpgradeJobEntity> rows = new ConcurrentHashMap<>();
        @Override public int insertJob(DefinitionUpgradeJobEntity e) {
            boolean exists = rows.values().stream().anyMatch(x -> Objects.equals(x.getTenantId(), e.getTenantId())
                    && Objects.equals(x.getJobKey(), e.getJobKey()));
            if (exists) return 0;
            rows.put(e.getId(), e);
            return 1;
        }
        @Override public int claimOrReclaimExpiredLease(String t, Long id, LocalDateTime now, LocalDateTime expired) {
            DefinitionUpgradeJobEntity e = rows.get(id);
            if (e == null) return 0;
            e.setStatus("RUNNING");
            e.setClaimedAt(now);
            return 1;
        }
        @Override public int updateJobResult(String t, Long id, String status, int total, int ok, int fail, int inc, String json) {
            DefinitionUpgradeJobEntity e = rows.get(id);
            if (e == null) return 0;
            e.setStatus(status);
            e.setTotalCount(total);
            e.setSucceededCount(ok);
            e.setFailedCount(fail);
            e.setIncompatibleCount(inc);
            e.setResultsJson(json);
            e.setClaimedAt(null);
            e.setFinishedAt(LocalDateTime.now());
            return 1;
        }
        @Override public DefinitionUpgradeJobEntity findById(String t, Long id) { return rows.get(id); }
        @Override public DefinitionUpgradeJobEntity findByJobKey(String t, String key) {
            return rows.values().stream().filter(x -> Objects.equals(t, x.getTenantId()) && Objects.equals(key, x.getJobKey()))
                    .findFirst().orElse(null);
        }
        @Override public List<DefinitionUpgradeJobEntity> listByTargetDefId(String t, Long targetId, int limit) {
            return rows.values().stream().filter(x -> Objects.equals(targetId, x.getTargetDefId())).limit(limit).toList();
        }
    }

    private static final class StubWorkflowInstanceMapper implements WorkflowInstanceMapper {
        final Map<Long, ProcessInstanceEntity> rows = new ConcurrentHashMap<>();
        @Override public int insertInstance(ProcessInstanceEntity e) { rows.put(e.getId(), e); return 1; }
        @Override public int batchInsertInstances(List<ProcessInstanceEntity> list) { list.forEach(this::insertInstance); return list.size(); }
        @Override public int insertCurrentNode(CurrentNodeEntity e) { return 1; }
        @Override public int batchInsertCurrentNodes(List<CurrentNodeEntity> list) { return list.size(); }
        @Override public int insertTransitionLog(NodeTransitionLogEntity e) { return 1; }
        @Override public int batchInsertTransitionLogs(List<NodeTransitionLogEntity> list) { return list.size(); }
        @Override public Optional<ProcessInstanceEntity> findInstanceById(Long id) { return Optional.ofNullable(rows.get(id)); }
        @Override public Optional<ProcessInstanceEntity> findInstanceByBusinessKey(String key) { return Optional.empty(); }
        @Override public List<ProcessInstanceEntity> findInstancesByBusinessKeys(List<String> keys) { return List.of(); }
        @Override public List<ProcessInstanceEntity> findInstancesByIds(List<Long> ids) {
            return ids.stream().map(rows::get).filter(Objects::nonNull).toList();
        }
        @Override public List<ProcessInstanceEntity> findInstancesByStartedBy(Long u, Integer s, Long b, int l) { return List.of(); }
        @Override public long countByStartedByAndStatus(Long startedBy, Integer status) {
            return rows.values().stream()
                    .filter(e -> Objects.equals(startedBy, e.getStartedBy()))
                    .filter(e -> status == null || Objects.equals(status, e.getStatus()))
                    .count();
        }
        @Override public List<ProcessInstanceEntity> findInstancesByProcessDefId(Long defId) {
            return rows.values().stream().filter(e -> Objects.equals(defId, e.getProcessDefId())).toList();
        }
        @Override public List<ProcessInstanceEntity> findInstancesByParent(Long p) { return List.of(); }
        @Override public List<CurrentNodeEntity> findCurrentNodes(Long id) { return List.of(); }
        @Override public List<NodeTransitionLogEntity> findTransitionLogs(Long id) { return List.of(); }
        @Override public List<TrajectoryEdgeCountEntity> findTrajectoryEdges(Long defId, int limit) { return List.of(); }
        @Override public TrajectorySummaryEntity findTrajectorySummary(Long defId, int limit) { return null; }
        @Override public int batchUpdateStatusesIfCurrent(List<?> items) { return 0; }
        @Override public int batchRebindDefinitions(List<?> items) { return 0; }
        @Override public List<StatusCountRow> countByStatus() { return List.of(); }
        @Override public long countAbnormalInstances() { return 0L; }
    }

    private final class StubInstanceRepo implements WorkflowInstanceRepository {
        private final StubWorkflowInstanceMapper map;
        StubInstanceRepo(StubWorkflowInstanceMapper map) { this.map = map; }
        @Override public void saveInstance(WorkflowInstanceView instance) { }
        @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView currentNode) { }
        @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
        @Override public Optional<WorkflowInstanceView> findById(Long instanceId) {
            ProcessInstanceEntity e = map.rows.get(instanceId);
            if (e == null) return Optional.empty();
            Map<String, Object> vars = new LinkedHashMap<>();
            if (e.getVariablesJson() != null && !e.getVariablesJson().isBlank()) {
                try {
                    Map<String, Object> raw = mapper.readValue(e.getVariablesJson(), new tools.jackson.core.type.TypeReference<>() { });
                    vars.putAll(raw);
                } catch (Exception ignored) { }
            }
            return Optional.of(new WorkflowInstanceView(
                    e.getId(), e.getProcessDefId(), e.getProcessDefVersion(), e.getId(),
                    Objects.equals(0, e.getStatus()) ? "RUNNING" : "COMPLETED",
                    e.getStartedBy(), vars, e.getStartedAt(), e.getFinishedAt(),
                    e.getParentProcessInstanceId(), e.getParentActivityId(),
                    e.getSubProcessDepth() == null ? 0 : e.getSubProcessDepth(),
                    e.getBusinessKey(), e.getSummaryTitle()));
        }
        @Override public List<WorkflowInstanceView> findByProcessDefId(Long processDefId) { return List.of(); }
        @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
        @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long instanceId) { return List.of(); }
    }

    private static final class StubTokenRepo implements ExecutionTokenRepository {
        final Map<Long, StoredExecutionToken> byId = new ConcurrentHashMap<>();
        final Map<Long, Long> instByToken = new ConcurrentHashMap<>();
        @Override public void save(Long instanceId, long lsn, ExecutionToken token) {
            instByToken.put(token.tokenId(), instanceId);
            byId.put(token.tokenId(), new StoredExecutionToken(instanceId, lsn, token, LocalDateTime.now()));
        }
        @Override public boolean saveIfNewer(Long instanceId, long lsn, ExecutionToken token) {
            StoredExecutionToken cur = byId.get(token.tokenId());
            if (cur != null && cur.lastAppliedLsn() > lsn) return false;
            save(instanceId, lsn, token);
            return true;
        }
        @Override public Optional<StoredExecutionToken> findById(Long tokenId) { return Optional.ofNullable(byId.get(tokenId)); }
        @Override public List<StoredExecutionToken> findByInstanceId(Long instanceId) {
            return byId.entrySet().stream()
                    .filter(e -> Objects.equals(instanceId, instByToken.get(e.getKey())))
                    .map(Map.Entry::getValue).toList();
        }
    }

    private static final class StubForkGroupMapper implements ForkGroupMapper {
        final List<ForkGroupEntity> rows = new java.util.concurrent.CopyOnWriteArrayList<>();
        @Override public int batchUpsert(List<ForkGroupEntity> entities) { rows.addAll(entities); return entities.size(); }
        @Override public int batchDeleteByForkTokenIds(List<Long> ids) { rows.removeIf(r -> ids.contains(r.getForkTokenId())); return 0; }
        @Override public List<ForkGroupEntity> selectAll() { return List.copyOf(rows); }
        @Override public int deleteTerminalInstancesBefore(LocalDateTime cutoff) { return 0; }
    }
}
