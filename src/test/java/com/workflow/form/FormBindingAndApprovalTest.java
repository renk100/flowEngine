/** 模块说明：验证 B4 流程/节点表单绑定、部署校验、标题渲染、路径裁剪投影、HIDDEN 裁剪、三方合并与退回开始重提。 */
package com.workflow.form;

import com.workflow.api.dto.DeployProcessDefinitionRequest;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.ReturnMode;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.definition.service.ProcessDefinitionService;
import com.workflow.persistence.entity.FormDataEntity;
import com.workflow.persistence.entity.FormDataHeadEntity;
import com.workflow.persistence.entity.FormDefinitionEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.mapper.FormDataMapper;
import com.workflow.persistence.mapper.FormDefinitionMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.api.dto.Command;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.runtime.node.RuntimeExecutionOverrides;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.token.ExecutionTokenConflictException;
import com.workflow.tenant.TenantContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Comparator;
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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FormBindingAndApprovalTest {
    private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();
    private final JsonDefinitionCompiler compiler = new JsonDefinitionCompiler();
    private StubFormDefMapper formDefMapper;
    private StubFormDataMapper formDataMapper;
    private PendingChangeStore pendingChangeStore;
    private FormDefinitionService formDefService;
    private FormDataService formDataService;
    private FormSubmissionCoordinator coordinator;
    private ProcessDefinitionService processDefService;
    private AtomicLong ids;

    @BeforeEach
    void setUp() {
        formDefMapper = new StubFormDefMapper();
        formDataMapper = new StubFormDataMapper();
        pendingChangeStore = new PendingChangeStore();
        ids = new AtomicLong(10_000L);
        formDefService = new FormDefinitionService(formDefMapper, ids::incrementAndGet, mapper);
        formDataService = new FormDataService(formDataMapper, pendingChangeStore, ids::incrementAndGet, mapper);
        coordinator = new FormSubmissionCoordinator(formDefService, formDataService);
        processDefService = new ProcessDefinitionService(
                new StubProcessDefRepo(), new InMemoryProcessDefinitionRegistry(), compiler, ids::incrementAndGet);
        processDefService.setFormDefinitionService(formDefService);
    }

    /** 方法说明：部署校验拒绝未发布表单、拒绝字段与自动节点 writes/回写变量冲突，并自动锁定版本号。 */
    @Test
    void deployValidatesPublishedFormConflictsAndPinsVersion() {
        try (TenantContext.Scope ignored = TenantContext.open("tenant-b4")) {
            var draft = formDefService.createDraft(new FormDefinitionService.UpsertFormRequest(
                    "expense_b4", "报销表单", expenseSchema(), "v1"), 88L);

            // 1. 未发布表单拒绝部署
            String dsl = validProcessDsl("expense_b4", null);
            assertThrows(IllegalArgumentException.class, () -> processDefService.deploy(
                    new DeployProcessDefinitionRequest("exp_proc", "报销流程", dsl)));

            // 发布表单
            var published = formDefService.publish(draft.id());

            // 2. 与自动节点 writes 同名拒绝部署
            String autoConflictDsl = """
                    {
                      "startNodeKey": "start",
                      "startFormKey": "expense_b4",
                      "nodes": [
                        { "key": "start", "type": "START", "edges": [{ "target": "svc" }] },
                        { "key": "svc", "type": "SERVICE_TASK", "automatic": { "mode": "AUTO", "writes": ["applicant"] }, "edges": [{ "target": "end" }] },
                        { "key": "end", "type": "END" }
                      ]
                    }
                    """;
            assertThrows(IllegalArgumentException.class, () -> processDefService.deploy(
                    new DeployProcessDefinitionRequest("exp_conflict1", "冲突1", autoConflictDsl)));

            // 3. 与子流程 writebackVariables 同名拒绝部署
            String subConflictDsl = """
                    {
                      "startNodeKey": "start",
                      "startFormKey": "expense_b4",
                      "nodes": [
                        { "key": "start", "type": "START", "edges": [{ "target": "sub" }] },
                        { "key": "sub", "type": "SUBPROCESS", "subProcessKeys": ["child"], "writebackVariables": ["comment"], "edges": [{ "target": "end" }] },
                        { "key": "end", "type": "END" }
                      ]
                    }
                    """;
            assertThrows(IllegalArgumentException.class, () -> processDefService.deploy(
                    new DeployProcessDefinitionRequest("exp_conflict2", "冲突2", subConflictDsl)));

            // 4. 正常部署并自动锁定 startFormVersion
            var deployed = processDefService.deploy(
                    new DeployProcessDefinitionRequest("exp_ok", "报销正常", dsl));
            CompiledDefinition compiled = compiler.compileArtifacts(deployed.definitionJson());
            assertEquals(published.version(), compiled.formBinding().startFormVersion());
        }
    }

    /** 方法说明：验证发起表单重算、summaryTitle 渲染、USED_ONLY 路径裁剪投影及 HIDDEN/READONLY/驳回必填校验。 */
    @Test
    @SuppressWarnings("unchecked")
    void startAndTaskFormEnforceProjectionHiddenStrippingReadonlyAndRejectRules() {
        try (TenantContext.Scope ignored = TenantContext.open("tenant-b4")) {
            var draft = formDefService.createDraft(new FormDefinitionService.UpsertFormRequest(
                    "expense_b4", "报销表单", expenseSchema(), "v1"), 88L);
            formDefService.publish(draft.id());
            var deployed = processDefService.deploy(new DeployProcessDefinitionRequest(
                    "exp_used_only", "报销裁剪", validProcessDsl("expense_b4", null)));
            CompiledDefinition compiled = compiler.compileArtifacts(deployed.definitionJson());

            // 发起：items 包含额外未引用列 note，secret 和 unusedNote 不在任何条件/表达式中
            long instanceId = 9001L;
            var stagedStart = coordinator.prepareStartSubmission("tenant-b4", instanceId, compiled, Map.of(
                    "applicant", "张三",
                    "secret", "TOP-SECRET",
                    "unusedNote", "不该进热层变量的长备注",
                    "items", List.of(
                            Map.of("price", "120.5", "qty", 2, "note", "机票"),
                            Map.of("price", 50, "qty", 3, "note", "打车"))),
                    Map.of(), 88L);

            assertEquals("张三 的报销单 391.00", stagedStart.summaryTitle());
            assertEquals(0, new BigDecimal("391.00").compareTo((BigDecimal) stagedStart.fullData().get("total")));
            assertTrue(stagedStart.ignoredVariableKeys().contains("unusedNote"));
            assertTrue(stagedStart.ignoredVariableKeys().contains("secret"));
            assertFalse(stagedStart.projectedVariables().containsKey("unusedNote"));
            assertFalse(stagedStart.projectedVariables().containsKey("secret"));
            assertTrue(stagedStart.projectedVariables().containsKey("total"));
            // sub-table 仅保留被表达式引用的 price / qty，剔除 note
            List<Map<String, Object>> projectedItems = (List<Map<String, Object>>) stagedStart.projectedVariables().get("items");
            assertEquals(2, projectedItems.size());
            assertFalse(projectedItems.getFirst().containsKey("note"));
            assertTrue(projectedItems.getFirst().containsKey("price"));
            assertTrue(projectedItems.getFirst().containsKey("qty"));
            // 完整温层修订仍保存 unusedNote / secret / items.note
            Map<String, Object> storedRev = formDataService.loadRevisionData("tenant-b4", stagedStart.revisionId());
            assertEquals("TOP-SECRET", storedRev.get("secret"));
            assertEquals("不该进热层变量的长备注", storedRev.get("unusedNote"));

            // 模拟提交 head
            formDataMapper.batchCommitRevisions(List.of(stagedStart.revisionId()));
            formDataMapper.batchUpsertHeads(List.of(new FormDataHeadEntity(
                    instanceId, "tenant-b4", "expense_b4", 1, stagedStart.revisionId(), 1L)));

            // 任务表单视图：ap1 将 secret 标为 HIDDEN、comment 标为 EDITABLE+required
            ExecutionGraphNode ap1 = compiled.graph().node("ap1").orElseThrow();
            var view = coordinator.buildTaskFormView("tenant-b4", instanceId, 2001L, true,
                    compiled, ap1, Map.of("riskFlag", "LOW"), List.of());
            assertFalse(view.data().containsKey("secret"));
            assertTrue(view.schema().fields().stream().noneMatch(f -> "secret".equals(f.key())));
            assertEquals("LOW", view.data().get("riskView")); // VARIABLE_VIEW 透视变量

            // 修改只读字段 applicant 必须被服务端拒绝
            assertThrows(IllegalArgumentException.class, () -> coordinator.prepareTaskPatchSubmission(
                    "tenant-b4", instanceId, 2001L, compiled, ap1,
                    Map.of("applicant", "李四"), stagedStart.revisionId(), false, 101L, List.of()));

            // 通过但未填必填字段 comment -> 拒绝
            assertThrows(IllegalArgumentException.class, () -> coordinator.prepareTaskPatchSubmission(
                    "tenant-b4", instanceId, 2001L, compiled, ap1,
                    Map.of(), stagedStart.revisionId(), false, 101L, List.of()));

            // 驳回默认跳过必填校验 -> 放行
            var rejectOk = coordinator.prepareTaskPatchSubmission(
                    "tenant-b4", instanceId, 2001L, compiled, ap1,
                    Map.of("comment", ""), stagedStart.revisionId(), true, 101L, List.of());
            assertNotNull(rejectOk);

            // ap2 开启 validateOnReject=true -> 驳回仍校验必填
            ExecutionGraphNode ap2 = compiled.graph().node("ap2").orElseThrow();
            assertThrows(IllegalArgumentException.class, () -> coordinator.prepareTaskPatchSubmission(
                    "tenant-b4", instanceId, 2002L, compiled, ap2,
                    Map.of(), stagedStart.revisionId(), true, 102L, List.of()));
        }
    }

    /** 方法说明：验证会签并发三方合并（不重叠字段自动合并重算、重叠字段抛 409）与退回 START 后允许编辑重提。 */
    @Test
    void countersignThreeWayMergeConflictAndStartReturnResubmitWork() {
        try (TenantContext.Scope ignored = TenantContext.open("tenant-b4")) {
            var draft = formDefService.createDraft(new FormDefinitionService.UpsertFormRequest(
                    "expense_b4", "报销表单", expenseSchema(), "v1"), 88L);
            formDefService.publish(draft.id());
            var deployed = processDefService.deploy(new DeployProcessDefinitionRequest(
                    "exp_merge", "会签合并", validProcessDsl("expense_b4", null)));
            CompiledDefinition compiled = compiler.compileArtifacts(deployed.definitionJson());

            long instanceId = 9002L;
            var start = coordinator.prepareStartSubmission("tenant-b4", instanceId, compiled, Map.of(
                    "applicant", "王五",
                    "items", List.of(Map.of("price", 100, "qty", 1))),
                    Map.of(), 88L);
            formDataMapper.batchCommitRevisions(List.of(start.revisionId()));
            formDataMapper.batchUpsertHeads(List.of(new FormDataHeadEntity(
                    instanceId, "tenant-b4", "expense_b4", 1, start.revisionId(), 1L)));

            ExecutionGraphNode csNode = compiled.graph().node("cs").orElseThrow();
            // 甲乙两人基于同一个 baseRevisionId 提交不重叠字段（comment vs items）
            var patchA = coordinator.prepareTaskPatchSubmission("tenant-b4", instanceId, 3001L,
                    compiled, csNode, Map.of("comment", "同意"), start.revisionId(), false, 101L, List.of());
            var patchB = coordinator.prepareTaskPatchSubmission("tenant-b4", instanceId, 3002L,
                    compiled, csNode, Map.of("items", List.of(Map.of("price", 200, "qty", 3))), start.revisionId(), false, 102L, List.of());

            // 甲先提交 head 前进
            formDataMapper.batchCommitRevisions(List.of(patchA.revisionId()));
            formDataMapper.batchUpsertHeads(List.of(new FormDataHeadEntity(
                    instanceId, "tenant-b4", "expense_b4", 1, patchA.revisionId(), 2L)));

            // 乙进入分片串行区：与甲无字段重叠 -> 自动三方合并并重算 total=600.00
            var mergedB = coordinator.reconcileInShard("tenant-b4", instanceId, 3002L,
                    compiled, csNode, patchB, Map.of("items", List.of(Map.of("price", 200, "qty", 3))), 102L);
            assertEquals("同意", mergedB.fullData().get("comment"));
            assertEquals(0, new BigDecimal("600.00").compareTo((BigDecimal) mergedB.fullData().get("total")));

            // 丙同样基于旧 start.revisionId 修改 comment -> 与甲重叠 -> 409 冲突
            var patchC = coordinator.prepareTaskPatchSubmission("tenant-b4", instanceId, 3003L,
                    compiled, csNode, Map.of("comment", "我也改意见"), start.revisionId(), false, 103L, List.of());
            assertThrows(ExecutionTokenConflictException.class, () -> coordinator.reconcileInShard(
                    "tenant-b4", instanceId, 3003L, compiled, csNode, patchC, Map.of("comment", "我也改意见"), 103L));

            // 退回 START 节点：默认可编辑所有非计算字段，RESUBMIT 正确记录 oldValue -> newValue
            ExecutionGraphNode startNode = compiled.graph().node("start").orElseThrow();
            var startTaskView = coordinator.buildTaskFormView("tenant-b4", instanceId, 4001L, true,
                    compiled, startNode, Map.of(), List.of());
            assertEquals("EDITABLE", startTaskView.permissions().get("applicant").access());
            assertEquals("READONLY", startTaskView.permissions().get("total").access());

            var resubmitPatch = coordinator.prepareTaskPatchSubmission("tenant-b4", instanceId, 4001L,
                    compiled, startNode, Map.of("items", List.of(Map.of("price", 300, "qty", 2))),
                    patchA.revisionId(), false, 88L, List.of());
            assertNotNull(resubmitPatch);
            assertEquals(0, new BigDecimal("600.00").compareTo((BigDecimal) resubmitPatch.projectedVariables().get("total")));

            // 验证 StartNodeExecutor.RESUBMIT 使用 prePatchVariables 记录真实 oldValue
            StartNodeExecutor executor = new StartNodeExecutor(key -> compiled.graph().node(key).orElse(null));
            NodeState ns = NodeState.freshInit(instanceId, 111L, "start", 1);
            ns.registerTask(4001L);
            Command cmd = new Command();
            cmd.setCommandId("resubmit-1");
            cmd.setInstanceId(instanceId);
            cmd.setTaskId(4001L);
            cmd.setOperatorId(88L);
            cmd.setAction(ActionType.RESUBMIT);
            cmd.setOpinion("重新提交");
            cmd.getExtra().put("variables", resubmitPatch.projectedVariables());
            ExecutionToken token = ExecutionToken.root(instanceId, "start", deployed.id(), deployed.version());
            NodeExecutionResult res = executor.execute(new NodeExecutionCommand(
                    token, ns, List.of(cmd), Map.of("total", new BigDecimal("100.00")),
                    compiled, key -> compiled.graph().node(key).orElse(null),
                    new RuntimeExecutionOverrides(Map.of(), Map.of(), List.of(
                            new RuntimeExecutionOverrides.ActiveReturnRoute(
                                    1L, instanceId, "ap1", "start",
                                    ReturnMode.DIRECT_RETURN,
                                    com.workflow.common.enums.ReturnAssigneeMode.CONFIGURED_ASSIGNEES)),
                            Map.of(), 88L, false, null)));
            var totalChange = res.changeSet().getFormVarChanges().get("total");
            assertNotNull(totalChange);
            assertNotNull(totalChange.oldValue());
            assertTrue(totalChange.oldValue().contains("100.00"));
            assertTrue(totalChange.newValue().contains("600.00"));
            assertEquals("ap1", res.signals().getFirst().targetNodeKey());
            assertNull(res.changeSet().getFormRevisionChange()); // 由提交器挂载
        }
    }

    private static FormModels.FormSchema expenseSchema() {
        return new FormModels.FormSchema(List.of(
                new FormModels.FormFieldDef("applicant", "申请人", FormFieldType.TEXT, true, null, null, null,
                        List.of(), List.of(), null, null, null, null, null, null, false),
                new FormModels.FormFieldDef("secret", "内部机密", FormFieldType.TEXT, false, null, null, null,
                        List.of(), List.of(), null, null, null, null, null, null, false),
                new FormModels.FormFieldDef("unusedNote", "长备注", FormFieldType.TEXTAREA, false, null, null, null,
                        List.of(), List.of(), null, null, null, null, null, null, false),
                new FormModels.FormFieldDef("comment", "审批意见", FormFieldType.TEXTAREA, false, null, null, null,
                        List.of(), List.of(), null, null, null, null, null, null, false),
                new FormModels.FormFieldDef("items", "费用明细", FormFieldType.SUB_TABLE, true, null, null, null,
                        List.of(),
                        List.of(
                                new FormModels.FormSubColumnDef("price", "单价", FormFieldType.CURRENCY, true, 2, List.of(), null),
                                new FormModels.FormSubColumnDef("qty", "数量", FormFieldType.NUMBER, true, 0, List.of(), null),
                                new FormModels.FormSubColumnDef("note", "说明", FormFieldType.TEXT, false, null, List.of(), null)),
                        20, null, null, null, null, null, true),
                new FormModels.FormFieldDef("total", "合计金额", FormFieldType.COMPUTED, false, null, null, 2,
                        List.of(), List.of(), null, null, null, "sum(items.price * items.qty)", null, null, false),
                new FormModels.FormFieldDef("riskView", "风控标记", FormFieldType.VARIABLE_VIEW, false, null, null, null,
                        List.of(), List.of(), null, null, null, null, null, "riskFlag", false)));
    }

    private static String validProcessDsl(String formKey, Integer formVersion) {
        String verPart = formVersion == null ? "" : "\"startFormVersion\": " + formVersion + ",";
        return """
                {
                  "startNodeKey": "start",
                  "variableMode": "USED_ONLY",
                  "startFormKey": "%s",
                  %s
                  "titleTemplate": "{{applicant}} 的报销单 {{total}}",
                  "approvalLayout": "SPLIT",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    {
                      "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101],
                      "form": {
                        "defaultAccess": "READONLY",
                        "validateOnReject": false,
                        "fieldPermissions": {
                          "secret": { "access": "HIDDEN" },
                          "comment": { "access": "EDITABLE", "required": true }
                        }
                      },
                      "edges": [{ "target": "gw" }]
                    },
                    {
                      "key": "gw", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "cs", "condition": "sum(items.price * items.qty) > 100" },
                        { "target": "ap2", "condition": "total <= 100" }
                      ]
                    },
                    {
                      "key": "cs", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [101, 102],
                      "form": {
                        "defaultAccess": "EDITABLE",
                        "fieldPermissions": {
                          "applicant": { "access": "READONLY" }
                        }
                      },
                      "edges": [{ "target": "end" }]
                    },
                    {
                      "key": "ap2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102],
                      "form": {
                        "defaultAccess": "READONLY",
                        "validateOnReject": true,
                        "fieldPermissions": {
                          "comment": { "access": "EDITABLE", "required": true }
                        }
                      },
                      "edges": [{ "target": "end" }]
                    },
                    { "key": "end", "type": "END" }
                  ]
                }
                """.formatted(formKey, verPart);
    }

    private static final class StubProcessDefRepo implements ProcessDefinitionRepository {
        private final Map<Long, ProcessDefinitionEntity> store = new ConcurrentHashMap<>();
        @Override public void save(ProcessDefinitionEntity entity) { store.put(entity.getId(), entity); }
        @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.ofNullable(store.get(id)); }
        @Override public Optional<ProcessDefinitionEntity> findLatestActiveByKey(String keyName) {
            return store.values().stream().filter(e -> keyName.equals(e.getKeyName()) && e.getStatus() == 1)
                    .max(Comparator.comparingInt(ProcessDefinitionEntity::getVersion));
        }
        @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) {
            return store.values().stream().filter(e -> keyName.equals(e.getKeyName()) && e.getVersion() == version).findFirst();
        }
        @Override public List<ProcessDefinitionEntity> findAll() { return List.copyOf(store.values()); }
        @Override public int getNextVersion(String keyName) {
            return store.values().stream().filter(e -> keyName.equals(e.getKeyName()))
                    .mapToInt(ProcessDefinitionEntity::getVersion).max().orElse(0) + 1;
        }
        @Override public boolean archive(Long id) { return store.remove(id) != null; }
        @Override public boolean updateStatus(Long id, int status) {
            ProcessDefinitionEntity e = store.get(id);
            if (e == null) return false;
            e.setStatus(status);
            return true;
        }
    }

    private static final class StubFormDefMapper implements FormDefinitionMapper {
        final Map<Long, FormDefinitionEntity> rows = new ConcurrentHashMap<>();
        @Override public int insert(FormDefinitionEntity entity) { rows.put(entity.getId(), entity); return 1; }
        @Override public int updateDraft(FormDefinitionEntity entity) {
            FormDefinitionEntity cur = rows.get(entity.getId());
            if (cur == null || !Objects.equals(0, cur.getStatus())) return 0;
            cur.setName(entity.getName());
            cur.setSchemaJson(entity.getSchemaJson());
            return 1;
        }
        @Override public int updateStatus(String tenantId, Long id, int status) {
            FormDefinitionEntity cur = rows.get(id);
            if (cur == null) return 0;
            cur.setStatus(status);
            return 1;
        }
        @Override public FormDefinitionEntity selectById(String tenantId, Long id) { return rows.get(id); }
        @Override public FormDefinitionEntity selectByKeyAndVersion(String tenantId, String formKey, int version) {
            return rows.values().stream().filter(e -> formKey.equals(e.getFormKey()) && e.getVersion() == version).findFirst().orElse(null);
        }
        @Override public FormDefinitionEntity selectLatestPublishedByKey(String tenantId, String formKey) {
            return rows.values().stream().filter(e -> formKey.equals(e.getFormKey()) && Objects.equals(1, e.getStatus()))
                    .max(Comparator.comparingInt(FormDefinitionEntity::getVersion)).orElse(null);
        }
        @Override public List<FormDefinitionEntity> selectAll(String tenantId) { return List.copyOf(rows.values()); }
        @Override public int selectMaxVersionByKey(String tenantId, String formKey) {
            return rows.values().stream().filter(e -> formKey.equals(e.getFormKey()))
                    .mapToInt(FormDefinitionEntity::getVersion).max().orElse(0);
        }
    }

    private static final class StubFormDataMapper implements FormDataMapper {
        final Map<Long, FormDataEntity> revs = new ConcurrentHashMap<>();
        final Map<Long, FormDataHeadEntity> heads = new ConcurrentHashMap<>();
        @Override public int insertRevision(FormDataEntity entity) {
            if (entity.getCreatedAt() == null) entity.setCreatedAt(LocalDateTime.now());
            revs.put(entity.getRevisionId(), entity);
            return 1;
        }
        @Override public FormDataEntity selectRevisionById(String tenantId, Long revisionId) { return revs.get(revisionId); }
        @Override public FormDataHeadEntity selectHead(String tenantId, Long instanceId) { return heads.get(instanceId); }
        @Override public FormDataEntity selectLatestCommittedForTask(String tenantId, Long instanceId, Long taskId) {
            return revs.values().stream().filter(e -> Objects.equals(instanceId, e.getInstanceId())
                    && Objects.equals(taskId, e.getTaskId()) && "COMMITTED".equals(e.getStatus()))
                    .max(Comparator.comparingLong(FormDataEntity::getRevisionId)).orElse(null);
        }
        @Override public List<FormDataEntity> selectCommittedRange(String tenantId, Long instanceId, Long baseRevisionId, Long headRevisionId) {
            return revs.values().stream().filter(e -> Objects.equals(instanceId, e.getInstanceId())
                    && "COMMITTED".equals(e.getStatus())
                    && (baseRevisionId == null || e.getRevisionId() > baseRevisionId)
                    && (headRevisionId == null || e.getRevisionId() <= headRevisionId))
                    .sorted(Comparator.comparingLong(FormDataEntity::getRevisionId)).toList();
        }
        @Override public int batchCommitRevisions(List<Long> revisionIds) {
            int n = 0;
            for (Long id : revisionIds) {
                FormDataEntity e = revs.get(id);
                if (e != null) { e.setStatus("COMMITTED"); n++; }
            }
            return n;
        }
        @Override public int batchUpsertHeads(List<FormDataHeadEntity> list) {
            for (FormDataHeadEntity h : list) {
                heads.merge(h.getInstanceId(), h, (o, n) -> n.getUpdatedLsn() >= o.getUpdatedLsn() ? n : o);
            }
            return list.size();
        }
        @Override public int claimStaleStagedRevisions(LocalDateTime a, LocalDateTime b, LocalDateTime c, int l) { return 0; }
        @Override public List<Long> selectClaimedStagedRevisions(LocalDateTime claimNow) { return List.of(); }
        @Override public int deleteOrphanStagedRevisions(List<Long> revisionIds) { return 0; }
    }
}
