/** 模块说明：B6 多特性复合回归测试（个人门户+单跳委托独立已读+USED_ONLY 子表表单+FEEL+撤回回滚+退回开始重提+三方合并+批量审批必填隔离+v1→v2 升级与模拟宕机恢复）。 */
package com.workflow.acceptance;

import com.workflow.api.controller.MyWorkspaceController;
import com.workflow.api.controller.TaskQueryController;
import com.workflow.api.dto.BatchConfirmResult;
import com.workflow.api.dto.Command;
import com.workflow.api.dto.ConfirmResult;
import com.workflow.api.dto.DeployProcessDefinitionRequest;
import com.workflow.changeset.ActionRecallRecord;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.FormRevisionChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.InstanceDefinitionRebindChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.VariableCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.definition.service.ProcessDefinitionService;
import com.workflow.definition.upgrade.DefinitionUpgradeModels.UpgradeInstancesRequest;
import com.workflow.definition.upgrade.DefinitionUpgradeService;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRule;
import com.workflow.delegation.DelegationRuleRepository;
import com.workflow.form.FormDataService;
import com.workflow.form.FormDefinitionService;
import com.workflow.form.FormFieldType;
import com.workflow.form.FormModels;
import com.workflow.form.FormSubmissionCoordinator;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.persistence.entity.AuditLogEntity;
import com.workflow.persistence.entity.CurrentNodeEntity;
import com.workflow.persistence.entity.DefinitionUpgradeJobEntity;
import com.workflow.persistence.entity.FormDataEntity;
import com.workflow.persistence.entity.FormDataHeadEntity;
import com.workflow.persistence.entity.FormDefinitionEntity;
import com.workflow.persistence.entity.NodeTransitionLogEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.entity.TrajectoryEdgeCountEntity;
import com.workflow.persistence.entity.TrajectorySummaryEntity;
import com.workflow.persistence.mapper.AuditLogMapper;
import com.workflow.persistence.mapper.DefinitionUpgradeJobMapper;
import com.workflow.persistence.mapper.FormDataMapper;
import com.workflow.persistence.mapper.FormDefinitionMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.TaskReadStateMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.recovery.RecoveryOrchestrator;
import com.workflow.resolver.BatchTaskApprovalService;
import com.workflow.resolver.CommandResolver;
import com.workflow.resolver.InMemoryRouteIndex;
import com.workflow.resolver.RouteInfo;
import com.workflow.resolver.TaskRouteRepository;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.RuntimeExecutionOverrides;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.token.ExecutionTokenConflictException;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.tenant.TenantContext;
import com.workflow.wal.FileWalRepository;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.core.type.TypeReference;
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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 纯内存 + 临时目录 WAL 的确定性复合验收测试（不依赖外部 MariaDB/Redis，每次 mvn test 必跑）。 */
class PortalFormAndUpgradeCompositeTest {
    private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();
    private final JsonDefinitionCompiler compiler = new JsonDefinitionCompiler();

    /** 场景 1：个人门户 + 单跳委托独立已读 + USED_ONLY 子表/附件 URL + 驳回跳过必填 + 退回 START 重提直送。 */
    @Test
    @SuppressWarnings("unchecked")
    void portalDelegationScopedFormRecallAndReturnToStartComposite() {
        Env env = new Env();
        try (TenantContext.Scope ignored = TenantContext.open("tenant-comp")) {
            // ① 发布表单与 v1 流程（USED_ONLY，子表 items + URL 附件 files + 标题模板）
            var fDraft = env.formDefService.createDraft(new FormDefinitionService.UpsertFormRequest(
                    "comp_exp", "复合报销单", compositeSchema(), "v1"), 88L);
            env.formDefService.publish(fDraft.id());
            var defV1 = env.defService.deploy(new DeployProcessDefinitionRequest(
                    "comp_flow", "复合报销流程", processV1Dsl()));
            CompiledDefinition compiledV1 = compiler.compileArtifacts(defV1.definitionJson());

            // ② 发起实例：校验 ATTACHMENT 仅允许 URL/path 且 <=5MB，计算字段 sum(items.price * items.qty)
            long instId = 80_001L;
            var stagedStart = env.formCoordinator.prepareStartSubmission("tenant-comp", instId, compiledV1, Map.of(
                    "applicant", "陈明",
                    "region", "OVERSEAS",
                    "items", List.of(
                            Map.of("price", "200", "qty", 2, "memo", "酒店"),
                            Map.of("price", "100", "qty", 1, "memo", "交通")),
                    "files", List.of(Map.of("name", "receipt.pdf", "url", "https://files.example.com/r1.pdf", "sizeBytes", 102400L))),
                    Map.of(), 88L);
            assertEquals("陈明 的复合报销 500.00", stagedStart.summaryTitle());
            assertTrue(stagedStart.ignoredVariableKeys().contains("region")); // v1 未使用 region
            assertFalse(stagedStart.projectedVariables().containsKey("region"));
            env.commitFormRevision(instId, "tenant-comp", "comp_exp", 1, stagedStart.revisionId(), 1L);
            env.addInstance(instId, "tenant-comp", defV1.id(), 1, 0, 88L,
                    stagedStart.summaryTitle(), stagedStart.projectedVariables());
            env.tokenRepo.save(instId, 1L, ExecutionToken.root(instId, "ap1", defV1.id(), 1));

            // ③ 单跳委托双发（原审批人 101，代理人 202）：验证门户独立已读状态
            env.addDelegationRule(77L, "tenant-comp", 101L, 202L);
            env.addTask(9101L, instId, defV1.id(), 1001L, 101L, 0, null, null, 9102L);
            env.addTask(9102L, instId, defV1.id(), 1001L, 202L, 0, 101L, 77L, 9101L);

            assertEquals(1, env.portal.summary(101L).data().todoUnread());
            assertEquals(1, env.portal.summary(202L).data().todoUnread());
            env.portal.markRead(202L, 9102L);
            assertEquals(0, env.portal.summary(202L).data().todoUnread());
            assertEquals(1, env.portal.summary(101L).data().todoUnread()); // 独立已读，互不串扰

            // ④ 代理人 202 填写 ap1 formPatch（comment + items 更新），校验旧→新修订及撤回回滚
            ExecutionGraphNode ap1 = compiledV1.graph().node("ap1").orElseThrow();
            var patchRev = env.formCoordinator.prepareTaskPatchSubmission("tenant-comp", instId, 9102L,
                    compiledV1, ap1, Map.of("comment", "同意报销",
                            "items", List.of(Map.of("price", "300", "qty", 2, "memo", "变更"))),
                    stagedStart.revisionId(), false, 202L, List.of());
            assertEquals(0, new BigDecimal("600.00").compareTo((BigDecimal) patchRev.projectedVariables().get("total")));
            env.commitFormRevision(instId, "tenant-comp", "comp_exp", 1, patchRev.revisionId(), 2L);

            // 模拟撤回台账记录前后修订指针并回滚 head 至 stagedStart.revisionId()
            ActionRecallRecord recallRec = new ActionRecallRecord(
                    1L, instId, 9102L, 1001L, "ap1", instId, ActionType.APPROVE.name(), 202L,
                    "ap1", "ACTIVE", "cs", "ACTIVE",
                    true, false, "RUNNING",
                    List.of(), List.of(), List.of(), List.of(), List.of(), List.of(),
                    false, "ACTIVE", 2L, LocalDateTime.now(),
                    stagedStart.revisionId(), patchRev.revisionId());
            assertEquals(stagedStart.revisionId(), recallRec.beforeFormRevisionId());
            assertEquals(patchRev.revisionId(), recallRec.afterFormRevisionId());
            env.formDataMapper.batchUpsertHeads(List.of(new FormDataHeadEntity(
                    instId, "tenant-comp", "comp_exp", 1, stagedStart.revisionId(), 3L)));
            assertEquals(stagedStart.revisionId(),
                    env.formDataService.resolveCurrentHead("tenant-comp", instId).currentRevisionId());

            // ⑤ 驳回默认跳过必填校验 → 退回 START 节点后发起人可编辑明细并按 DIRECT_RETURN 直送 ap1
            var rejectOk = env.formCoordinator.prepareTaskPatchSubmission("tenant-comp", instId, 9102L,
                    compiledV1, ap1, Map.of(), stagedStart.revisionId(), true, 202L, List.of());
            assertEquals(null, rejectOk); // 无字段变更且允许跳过必填
            ExecutionGraphNode startNode = compiledV1.graph().node("start").orElseThrow();
            var startView = env.formCoordinator.buildTaskFormView("tenant-comp", instId, 9201L, true,
                    compiledV1, startNode, Map.of(), List.of());
            assertEquals("EDITABLE", startView.permissions().get("items").access());
            var resubmitPatch = env.formCoordinator.prepareTaskPatchSubmission("tenant-comp", instId, 9201L,
                    compiledV1, startNode, Map.of("items", List.of(Map.of("price", "400", "qty", 2))),
                    stagedStart.revisionId(), false, 88L, List.of());
            assertEquals(0, new BigDecimal("800.00").compareTo((BigDecimal) resubmitPatch.projectedVariables().get("total")));

            StartNodeExecutor startExecutor = new StartNodeExecutor(k -> compiledV1.graph().node(k).orElse(null));
            NodeState startState = NodeState.freshInit(instId, 111L, "start", 1);
            startState.registerTask(9201L);
            Command resubmitCmd = new Command();
            resubmitCmd.setCommandId("comp-resubmit-1");
            resubmitCmd.setInstanceId(instId);
            resubmitCmd.setTaskId(9201L);
            resubmitCmd.setOperatorId(88L);
            resubmitCmd.setAction(ActionType.RESUBMIT);
            resubmitCmd.getExtra().put("variables", resubmitPatch.projectedVariables());
            var res = startExecutor.execute(new NodeExecutionCommand(
                    ExecutionToken.root(instId, "start", defV1.id(), 1), startState,
                    List.of(resubmitCmd), Map.of("total", new BigDecimal("500.00")),
                    compiledV1, k -> compiledV1.graph().node(k).orElse(null),
                    new RuntimeExecutionOverrides(Map.of(), Map.of(), List.of(
                            new RuntimeExecutionOverrides.ActiveReturnRoute(
                                    10L, instId, "ap1", "start",
                                    ReturnMode.DIRECT_RETURN, ReturnAssigneeMode.CONFIGURED_ASSIGNEES)),
                            Map.of(), 88L, false, null)));
            assertEquals("ap1", res.signals().getFirst().targetNodeKey());
            assertTrue(res.changeSet().getFormVarChanges().get("total").oldValue().contains("500.00"));
            assertTrue(res.changeSet().getFormVarChanges().get("total").newValue().contains("800.00"));
        }
    }

    /** 场景 2：会签三方合并/409 冲突 + 批量审批必填隔离(WF-1001) + v1→v2 升级 + WAL 宕机恢复。 */
    @Test
    void countersignMergeBatchRequiredIsolationUpgradeAndCrashRecoveryComposite(@TempDir Path walDir) {
        Env env = new Env();
        try (TenantContext.Scope ignored = TenantContext.open("tenant-comp");
             FileWalRepository wal = new FileWalRepository(walDir, 64, 1, mapper, env.ids::incrementAndGet)) {
            var fDraft = env.formDefService.createDraft(new FormDefinitionService.UpsertFormRequest(
                    "comp_exp", "复合报销单", compositeSchema(), "v1"), 88L);
            env.formDefService.publish(fDraft.id());
            var v1 = env.defService.deploy(new DeployProcessDefinitionRequest(
                    "comp_v", "复合升级流程", processV1Dsl()));
            var v2 = env.defService.deploy(new DeployProcessDefinitionRequest(
                    "comp_v", "复合升级流程v2", processV2Dsl()));
            CompiledDefinition compiledV1 = compiler.compileArtifacts(v1.definitionJson());

            // ① 准备实例与初始表单修订
            long instId = 80_002L;
            var start = env.formCoordinator.prepareStartSubmission("tenant-comp", instId, compiledV1, Map.of(
                    "applicant", "李雷",
                    "region", "OVERSEAS",
                    "items", List.of(Map.of("price", "100", "qty", 2))),
                    Map.of(), 88L);
            env.commitFormRevision(instId, "tenant-comp", "comp_exp", 1, start.revisionId(), 1L);
            env.addInstance(instId, "tenant-comp", v1.id(), 1, 0, 88L, start.summaryTitle(), start.projectedVariables());
            env.tokenRepo.save(instId, 1L, ExecutionToken.root(instId, "cs", v1.id(), 1));

            // ② 会签三方合并（不重叠字段成功，重叠字段 409）
            ExecutionGraphNode csNode = compiledV1.graph().node("cs").orElseThrow();
            var pA = env.formCoordinator.prepareTaskPatchSubmission("tenant-comp", instId, 7001L,
                    compiledV1, csNode, Map.of("comment", "财务核对OK"), start.revisionId(), false, 101L, List.of());
            var pB = env.formCoordinator.prepareTaskPatchSubmission("tenant-comp", instId, 7002L,
                    compiledV1, csNode, Map.of("items", List.of(Map.of("price", "250", "qty", 2))),
                    start.revisionId(), false, 102L, List.of());
            env.commitFormRevision(instId, "tenant-comp", "comp_exp", 1, pA.revisionId(), 2L);
            var mergedB = env.formCoordinator.reconcileInShard("tenant-comp", instId, 7002L,
                    compiledV1, csNode, pB, Map.of("items", List.of(Map.of("price", "250", "qty", 2))), 102L);
            assertEquals(0, new BigDecimal("500.00").compareTo((BigDecimal) mergedB.fullData().get("total")));
            assertEquals("财务核对OK", mergedB.fullData().get("comment"));

            var pConflict = env.formCoordinator.prepareTaskPatchSubmission("tenant-comp", instId, 7003L,
                    compiledV1, csNode, Map.of("comment", "冲突修改"), start.revisionId(), false, 103L, List.of());
            assertThrows(ExecutionTokenConflictException.class, () -> env.formCoordinator.reconcileInShard(
                    "tenant-comp", instId, 7003L, compiledV1, csNode, pConflict, Map.of("comment", "冲突修改"), 103L));

            // ③ 批量审批必填隔离：任务 8801 缺少必填 comment 返回 WF-1001，任务 8802 正常成功
            InMemoryRouteIndex routeIndex = new InMemoryRouteIndex();
            routeIndex.putTaskRoute(8801L, new RouteInfo(instId, 501L, instId));
            routeIndex.putTaskRoute(8802L, new RouteInfo(80_099L, 502L, 80_099L));
            CommandResolver resolver = cmd -> {
                if (Objects.equals(8801L, cmd.getTaskId())) {
                    throw new IllegalArgumentException("节点包含必填表单字段，请在审批页填写后提交（comment）");
                }
                return new com.workflow.resolver.ResolveResult(true, 80_099L, 502L);
            };
            try (BatchTaskApprovalService batch = new BatchTaskApprovalService(
                    resolver, routeIndex, new StubTaskRouteRepo())) {
                BatchConfirmResult batchRes = batch.execute(
                        ActionType.APPROVE, "comp-batch-1", List.of(8801L, 8802L), 101L, "批量通过", Map.of());
                assertEquals(1, batchRes.succeeded());
                assertEquals(1, batchRes.failed());
                assertEquals("WF-1001", batchRes.results().get(0).errorCode());
                assertTrue(batchRes.results().get(1).success());
            }

            // ④ v1 → v2 在途升级：自动从温层 form_data 回填 region="OVERSEAS" 并标记合规码待补录
            var upgraded = env.upgradeService.runUpgrade(v2.id(),
                    new UpgradeInstancesRequest(v1.id(), List.of(instId), false, "comp-upg-1"), 88L);
            assertEquals("COMPLETED", upgraded.status());
            assertEquals(v2.id(), env.tokenRepo.findById(instId).orElseThrow().token().processDefId());
            ChangeSet upgradeCs = env.pendingChangeStore.get(instId).orElseThrow();
            assertEquals("OVERSEAS", VariableCodec.decode(upgradeCs.getFormVarChanges().get("region").newValue()));
            assertEquals(List.of("complianceCode"), upgradeCs.getDefinitionRebindChange().pendingBackfillVars());

            // ⑤ 模拟 WAL 落盘后、DB 尚未刷入时宕机重启：从 FileWalRepository 完整重建 v2 绑定与回填变量
            ChangeSet walCs = new ChangeSet();
            walCs.setInstanceId(instId);
            walCs.replaceTokenSnapshot(ExecutionToken.root(instId, "cs", v2.id(), 2));
            walCs.setDefinitionRebindChange(new InstanceDefinitionRebindChange(
                    instId, v1.id(), 1, v2.id(), 2, List.of("complianceCode")));
            walCs.setFormRevisionChange(new FormRevisionChange(instId, "tenant-comp", "comp_exp", 1, pA.revisionId(), start.revisionId()));
            walCs.addFormVariableChange(new FormVariableChange("region", null, VariableCodec.encode("OVERSEAS"), null));
            walCs.freeze();
            wal.appendBatch(0, List.of(walCs));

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
                assertEquals(v2.id(), recoveredTokens.findById(instId).orElseThrow().token().processDefId());
                assertEquals(List.of("complianceCode"),
                        recoveredPending.get(instId).orElseThrow().getDefinitionRebindChange().pendingBackfillVars());
                assertEquals("OVERSEAS", VariableCodec.decode(
                        recoveredPending.get(instId).orElseThrow().getFormVarChanges().get("region").newValue()));
            }
        }
    }

    private static FormModels.FormSchema compositeSchema() {
        return new FormModels.FormSchema(List.of(
                new FormModels.FormFieldDef("applicant", "申请人", FormFieldType.TEXT, true, null, null, null,
                        List.of(), List.of(), null, null, null, null, null, null, false),
                new FormModels.FormFieldDef("region", "区域", FormFieldType.TEXT, false, null, null, null,
                        List.of(), List.of(), null, null, null, null, null, null, false),
                new FormModels.FormFieldDef("comment", "审批意见", FormFieldType.TEXTAREA, false, null, null, null,
                        List.of(), List.of(), null, null, null, null, null, null, false),
                new FormModels.FormFieldDef("items", "费用明细", FormFieldType.SUB_TABLE, true, null, null, null,
                        List.of(),
                        List.of(
                                new FormModels.FormSubColumnDef("price", "单价", FormFieldType.CURRENCY, true, 2, List.of(), null),
                                new FormModels.FormSubColumnDef("qty", "数量", FormFieldType.NUMBER, true, 0, List.of(), null),
                                new FormModels.FormSubColumnDef("memo", "备注", FormFieldType.TEXT, false, null, List.of(), null)),
                        20, null, null, null, null, null, true),
                new FormModels.FormFieldDef("total", "合计", FormFieldType.COMPUTED, false, null, null, 2,
                        List.of(), List.of(), null, null, null, "sum(items.price * items.qty)", null, null, false),
                new FormModels.FormFieldDef("files", "附件URL", FormFieldType.ATTACHMENT, false, null, null, null,
                        List.of(), List.of(), null, 5, 5L * 1024 * 1024, null, null, null, true)));
    }

    private static String processV1Dsl() {
        return """
                {
                  "startNodeKey": "start",
                  "variableMode": "USED_ONLY",
                  "startFormKey": "comp_exp",
                  "startFormVersion": 1,
                  "titleTemplate": "{{applicant}} 的复合报销 {{total}}",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    {
                      "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101],
                      "form": {
                        "defaultAccess": "READONLY",
                        "validateOnReject": false,
                        "fieldPermissions": {
                          "comment": { "access": "EDITABLE", "required": true },
                          "items": { "access": "EDITABLE" }
                        }
                      },
                      "edges": [{ "target": "gw1" }]
                    },
                    {
                      "key": "gw1", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "cs", "condition": "sum(items.price * items.qty) > 300" },
                        { "target": "end", "condition": "total <= 300" }
                      ]
                    },
                    {
                      "key": "cs", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [101, 102],
                      "form": {
                        "defaultAccess": "EDITABLE",
                        "fieldPermissions": { "applicant": { "access": "READONLY" } }
                      },
                      "edges": [{ "target": "end" }]
                    },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
    }

    private static String processV2Dsl() {
        return """
                {
                  "startNodeKey": "start",
                  "variableMode": "USED_ONLY",
                  "startFormKey": "comp_exp",
                  "startFormVersion": 1,
                  "declaredVariables": ["complianceCode"],
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    {
                      "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101],
                      "form": {
                        "defaultAccess": "READONLY",
                        "fieldPermissions": { "comment": { "access": "EDITABLE", "required": true } }
                      },
                      "edges": [{ "target": "gw1" }]
                    },
                    {
                      "key": "gw1", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "cs", "condition": "sum(items.price * items.qty) > 300" },
                        { "target": "end", "condition": "total <= 300" }
                      ]
                    },
                    {
                      "key": "cs", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [101, 102],
                      "form": { "defaultAccess": "EDITABLE" },
                      "edges": [{ "target": "gw" }]
                    },
                    {
                      "key": "gw", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "end", "condition": "region == 'OVERSEAS'" },
                        { "target": "end", "condition": "region != 'OVERSEAS'" }
                      ]
                    },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
    }

    // ---- self-contained test environment ----

    private final class Env {
        final AtomicLong ids = new AtomicLong(70_000L);
        final PendingChangeStore pendingChangeStore = new PendingChangeStore();
        final StubProcessDefRepo defRepo = new StubProcessDefRepo();
        final InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        final ProcessDefinitionService defService = new ProcessDefinitionService(defRepo, registry, compiler, ids::incrementAndGet);
        final StubFormDefMapper formDefMapper = new StubFormDefMapper();
        final StubFormDataMapper formDataMapper = new StubFormDataMapper();
        final FormDefinitionService formDefService = new FormDefinitionService(formDefMapper, ids::incrementAndGet, mapper);
        final FormDataService formDataService = new FormDataService(formDataMapper, pendingChangeStore, ids::incrementAndGet, mapper);
        final FormSubmissionCoordinator formCoordinator = new FormSubmissionCoordinator(formDefService, formDataService);
        final StubTaskMapper taskMapper = new StubTaskMapper();
        final StubInstanceMapper instanceMapper = new StubInstanceMapper();
        final StubReadMapper readMapper = new StubReadMapper(taskMapper.rows);
        final StubAuditMapper auditMapper = new StubAuditMapper();
        final StubDelegationRepo delegationRepo = new StubDelegationRepo();
        final StubUpgradeJobMapper jobMapper = new StubUpgradeJobMapper();
        final StubTokenRepo tokenRepo = new StubTokenRepo();
        final L1ExecutionTokenCache tokenCache = new L1ExecutionTokenCache(1000);
        final StubInstanceRepo instanceRepo = new StubInstanceRepo(instanceMapper);
        final InstanceQueryService queryService = new InstanceQueryService(tokenRepo, tokenCache, pendingChangeStore, instanceRepo);
        final TaskQueryController taskQueryController = new TaskQueryController(
                taskMapper, pendingChangeStore, instanceMapper, tokenRepo, registry, null);
        final MyWorkspaceController portal = new MyWorkspaceController(
                taskQueryController, readMapper, instanceMapper, auditMapper, pendingChangeStore, queryService);
        final KernelCommandSubmitter submitter = new KernelCommandSubmitter(
                new DefaultWorkflowKernel(c -> new com.workflow.runtime.node.NodeExecutionResult(new ChangeSet(), List.of())),
                tokenRepo, tokenCache, null, null, pendingChangeStore, registry, instanceRepo);
        final DefinitionUpgradeService upgradeService = new DefinitionUpgradeService(
                jobMapper, instanceMapper, defRepo, registry, compiler, submitter,
                formDefService, formDataService, ids::incrementAndGet, mapper);

        Env() {
            taskQueryController.setDelegationResolver(new DelegationResolver(delegationRepo));
            defService.setFormDefinitionService(formDefService);
            upgradeService.setPendingChangeStore(pendingChangeStore);
        }

        void commitFormRevision(long instId, String tenant, String formKey, int formVer, long revId, long lsn) {
            formDataMapper.batchCommitRevisions(List.of(revId));
            formDataMapper.batchUpsertHeads(List.of(new FormDataHeadEntity(instId, tenant, formKey, formVer, revId, lsn)));
        }

        void addInstance(long id, String tenant, long defId, int ver, int status, long startedBy,
                         String title, Map<String, Object> vars) {
            ProcessInstanceEntity e = new ProcessInstanceEntity(
                    id, defId, ver, status, startedBy, mapper.writeValueAsString(vars), LocalDateTime.now(), null);
            e.setTenantId(tenant);
            e.setSummaryTitle(title);
            instanceMapper.insertInstance(e);
        }

        void addTask(long id, long instId, long defId, long nodeId, long assignee, int status,
                     Long delegator, Long ruleId, Long peerId) {
            TaskInstanceEntity t = new TaskInstanceEntity();
            t.setId(id);
            t.setInstanceId(instId);
            t.setProcessDefId(defId);
            t.setNodeId(nodeId);
            t.setAssigneeId(assignee);
            t.setStatus(status);
            t.setDelegatorId(delegator);
            t.setDelegationRuleId(ruleId);
            t.setDelegationPeerTaskId(peerId);
            t.setCreatedAt(LocalDateTime.now());
            taskMapper.rows.put(id, t);
        }

        void addDelegationRule(long id, String tenant, long principal, long delegate) {
            delegationRepo.rules.add(new DelegationRule(
                    id, tenant, principal, delegate, null, List.of(ActionType.APPROVE),
                    true, LocalDateTime.now().minusHours(1), LocalDateTime.now().plusHours(1), true));
        }
    }

    private static final class StubTaskRouteRepo implements TaskRouteRepository {
        @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return null; }
        @Override public List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return List.of(); }
    }

    private static final class StubDelegationRepo implements DelegationRuleRepository {
        final List<DelegationRule> rules = new java.util.concurrent.CopyOnWriteArrayList<>();
        @Override public List<DelegationRule> findActiveByDelegate(String tenantId, long delegateUserId, LocalDateTime now) {
            return rules.stream().filter(r -> r.enabled() && r.tenantId().equals(tenantId) && r.delegateUserId() == delegateUserId).toList();
        }
        @Override public List<DelegationRule> findActiveByPrincipal(String tenantId, long principalUserId, LocalDateTime now) {
            return rules.stream().filter(r -> r.enabled() && r.tenantId().equals(tenantId) && r.principalUserId() == principalUserId).toList();
        }
        @Override public Optional<DelegationRule> findById(String tenantId, long id) {
            return rules.stream().filter(r -> r.tenantId().equals(tenantId) && r.id() == id).findFirst();
        }
        @Override public void save(DelegationRule rule) { rules.add(rule); }
        @Override public boolean disable(String tenantId, long id) { return false; }
        @Override public boolean enable(String tenantId, long id) { return false; }
        @Override public List<DelegationRule> list(String tenantId, Long principalUserId, Long delegateUserId, Long processDefId, Boolean enabled, int limit) { return List.of(); }
    }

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
        @Override public int updateDraft(FormDefinitionEntity e) { rows.put(e.getId(), e); return 1; }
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
        @Override public List<FormDataEntity> selectCommittedRange(String t, Long i, Long b, Long h) {
            return revs.values().stream().filter(e -> Objects.equals(i, e.getInstanceId())
                    && "COMMITTED".equals(e.getStatus())
                    && (b == null || e.getRevisionId() > b)
                    && (h == null || e.getRevisionId() <= h))
                    .sorted(Comparator.comparingLong(FormDataEntity::getRevisionId)).toList();
        }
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
        @Override public int insertJob(DefinitionUpgradeJobEntity e) { rows.put(e.getId(), e); return 1; }
        @Override public int claimOrReclaimExpiredLease(String t, Long id, LocalDateTime now, LocalDateTime exp) { return 1; }
        @Override public int updateJobResult(String t, Long id, String st, int tot, int ok, int fail, int inc, String json) {
            DefinitionUpgradeJobEntity e = rows.get(id);
            e.setStatus(st); e.setTotalCount(tot); e.setSucceededCount(ok);
            e.setFailedCount(fail); e.setIncompatibleCount(inc); e.setResultsJson(json);
            return 1;
        }
        @Override public DefinitionUpgradeJobEntity findById(String t, Long id) { return rows.get(id); }
        @Override public DefinitionUpgradeJobEntity findByJobKey(String t, String key) {
            return rows.values().stream().filter(x -> Objects.equals(t, x.getTenantId()) && Objects.equals(key, x.getJobKey())).findFirst().orElse(null);
        }
        @Override public List<DefinitionUpgradeJobEntity> listByTargetDefId(String t, Long targetId, int limit) { return List.copyOf(rows.values()); }
    }

    private static final class StubReadMapper implements TaskReadStateMapper {
        final Map<String, LocalDateTime> states = new ConcurrentHashMap<>();
        final Map<Long, TaskInstanceEntity> tasks;
        StubReadMapper(Map<Long, TaskInstanceEntity> tasks) { this.tasks = tasks; }
        @Override public int markRead(String tenantId, Long userId, Long taskId) {
            states.putIfAbsent(tenantId + ":" + userId + ":" + taskId, LocalDateTime.now());
            return 1;
        }
        @Override public int batchMarkRead(String tenantId, Long userId, List<Long> taskIds) {
            taskIds.forEach(id -> markRead(tenantId, userId, id));
            return taskIds.size();
        }
        @Override public List<TaskReadRow> selectReadStates(String tenantId, Long userId, List<Long> taskIds) {
            return taskIds.stream()
                    .filter(id -> states.containsKey(tenantId + ":" + userId + ":" + id))
                    .map(id -> new TaskReadRow(id, states.get(tenantId + ":" + userId + ":" + id)))
                    .toList();
        }
        @Override public long countReadPendingByUser(String tenantId, Long userId) {
            return tasks.values().stream()
                    .filter(t -> Objects.equals(userId, t.getAssigneeId()) && Objects.equals(0, t.getStatus()))
                    .filter(t -> states.containsKey(tenantId + ":" + userId + ":" + t.getId()))
                    .count();
        }
    }

    private static final class StubAuditMapper implements AuditLogMapper {
        @Override public int insert(AuditLogEntity entity) { return 1; }
        @Override public int batchInsert(List<AuditLogEntity> entities) { return entities.size(); }
        @Override public List<AuditLogEntity> findByInstanceId(Long instanceId, int limit) { return List.of(); }
        @Override public List<AuditLogEntity> findByInstanceIds(List<Long> instanceIds, int limit) { return List.of(); }
        @Override public List<AuditLogEntity> findDelegatedRecords(String tenantId, Long delegatorId, Long operatorId, Long ruleId, int limit) { return List.of(); }
        @Override public List<Long> findHandledTaskIdsByOperator(String tenantId, Long operatorId, Long beforeTaskId, int limit) { return List.of(); }
    }

    private static final class StubTaskMapper implements TaskInstanceMapper {
        final Map<Long, TaskInstanceEntity> rows = new ConcurrentHashMap<>();
        @Override public int insert(TaskInstanceEntity entity) { rows.put(entity.getId(), entity); return 1; }
        @Override public int batchInsert(List<TaskInstanceEntity> entities) { entities.forEach(this::insert); return entities.size(); }
        @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return rows.get(taskId); }
        @Override public List<ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return List.of(); }
        @Override public TaskInstanceEntity selectById(Long id) { return rows.get(id); }
        @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) {
            return rows.values().stream().filter(t -> Objects.equals(nodeId, t.getNodeId())).toList();
        }
        @Override public List<TaskInstanceEntity> selectByProcessDefId(Long defId, Long assigneeId, Integer status, Long beforeId, int limit) {
            return rows.values().stream().filter(t -> Objects.equals(defId, t.getProcessDefId())).limit(limit).toList();
        }
        @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) { return ids.stream().map(rows::get).filter(Objects::nonNull).toList(); }
        @Override public List<TaskInstanceEntity> selectByInstanceId(Long instId) {
            return rows.values().stream().filter(t -> Objects.equals(instId, t.getInstanceId())).toList();
        }
        @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) {
            return rows.values().stream().filter(t -> Objects.equals(assigneeId, t.getAssigneeId()))
                    .filter(t -> status == null || Objects.equals(status, t.getStatus())).limit(limit).toList();
        }
        @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) { return List.copyOf(rows.values()); }
        @Override public List<TaskInstanceEntity> selectHandledByAssignee(Long assigneeId, Long processDefId, Long beforeId, int limit) {
            return rows.values().stream().filter(t -> Objects.equals(assigneeId, t.getAssigneeId()))
                    .filter(t -> t.getStatus() != null && t.getStatus() != 0).limit(limit).toList();
        }
        @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) { return 0; }
        @Override public int updateStatusesIfVersionMatch(List<TaskStatusChange> items) { return 0; }
        @Override public int voidPendingByInstance(Long instanceId) { return 0; }
        @Override public int voidPendingByNode(Long nodeId) { return 0; }
        @Override public int voidPendingByNodeExcluding(Long nodeId, List<Long> excludeIds) { return 0; }
        @Override public int batchVoidPendingByNodesExcluding(List<?> items) { return 0; }
        @Override public int updateDelegationPeerTaskId(Long taskId, Long peerTaskId) { return 0; }
        @Override public int batchUpdateDelegationPeerTaskIds(List<PeerLinkUpdate> items) { return 0; }
        @Override public int batchVoidPendingByInstances(List<Long> instanceIds) { return 0; }
        @Override public List<StatusCountRow> countByStatus() { return List.of(); }
        @Override public long countPendingByAssignee(Long assigneeId) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(assigneeId, t.getAssigneeId()) && Objects.equals(0, t.getStatus()))
                    .count();
        }
        @Override public long countDelegatedPendingByAssignee(Long assigneeId) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(assigneeId, t.getAssigneeId())
                            && Objects.equals(0, t.getStatus())
                            && t.getDelegatorId() != null)
                    .count();
        }
    }

    private static class StubWorkflowInstanceMapper implements WorkflowInstanceMapper {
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
        @Override public List<ProcessInstanceEntity> findInstancesByIds(List<Long> ids) { return ids.stream().map(rows::get).filter(Objects::nonNull).toList(); }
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

    private static final class StubInstanceMapper extends StubWorkflowInstanceMapper {
    }

    private final class StubInstanceRepo implements WorkflowInstanceRepository {
        private final WorkflowInstanceMapper map;
        StubInstanceRepo(WorkflowInstanceMapper map) { this.map = map; }
        @Override public void saveInstance(WorkflowInstanceView i) { }
        @Override public void saveCurrentNode(CurrentNodeView c) { }
        @Override public void appendRecord(WorkflowRecordView r) { }
        @Override public Optional<WorkflowInstanceView> findById(Long id) {
            return map.findInstanceById(id).map(e -> {
                Map<String, Object> vars = new LinkedHashMap<>();
                if (e.getVariablesJson() != null && !e.getVariablesJson().isBlank()) {
                    try { vars.putAll(mapper.readValue(e.getVariablesJson(), new TypeReference<>() { })); }
                    catch (Exception ignored) { }
                }
                return new WorkflowInstanceView(e.getId(), e.getProcessDefId(), e.getProcessDefVersion(), e.getId(),
                        Objects.equals(0, e.getStatus()) ? "RUNNING" : "COMPLETED", e.getStartedBy(), vars,
                        e.getStartedAt(), e.getFinishedAt(), e.getParentProcessInstanceId(), e.getParentActivityId(),
                        e.getSubProcessDepth() == null ? 0 : e.getSubProcessDepth(), e.getBusinessKey(), e.getSummaryTitle());
            });
        }
        @Override public List<CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
        @Override public List<WorkflowRecordView> findRecords(Long id) { return List.of(); }
    }

    private static final class StubTokenRepo implements ExecutionTokenRepository {
        final Map<Long, StoredExecutionToken> byId = new ConcurrentHashMap<>();
        final Map<Long, Long> instByToken = new ConcurrentHashMap<>();
        @Override public void save(Long instanceId, long lsn, ExecutionToken token) {
            instByToken.put(token.tokenId(), instanceId);
            byId.put(token.tokenId(), new StoredExecutionToken(instanceId, lsn, token, LocalDateTime.now()));
        }
        @Override public boolean saveIfNewer(Long instanceId, long lsn, ExecutionToken token) {
            save(instanceId, lsn, token);
            return true;
        }
        @Override public Optional<StoredExecutionToken> findById(Long id) { return Optional.ofNullable(byId.get(id)); }
        @Override public List<StoredExecutionToken> findByInstanceId(Long instId) {
            return byId.entrySet().stream().filter(e -> Objects.equals(instId, instByToken.get(e.getKey())))
                    .map(Map.Entry::getValue).toList();
        }
    }
}
