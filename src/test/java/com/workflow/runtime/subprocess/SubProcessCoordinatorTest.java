/** 模块说明：验证子流程协调器的完成条件判定、目标解析、深度限制与变量回写。 */
package com.workflow.runtime.subprocess;

import com.workflow.api.dto.Command;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.SubProcessLaunchChange;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.SubProcessCompletionCondition;
import com.workflow.common.enums.SubProcessErrorPolicy;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.instance.StartSubProcessRequest;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.FormVariableEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.SubProcessRelationEntity;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubProcessCoordinatorTest {

    /** 父定义：start -> sub(subProcessKeys=[childFlow], ALL) -> end；子定义：start -> end。 */
    private static final String PARENT_DEF = """
            {"processDefId":100,"version":1,"startNodeKey":"start",
             "nodes":[
               {"key":"start","type":"START","edges":[{"target":"sub"}]},
               {"key":"sub","type":"SUBPROCESS","subProcessKeys":["childFlow"],"completionCondition":"ALL",
                "onErrorPolicy":"WAIT","writebackVariables":["result"],"edges":[{"target":"end"}]},
               {"key":"end","type":"END"}
             ]}
            """;

    private final InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
    private final InMemoryRelationMapper relationMapper = new InMemoryRelationMapper();
    private final AtomicLong childIds = new AtomicLong(5000L);
    private SubProcessCoordinator coordinator;
    private WorkflowInstanceView parentView;

    @BeforeEach
    /** 方法说明：注册父子流程定义并装配子流程协调器与内存父子关系表。 */
    void setUp() {
        registry.registerJson(PARENT_DEF);
        registry.registerJson("""
                {"processDefId":200,"version":1,"startNodeKey":"start",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"end"}]},{"key":"end","type":"END"}]}
                """);
        ProcessDefinitionRepository defRepo = new ProcessDefinitionRepository() {
            private final Map<Long, ProcessDefinitionEntity> byId = new ConcurrentHashMap<>();

            /** 方法说明：保存记录到内存仓库（测试替身）。 */
            @Override public void save(ProcessDefinitionEntity entity) { byId.put(entity.getId(), entity); }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.ofNullable(byId.get(id)); }
            /** 方法说明：按流程 key 与版本查询定义（测试替身）。 */
            @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) { return Optional.empty(); }
            /** 方法说明：按流程 key 查询最新有效定义（测试替身）。 */
            @Override public Optional<ProcessDefinitionEntity> findLatestActiveByKey(String keyName) {
                if ("childFlow".equals(keyName)) {
                    ProcessDefinitionEntity e = new ProcessDefinitionEntity();
                    e.setId(200L);
                    e.setKeyName("childFlow");
                    e.setVersion(1);
                    return Optional.of(e);
                }
                return Optional.empty();
            }
            /** 方法说明：查询全部流程定义（测试替身返回内存副本）。 */
            @Override public List<ProcessDefinitionEntity> findAll() { return new ArrayList<>(byId.values()); }
            /** 方法说明：返回流程定义下一个版本号（测试替身固定为 1）。 */
            @Override public int getNextVersion(String keyName) { return 1; }
        };
        coordinator = new SubProcessCoordinator(
                defRepo, registry, new SubProcessResolverRegistry(), relationMapper,
                new com.workflow.instance.WorkflowInstanceRepository() {
                    /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
                    @Override public void saveInstance(WorkflowInstanceView instance) { }
                    /** 方法说明：保存实例当前节点（测试替身）。 */
                    @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView node) { }
                    /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
                    @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
                    /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
                    @Override public Optional<WorkflowInstanceView> findById(Long id) {
                        if (id.equals(9001L)) {
                            return Optional.of(new WorkflowInstanceView(
                                    id, 100L, 1, 1L, "RUNNING", 88L,
                                    Map.of("result", "child-result"), LocalDateTime.now(), null));
                        }
                        return Optional.of(new WorkflowInstanceView(
                                id, 200L, 1, id + 1L, "RUNNING", 88L,
                                Map.of("result", "child-result"), LocalDateTime.now(), null));
                    }
                    /** 方法说明：查询实例当前节点列表（测试替身）。 */
                    @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
                    /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
                    @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
                },
                new InMemoryFormVariableMapper(),
                childIds::incrementAndGet, 8, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        parentView = new WorkflowInstanceView(
                7001L, 100L, 1, 7002L, "RUNNING", 88L, Map.of(), LocalDateTime.now(), null);
    }

    @Test
    /** 方法说明：prepareLaunches 解析静态 key、生成子实例 ID 并登记 CREATED 关系。 */
    void prepareLaunchesResolvesKeysAndRegistersRelations() {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(7001L);
        changeSet.addSubProcessLaunch(new SubProcessLaunchChange("sub", 8));
        ExecutionToken parent = ExecutionToken.root(7002L, "sub", 100L, 1);

        List<StartSubProcessRequest> pending = coordinator.prepareLaunches(
                changeSet, parent, parentView, Map.of("amount", 12));

        assertEquals(1, pending.size());
        assertEquals(5001L, pending.getFirst().instanceId());
        assertEquals(200L, pending.getFirst().processDefId());
        assertEquals(7001L, pending.getFirst().parentInstanceId());
        assertEquals(1, changeSet.getSubProcessRelationChanges().size());
        assertEquals("CREATED", changeSet.getSubProcessRelationChanges().getFirst().status());
        // 父 Token 快照必须以 WAITING 覆盖，保证挂起语义可持久化
        assertEquals(TokenState.WAITING, changeSet.getTokenSnapshots().getFirst().tokenState());
    }

    @Test
    /** 方法说明：并行网关下某条子分支进入 SUBPROCESS 时，仅挂起该分支并绑定其 tokenId，绝不误挂其他审批分支。 */
    void prepareLaunchesBindsExactParallelBranchTokenAndLeavesOtherBranchesActive() {
        registry.registerJson("""
                {"processDefId":101,"version":1,"startNodeKey":"start",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"gw"}]},
                   {"key":"gw","type":"PARALLEL_GATEWAY","edges":[{"target":"approve"},{"target":"sub"}]},
                   {"key":"approve","type":"APPROVAL","strategy":"OR_SIGN","assignees":[77],"edges":[{"target":"end"}]},
                   {"key":"sub","type":"SUBPROCESS","subProcessKeys":["childFlow"],"edges":[{"target":"end"}]},
                   {"key":"end","type":"END"}]}
                """);
        ExecutionToken branch1Approve = ExecutionToken.child(101L, 100L, "approve",
                com.workflow.runtime.model.ScopeType.ROOT, 101L, 1);
        ExecutionToken branch2Sub = ExecutionToken.child(102L, 100L, "sub",
                com.workflow.runtime.model.ScopeType.ROOT, 101L, 1);
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(7001L);
        changeSet.addTokenSnapshot(branch1Approve);
        changeSet.addTokenSnapshot(branch2Sub);
        changeSet.addSubProcessLaunch(new SubProcessLaunchChange("sub", 8, 102L));
        WorkflowInstanceView parallelParentView = new WorkflowInstanceView(
                7001L, 101L, 1, 100L, "RUNNING", 88L, Map.of(), LocalDateTime.now(), null);

        // 传入 branch1 作为 result.token()（模拟 ParallelGateway 返回第一个分支为主 Token）
        List<StartSubProcessRequest> pending = coordinator.prepareLaunches(
                changeSet, branch1Approve, parallelParentView, Map.of());

        assertEquals(1, pending.size());
        long expectedSubNodeId = com.workflow.common.NodeIdCodec.nodeIdFor(102L, "sub");
        assertEquals(102L, pending.getFirst().parentTokenId());
        assertEquals(expectedSubNodeId, pending.getFirst().parentActivityId());
        var rel = changeSet.getSubProcessRelationChanges().getFirst();
        assertEquals(102L, rel.parentTokenId());
        assertEquals(expectedSubNodeId, rel.parentNodeId());

        java.util.Map<Long, ExecutionToken> finalById = new java.util.LinkedHashMap<>();
        changeSet.getTokenSnapshots().forEach(t -> finalById.put(t.tokenId(), t));
        assertEquals(TokenState.WAITING, finalById.get(102L).tokenState(), "子流程所在分支应置 WAITING");
        assertEquals(TokenState.ACTIVE, finalById.get(101L).tokenState(), "并行审批分支必须保持 ACTIVE");
    }

    @Test
    /** 方法说明：超过最大嵌套深度时在 WAL 前抛错，拒绝父命令不产生孤儿挂起。 */
    void rejectsLaunchBeyondMaxDepth() {
        SubProcessCoordinator deepCoordinator = new SubProcessCoordinator(
                coordinator.definitionRepositoryForTest(), registry, new SubProcessResolverRegistry(),
                relationMapper, new com.workflow.instance.WorkflowInstanceRepository() {
                    /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
                    @Override public void saveInstance(WorkflowInstanceView instance) { }
                    /** 方法说明：保存实例当前节点（测试替身）。 */
                    @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView node) { }
                    /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
                    @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
                    /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
                    @Override public Optional<WorkflowInstanceView> findById(Long id) { return Optional.empty(); }
                    /** 方法说明：查询实例当前节点列表（测试替身）。 */
                    @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
                    /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
                    @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
                }, null, childIds::incrementAndGet, 1, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        WorkflowInstanceView nested = new WorkflowInstanceView(
                7001L, 100L, 1, 7002L, "RUNNING", 88L, Map.of(), LocalDateTime.now(), null,
                6001L, 555L, 1);
        ChangeSet changeSet = new ChangeSet();
        changeSet.addSubProcessLaunch(new SubProcessLaunchChange("sub", 8));

        assertThrows(IllegalArgumentException.class, () -> deepCoordinator.prepareLaunches(
                changeSet, ExecutionToken.root(7002L, "sub", 100L, 1), nested, Map.of()));
    }

    @Test
    /** 方法说明：多节点恢复扫描只补启动"父实例归属本节点"的孤儿——防止多节点重复补启动
     * 同一子实例（重复建任务）。他节点归属的孤儿必须跳过。 */
    void reconcileOrphansOnlyStartsLocallyOwnedParents() {
        SubProcessRelationEntity local = relation(5001L, "CREATED");      // parent=7001（本节点）
        SubProcessRelationEntity foreign = relation(5002L, "CREATED");
        foreign.setParentInstanceId(8001L);                                // 他节点归属
        relationMapper.seed(local);
        relationMapper.seed(foreign);
        WorkflowInstanceService service = org.mockito.Mockito.mock(WorkflowInstanceService.class);
        coordinator.setWorkflowInstanceService(service);
        // 归属桩：仅 7001 归本节点（nodeCount=2 模拟多节点部署）
        coordinator.setShardOwnership(new com.workflow.runtime.ownership.ShardOwnership() {
            /** 方法说明：计算实例所属分片键（分片归属测试桩）。 */
            @Override public int shardOf(long instanceId) { return 0; }
            /** 方法说明：计算分片所属节点编号（分片归属测试桩）。 */
            @Override public int ownerNodeOfShard(int shardKey) { return 0; }
            /** 方法说明：判断实例是否归属本节点（分片归属测试桩）。 */
            @Override public boolean isLocalOwner(long instanceId) { return instanceId == 7001L; }
            /** 方法说明：返回分片总数（分片归属测试桩）。 */
            @Override public int shardCount() { return 4096; }
            /** 方法说明：返回本节点编号（分片归属测试桩）。 */
            @Override public int nodeId() { return 0; }
            /** 方法说明：返回节点总数（分片归属测试桩）。 */
            @Override public int nodeCount() { return 2; }
        });

        coordinator.reconcileOrphans();

        org.mockito.ArgumentCaptor<StartSubProcessRequest> captor =
                org.mockito.ArgumentCaptor.forClass(StartSubProcessRequest.class);
        org.mockito.Mockito.verify(service, org.mockito.Mockito.times(1))
                .startSubProcessInstance(captor.capture());
        assertEquals(5001L, captor.getValue().instanceId(), "只应补启动本节点归属的孤儿");
    }

    @Test
    /** 方法说明：启动恢复扫描——"子实例已终态但关系仍 CREATED"必须补投恢复命令。
     * 这是事件派发停摆/Outbox 积压时父流程恢复的兜底路径（重启自愈）。 */
    void reconcileOrphansResubmitsResumeForTerminalChild() {
        relationMapper.seed(relation(5001L, "CREATED"));
        relationMapper.markChildTerminal(5001L);
        CapturingResolver resolver = new CapturingResolver();
        coordinator.setCommandResolver(resolver);

        coordinator.reconcileOrphans();

        assertEquals(1, resolver.submitted.size(), "应补投一条恢复命令");
        com.workflow.api.dto.Command resume = resolver.submitted.getFirst();
        assertEquals("sub-resume-recover-5001", resume.getCommandId());
        assertEquals(7001L, resume.getInstanceId());
        assertEquals(com.workflow.common.enums.ActionType.SUB_PROCESS_RESUME, resume.getAction());
    }

    @Test
    /** 方法说明：动态解析器按变量上下文解析目标，未配置解析器时使用静态 keys。 */
    void resolvesKeysViaResolverSpiOrStaticConfig() {
        SubProcessResolverRegistry resolvers = new SubProcessResolverRegistry();
        resolvers.register("byCategory", ctx ->
                "special".equals(ctx.variable("category"))
                        ? List.of("childFlow") : List.of());
        SubProcessCoordinator dynamicCoordinator = new SubProcessCoordinator(
                coordinator.definitionRepositoryForTest(), registry, resolvers, relationMapper,
                new com.workflow.instance.WorkflowInstanceRepository() {
                    /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
                    @Override public void saveInstance(WorkflowInstanceView instance) { }
                    /** 方法说明：保存实例当前节点（测试替身）。 */
                    @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView node) { }
                    /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
                    @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
                    /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
                    @Override public Optional<WorkflowInstanceView> findById(Long id) { return Optional.empty(); }
                    /** 方法说明：查询实例当前节点列表（测试替身）。 */
                    @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
                    /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
                    @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
                }, null, childIds::incrementAndGet, 8, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        registry.registerJson("""
                {"processDefId":300,"version":1,"startNodeKey":"start",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"sub"}]},
                   {"key":"sub","type":"SUBPROCESS","subProcessResolver":"byCategory","edges":[{"target":"end"}]},
                   {"key":"end","type":"END"}]}
                """);
        ChangeSet hit = new ChangeSet();
        hit.addSubProcessLaunch(new SubProcessLaunchChange("sub", 8));
        List<StartSubProcessRequest> pending = dynamicCoordinator.prepareLaunches(
                hit, ExecutionToken.root(7002L, "sub", 300L, 1),
                new WorkflowInstanceView(7001L, 300L, 1, 7002L, "RUNNING", 88L,
                        Map.of("category", "special"), LocalDateTime.now(), null),
                Map.of("category", "special"));
        assertEquals(1, pending.size());
        // 解析器返回空 = 本次不启动子流程（父流程后续由推进命令继续）
        ChangeSet miss = new ChangeSet();
        miss.addSubProcessLaunch(new SubProcessLaunchChange("sub", 8));
        assertEquals(0, dynamicCoordinator.prepareLaunches(
                miss, ExecutionToken.root(7002L, "sub", 300L, 1),
                new WorkflowInstanceView(7001L, 300L, 1, 7002L, "RUNNING", 88L,
                        Map.of("category", "other"), LocalDateTime.now(), null),
                Map.of("category", "other")).size());
    }

    @Test
    /** 方法说明：ALL 条件——全部子流程 COMPLETED 才满足，异常终止按 WAIT 不计入。 */
    void allConditionRequiresAllCompleted() {
        relationMapper.seed(relation(5001L, "CREATED"));
        relationMapper.seed(relation(5002L, "CREATED"));

        // 第一个完成：ALL 未满足，父流程继续挂起（关系终态仍需持久化记录）
        var first = coordinator.prepareResume(resume(5001L, "COMPLETED"), parentView);
        assertTrue(first.keepWaiting());
        assertEquals("", first.moveTo());
        assertTrue(first.terminalRelation() != null);

        // 第二个完成：ALL 满足，父流程恢复并移动到下一节点
        relationMapper.markTerminal(5001L, "COMPLETED", LocalDateTime.now());
        var second = coordinator.prepareResume(resume(5002L, "COMPLETED"), parentView);
        assertFalse(second.keepWaiting());
        assertEquals("end", second.moveTo());

        // 异常终止 + WAIT 策略：不计入完成 → 父流程继续挂起
        InMemoryRelationMapper mapper = new InMemoryRelationMapper();
        mapper.seed(relation(5003L, "CREATED"));
        SubProcessCoordinator waitCoordinator = new SubProcessCoordinator(
                coordinator.definitionRepositoryForTest(), registry, new SubProcessResolverRegistry(),
                mapper, new com.workflow.instance.WorkflowInstanceRepository() {
                    /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
                    @Override public void saveInstance(WorkflowInstanceView instance) { }
                    /** 方法说明：保存实例当前节点（测试替身）。 */
                    @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView node) { }
                    /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
                    @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
                    /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
                    @Override public Optional<WorkflowInstanceView> findById(Long id) { return Optional.empty(); }
                    /** 方法说明：查询实例当前节点列表（测试替身）。 */
                    @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
                    /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
                    @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
                }, null, childIds::incrementAndGet, 8, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        var failed = waitCoordinator.prepareResume(resume(5003L, "TERMINATED"), parentView);
        assertEquals("", failed.moveTo());
        assertFalse(failed.terminateParent());
    }

    @Test
    /** 方法说明：关系尚未落库（父侧启动 ChangeSet 异步刷盘窗口）时，prepareResume 不永久放弃，
     *  返回空决策让父流程保持等待，并安排延迟重试投递恢复命令；关系落库后重试即成功。 */
    void missingRelationSchedulesResumeRetry() throws InterruptedException {
        // 故意不 seed 关系：模拟子流程极快完成、父侧启动 ChangeSet 尚未刷盘的竞态窗口
        CapturingResolver resolver = new CapturingResolver();
        coordinator.setCommandResolver(resolver);

        var decision = coordinator.prepareResume(resume(5001L, "COMPLETED"), parentView);

        // ① 空决策：父流程不移动、不终止（Token 已在 launch 时置 WAITING，保持挂起）
        assertEquals("", decision.moveTo());
        assertFalse(decision.terminateParent());
        assertTrue(resolver.submitted.isEmpty(), "首次恢复找不到关系时不应立即投递业务命令");

        // ② 等退避后（150ms×1 + 缓冲）重试命令被投递到父流程分片
        long deadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < deadline && resolver.submitted.isEmpty()) {
            Thread.sleep(20);
        }
        assertFalse(resolver.submitted.isEmpty(), "关系未落库时应安排恢复重试");
        Command retry = resolver.submitted.getFirst();
        assertEquals(ActionType.SUB_PROCESS_RESUME, retry.getAction());
        assertEquals(7001L, retry.getInstanceId());
        assertEquals(1, retry.getExtra().get("subProcessResumeRetryCount"));
        assertTrue(retry.getCommandId() != null && retry.getCommandId().startsWith("sub-resume-retry-"),
                "重试命令必须使用新 commandId 以避开幂等守卫");

        // ③ 关系落库（模拟父侧 ChangeSet 刷盘完成）后，同一子流程的恢复正常推进到 end
        relationMapper.seed(relation(5001L, "CREATED"));
        var success = coordinator.prepareResume(resume(5001L, "COMPLETED"), parentView);
        assertEquals("end", success.moveTo());
    }

    @Test
    /** 方法说明：ANY 条件——默认达标放行后同时产出待取消的兄弟子流程关系与子实例 ID 列表。 */
    void anyConditionResumesOnFirstCompletion() {
        relationMapper.seed(relationAny(5001L, "CREATED"));
        relationMapper.seed(relationAny(5002L, "CREATED"));

        var decision = coordinator.prepareResume(resume(5001L, "COMPLETED"), parentView);

        assertEquals("end", decision.moveTo());
        assertFalse(decision.terminateParent());
        assertEquals(List.of(5002L), decision.siblingChildIdsToCancel());
        assertEquals(1, decision.canceledSiblingRelations().size());
        assertEquals("CANCELED", decision.canceledSiblingRelations().getFirst().status());
    }

    @Test
    /** 方法说明：节点显式关闭 cancelRemainingOnComplete=false 时，ANY 放行不取消剩余兄弟子流程。 */
    void anyConditionKeepsSiblingsWhenCancelRemainingDisabled() {
        String parentJson = """
                {"processDefId":100,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"sub"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["childFlow","childFlow"],"completionCondition":"ANY","cancelRemainingOnComplete":false,"edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;
        var localRegistry = new InMemoryProcessDefinitionRegistry();
        localRegistry.register(new com.workflow.definition.compiler.JsonDefinitionCompiler().compileArtifacts(parentJson));
        var localMapper = new InMemoryRelationMapper();
        localMapper.seed(relationAny(5001L, "CREATED"));
        localMapper.seed(relationAny(5002L, "CREATED"));
        SubProcessCoordinator localCoordinator = new SubProcessCoordinator(
                coordinator.definitionRepositoryForTest(), localRegistry, new SubProcessResolverRegistry(),
                localMapper, com.workflow.TestDoubles.workflowInstanceRepository(), null,
                new AtomicLong(6000L)::incrementAndGet, 8,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        try {
            var decision = localCoordinator.prepareResume(resume(5001L, "COMPLETED"), parentView);
            assertEquals("end", decision.moveTo());
            assertTrue(decision.siblingChildIdsToCancel().isEmpty());
            assertTrue(decision.canceledSiblingRelations().isEmpty());
        } finally {
            localCoordinator.close();
        }
    }

    @Test
    /** 方法说明：M_OF_N 条件——达到 M 个完成才恢复并取消第 3 个在途兄弟；已标记 CANCELED 的迟到回调被忽略。 */
    void mOfNConditionRequiresCount() {
        relationMapper.seed(relationMOfN(5001L, "CREATED"));
        relationMapper.seed(relationMOfN(5002L, "CREATED"));
        relationMapper.seed(relationMOfN(5003L, "CREATED"));

        var first = coordinator.prepareResume(resume(5001L, "COMPLETED"), parentView);
        assertEquals("", first.moveTo());
        assertTrue(first.siblingChildIdsToCancel().isEmpty());
        relationMapper.markTerminal(5001L, "COMPLETED", LocalDateTime.now());
        var second = coordinator.prepareResume(resume(5002L, "COMPLETED"), parentView);
        assertEquals("end", second.moveTo());
        assertEquals(List.of(5003L), second.siblingChildIdsToCancel());

        // 模拟 5003 已被标记为 CANCELED，其迟到完成回调必须被忽略
        relationMapper.markTerminal(5003L, "CANCELED", LocalDateTime.now());
        var late = coordinator.prepareResume(resume(5003L, "COMPLETED"), parentView);
        assertEquals("", late.moveTo());
        assertTrue(late.terminalRelation() == null);
    }

    @Test
    /** 方法说明：TERMINATE_PARENT 策略——任一子流程异常终止时父流程整体终止。 */
    void terminateParentPolicyStopsParentOnAnyFailure() {
        InMemoryRelationMapper mapper = new InMemoryRelationMapper();
        mapper.seed(relationPolicy(5001L, SubProcessErrorPolicy.TERMINATE_PARENT, "CREATED"));
        mapper.seed(relationPolicy(5002L, SubProcessErrorPolicy.TERMINATE_PARENT, "CREATED"));
        SubProcessCoordinator policyCoordinator = new SubProcessCoordinator(
                coordinator.definitionRepositoryForTest(), registry, new SubProcessResolverRegistry(),
                mapper, new com.workflow.instance.WorkflowInstanceRepository() {
                    /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
                    @Override public void saveInstance(WorkflowInstanceView instance) { }
                    /** 方法说明：保存实例当前节点（测试替身）。 */
                    @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView node) { }
                    /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
                    @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
                    /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
                    @Override public Optional<WorkflowInstanceView> findById(Long id) { return Optional.empty(); }
                    /** 方法说明：查询实例当前节点列表（测试替身）。 */
                    @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
                    /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
                    @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
                }, null, childIds::incrementAndGet, 8, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());

        var decision = policyCoordinator.prepareResume(resume(5001L, "TERMINATED"), parentView);

        assertTrue(decision.terminateParent());
        assertEquals("", decision.moveTo());
    }

    @Test
    /** 方法说明：CONTINUE 策略——异常终止视为结束，ALL 条件可满足。 */
    void continuePolicyCountsTerminatedAsCompleted() {
        InMemoryRelationMapper mapper = new InMemoryRelationMapper();
        mapper.seed(relationPolicy(5001L, SubProcessErrorPolicy.CONTINUE, "CREATED"));
        SubProcessCoordinator policyCoordinator = new SubProcessCoordinator(
                coordinator.definitionRepositoryForTest(), registry, new SubProcessResolverRegistry(),
                mapper, new com.workflow.instance.WorkflowInstanceRepository() {
                    /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
                    @Override public void saveInstance(WorkflowInstanceView instance) { }
                    /** 方法说明：保存实例当前节点（测试替身）。 */
                    @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView node) { }
                    /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
                    @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
                    /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
                    @Override public Optional<WorkflowInstanceView> findById(Long id) { return Optional.empty(); }
                    /** 方法说明：查询实例当前节点列表（测试替身）。 */
                    @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
                    /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
                    @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
                }, null, childIds::incrementAndGet, 8, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());

        var decision = policyCoordinator.prepareResume(resume(5001L, "TERMINATED"), parentView);

        assertEquals("end", decision.moveTo());
        assertFalse(decision.terminateParent());
    }

    @Test
    /** 方法说明：子流程任务退回/跳转到主流程的判定——目标在子定义内不算（子流程内跳转）；
     * 目标只在父定义中才算，返回父目标 key；无父子关系返回 null。 */
    void resolveParentReturnTargetDistinguishesChildAndParentNodes() {
        // 父实例 9001（stub 中绑定父定义 100：start/sub/end），子实例 9002
        SubProcessRelationEntity relation = relation(9002L, "CREATED");
        relation.setParentInstanceId(9001L);
        relationMapper.seed(relation);
        // 子定义 200 的节点：start/end；父定义 100 的节点：start/sub/end
        assertEquals(null, coordinator.resolveParentReturnTarget(9002L, "end", childDefinition()),
                "目标在子定义内 → 子流程内部跳转");
        assertEquals("sub", coordinator.resolveParentReturnTarget(9002L, "sub", childDefinition()),
                "目标只在父定义中 → 退回/跳转到主流程");
        assertEquals(null, coordinator.resolveParentReturnTarget(9002L, "unknown", childDefinition()),
                "两边都不存在 → 非法目标交给原有报错路径");
        assertEquals(null, coordinator.resolveParentReturnTarget(9999L, "sub", childDefinition()),
                "无父子关系 → 与主流程无关");
    }

    @Test
    /** 方法说明：显式退回/跳转到主流程时，父目标节点优先于完成条件（ALL 未满足也移动）。 */
    void parentReturnTargetOverridesCompletionCondition() {
        relationMapper.seed(relation(5001L, "CREATED"));
        Command resume = resume(5001L, "TERMINATED");
        resume.getExtra().put(SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET, "sub");

        var decision = coordinator.prepareResume(resume, parentView);

        assertFalse(decision.keepWaiting());
        assertEquals("sub", decision.moveTo(), "父目标节点必须覆盖默认下一跳");
    }

    @Test
    /** 方法说明：子流程因跨流程跳审(JUMP_TO_NODE)置为 CANCELED 时，携带 parentTargetNodeKey 的 TERMINATED 回调不得被抑制。 */
    void parentReturnTargetNotSuppressedWhenChildCanceledByJump() {
        var manager = new com.workflow.runtime.cache.NodeStateContainerManager(100, null, null);
        manager.publishStatus(5001L, "CANCELED");
        coordinator.setNodeStateContainerManager(manager);
        relationMapper.seed(relation(5001L, "CREATED"));

        Command resume = resume(5001L, "TERMINATED");
        resume.getExtra().put(SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET, "approval_6");

        var decision = coordinator.prepareResume(resume, parentView);

        assertFalse(decision.keepWaiting());
        assertFalse(decision.terminateParent());
        assertEquals("approval_6", decision.moveTo(), "跨流程跳审回调应正常唤醒父流程并跳转至目标节点");
    }

    @Test
    /** 方法说明：即使异常策略为 TERMINATE_PARENT，子流程显式跳审/退回主流程仍优先跳转到目标节点而非终止父流程。 */
    void parentReturnTargetOverridesTerminateParentErrorPolicy() {
        relationMapper.seed(relationPolicy(5001L, SubProcessErrorPolicy.TERMINATE_PARENT, "CREATED"));

        Command resume = resume(5001L, "TERMINATED");
        resume.getExtra().put(SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET, "approval_6");

        var decision = coordinator.prepareResume(resume, parentView);

        assertFalse(decision.keepWaiting());
        assertFalse(decision.terminateParent(), "显式返回主流程节点优先于 TERMINATE_PARENT 异常策略");
        assertEquals("approval_6", decision.moveTo());
    }

    @Test
    /** 方法说明：子流程被撤回取消后，无 parentTargetNodeKey 的旧 COMPLETED 回调仍必须被抑制。 */
    void staleCompletedCallbackStillSuppressedWhenChildCanceledByRecall() {
        var manager = new com.workflow.runtime.cache.NodeStateContainerManager(100, null, null);
        manager.publishStatus(5001L, "CANCELED");
        coordinator.setNodeStateContainerManager(manager);
        relationMapper.seed(relation(5001L, "CREATED"));

        Command resume = resume(5001L, "COMPLETED");

        var decision = coordinator.prepareResume(resume, parentView);

        assertEquals(null, decision.terminalRelation(), "旧 COMPLETED 回调仍应被抑制");
        assertEquals("", decision.moveTo());
        assertFalse(decision.terminateParent());
    }

    @Test
    /** 方法说明：关系已进入任一终态（完成/终止/失败/取消/撤回）后，重复或迟到回调必须返回空决策，
     *  不重复计数、不产生兄弟取消、不回写变量。 */
    void terminalRelationCallbackIsIgnoredIdempotently() {
        for (String terminalStatus : List.of("COMPLETED", "TERMINATED", "FAILED", "CANCELED", "RECALLED")) {
            InMemoryRelationMapper mapper = new InMemoryRelationMapper();
            mapper.seed(relation(5001L, terminalStatus));
            mapper.seed(relation(5002L, "CREATED"));
            SubProcessCoordinator local = new SubProcessCoordinator(
                    coordinator.definitionRepositoryForTest(), registry, new SubProcessResolverRegistry(),
                    mapper, new com.workflow.instance.WorkflowInstanceRepository() {
                        /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
                        @Override public void saveInstance(WorkflowInstanceView instance) { }
                        /** 方法说明：保存实例当前节点（测试替身）。 */
                        @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView node) { }
                        /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
                        @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
                        /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
                        @Override public Optional<WorkflowInstanceView> findById(Long id) { return Optional.empty(); }
                        /** 方法说明：查询实例当前节点列表（测试替身）。 */
                        @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
                        /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
                        @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
                    }, new InMemoryFormVariableMapper(), childIds::incrementAndGet, 8,
                    tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());

            var decision = local.prepareResume(resume(5001L, "COMPLETED"), parentView);

            assertEquals(null, decision.terminalRelation(), "终态关系 " + terminalStatus + " 应忽略重复回调");
            assertEquals("", decision.moveTo());
            assertFalse(decision.terminateParent());
            assertTrue(decision.writebackVariables().isEmpty());
            assertTrue(decision.canceledSiblingRelations().isEmpty());
            assertTrue(decision.siblingChildIdsToCancel().isEmpty());
            assertEquals("CREATED", mapper.findByChildInstance(5002L).getStatus(),
                    "重复回调不得误取消同节点兄弟关系");
        }
    }

    @Test
    /** 方法说明：模拟 JVM 重启后 childInstances 内存缓存为空时，maybeEmitCompletionEvent 仍能回源实例表发出完成事件。 */
    void maybeEmitCompletionEventFallsBackToRepositoryAfterRestart() {
        long restartedChildId = 9501L;
        var repo = new com.workflow.instance.WorkflowInstanceRepository() {
            /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
            @Override public void saveInstance(WorkflowInstanceView instance) { }
            /** 方法说明：保存实例当前节点（测试替身）。 */
            @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView node) { }
            /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
            @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public Optional<WorkflowInstanceView> findById(Long id) {
                if (id.equals(restartedChildId)) {
                    return Optional.of(new WorkflowInstanceView(
                            restartedChildId, 200L, 1, 9502L, "CANCELED", 88L,
                            Map.of(), LocalDateTime.now(), LocalDateTime.now(),
                            7001L, 42L, 1));
                }
                return Optional.empty();
            }
            /** 方法说明：查询实例当前节点列表（测试替身）。 */
            @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
            /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
            @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
        };
        SubProcessCoordinator restarted = new SubProcessCoordinator(
                coordinator.definitionRepositoryForTest(), registry, new SubProcessResolverRegistry(),
                relationMapper, repo, new InMemoryFormVariableMapper(),
                childIds::incrementAndGet, 8,
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());

        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(restartedChildId);
        restarted.maybeEmitCompletionEvent(restartedChildId, "CANCELED", cs, null);

        assertEquals(1, cs.getEventChanges().size(), "重启后缓存未命中仍应回源实例表发出 SUB_PROCESS_COMPLETED");
        assertEquals(SubProcessCoordinator.EVENT_SUB_PROCESS_COMPLETED, cs.getEventChanges().getFirst().eventType());
    }

    @Test
    /** 方法说明：DB 仍为 RECALLED 但 PendingChangeStore 中已有 COMPENSATED_CREATED 时，prepareResume 必须识别有效状态为 CREATED 并正常唤醒父流程。 */
    void prepareResumeRespectsPendingCompensatedCreatedOverStaleDbRecalled() {
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        coordinator.setPendingChangeStore(pendingStore);
        relationMapper.seed(relation(5001L, "RECALLED"));

        ChangeSet restoreCs = new ChangeSet();
        restoreCs.setInstanceId(7001L);
        restoreCs.setLsn(200L);
        restoreCs.addSubProcessRelationChange(new com.workflow.changeset.SubProcessRelationChange(
                5001L, 7001L, 7002L, 42L, "sub", 5001L, 200L, 1, "childFlow",
                SubProcessCompletionCondition.ALL, 1, SubProcessErrorPolicy.WAIT, List.of(),
                "COMPENSATED_CREATED", LocalDateTime.now(), null));
        pendingStore.update(7001L, restoreCs);

        Command resume = resume(5001L, "TERMINATED");
        resume.getExtra().put(SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET, "approval_6");

        var decision = coordinator.prepareResume(resume, parentView);

        assertFalse(decision.keepWaiting());
        assertFalse(decision.terminateParent());
        assertEquals("approval_6", decision.moveTo(), "PendingChangeStore 中的 COMPENSATED_CREATED 应覆盖 DB 旧态 RECALLED");
    }

    /** 子定义 200（start→end）：用于区分"目标在子定义内/只在父定义中"。 */
    private com.workflow.definition.model.CompiledDefinition childDefinition() {
        return registry.find(200L, 1).orElseThrow();
    }

    /** 方法说明：构造发往父流程的子流程恢复测试命令。 */
    private static Command resume(Long childId, String status) {
        Command command = new Command();
        command.setAction(ActionType.SUB_PROCESS_RESUME);
        command.setInstanceId(7001L);
        command.setNodeId(42L);
        command.getExtra().put(SubProcessCoordinator.EXTRA_CHILD_INSTANCE_ID, childId);
        command.getExtra().put(SubProcessCoordinator.EXTRA_CHILD_STATUS, status);
        return command;
    }

    /** 方法说明：构造默认 ALL 条件与 WAIT 策略的子流程关系测试实体。 */
    private static SubProcessRelationEntity relation(Long childId, String status) {
        return relation(childId, SubProcessCompletionCondition.ALL, SubProcessErrorPolicy.WAIT, 1, status);
    }

    /** 方法说明：构造 ANY 完成条件的子流程关系测试实体。 */
    private static SubProcessRelationEntity relationAny(Long childId, String status) {
        return relation(childId, SubProcessCompletionCondition.ANY, SubProcessErrorPolicy.WAIT, 1, status);
    }

    /** 方法说明：构造 M_OF_N（M=2）完成条件的子流程关系测试实体。 */
    private static SubProcessRelationEntity relationMOfN(Long childId, String status) {
        return relation(childId, SubProcessCompletionCondition.M_OF_N, SubProcessErrorPolicy.WAIT, 2, status);
    }

    /** 方法说明：构造指定异常策略的子流程关系测试实体。 */
    private static SubProcessRelationEntity relationPolicy(Long childId, SubProcessErrorPolicy policy, String status) {
        return relation(childId, SubProcessCompletionCondition.ALL, policy, 1, status);
    }

    /** 方法说明：构造指定完成条件、异常策略、所需数量与状态的子流程关系测试实体。 */
    private static SubProcessRelationEntity relation(Long childId, SubProcessCompletionCondition condition,
                                                     SubProcessErrorPolicy policy, int required, String status) {
        SubProcessRelationEntity e = new SubProcessRelationEntity();
        e.setId(childId);
        e.setParentInstanceId(7001L);
        e.setParentTokenId(7002L);
        e.setParentNodeId(42L);
        e.setParentNodeDefKey("sub");
        e.setChildInstanceId(childId);
        e.setChildProcessDefId(200L);
        e.setChildProcessDefVersion(1);
        e.setCompletionCondition(condition.name());
        e.setRequiredCount(required);
        e.setOnErrorPolicy(policy.name());
        e.setWritebackVariablesJson("[\"result\"]");
        e.setStatus(status);
        e.setCreatedAt(LocalDateTime.now());
        return e;
    }

    /** 内存版父子关系 Mapper，模拟 ChangeSet 落库后的关系表状态。 */
    static class InMemoryRelationMapper implements SubProcessRelationMapper {
        private final Map<Long, SubProcessRelationEntity> byChild = new ConcurrentHashMap<>();

        /** 方法说明：向内存关系表写入一条子流程关系测试数据。 */
        void seed(SubProcessRelationEntity entity) { byChild.put(entity.getChildInstanceId(), entity); }

        /** 方法说明：批量插入记录到内存存储（测试替身返回处理条数）。 */
        @Override public int batchInsert(List<SubProcessRelationEntity> entities) {
            entities.forEach(e -> byChild.put(e.getChildInstanceId(), e));
            return entities.size();
        }
        /** 方法说明：插入记录到内存存储（测试替身返回影响行数）。 */
        @Override public int insert(SubProcessRelationEntity entity) { byChild.put(entity.getChildInstanceId(), entity); return 1; }
        /** 方法说明：将子流程关系标记为终态（测试替身按当前状态判断是否更新）。 */
        @Override public int markTerminal(Long id, String status, java.time.LocalDateTime completedAt) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && !List.of("COMPLETED", "TERMINATED", "FAILED", "RECALLED", "CANCELED")
                    .contains(e.getStatus())) {
                e.setStatus(status);
                e.setCompletedAt(completedAt);
            }
            return 1;
        }
        /** 方法说明：将终态子流程关系重置为 CREATED（测试替身）。 */
        @Override public int resetToCreated(Long id) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && List.of("COMPLETED", "TERMINATED", "FAILED").contains(e.getStatus())) {
                e.setStatus("CREATED");
                e.setCompletedAt(null);
                return 1;
            }
            return 0;
        }
        /** 方法说明：将 RECALLED 子流程关系恢复为 CREATED（测试替身）。 */
        @Override public int restoreFromRecalled(Long id) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && "RECALLED".equals(e.getStatus())) {
                e.setStatus("CREATED");
                e.setCompletedAt(null);
                return 1;
            }
            return 0;
        }
        /** 方法说明：按父实例与父节点 ID 查询子流程关系列表（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findByParentNode(Long parentInstanceId, Long parentNodeId) {
            return byChild.values().stream()
                    .filter(e -> e.getParentInstanceId().equals(parentInstanceId)
                            && e.getParentNodeId().equals(parentNodeId))
                    .toList();
        }
        /** 方法说明：按父实例 ID 查询子流程关系列表（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findByParentInstance(Long parentInstanceId) {
            return byChild.values().stream()
                    .filter(e -> e.getParentInstanceId().equals(parentInstanceId))
                    .toList();
        }
        @Override
        /** 方法说明：键集分页返回孤儿关系（内存替身按 id 升序 + CREATED 状态过滤）。 */
        public List<SubProcessRelationEntity> findOrphanCreatedAfterId(Long afterId, int limit) {
            return byChild.values().stream()
                    .filter(e -> "CREATED".equals(e.getStatus()))
                    .filter(e -> e.getId() != null && e.getId() > afterId)
                    .sorted(java.util.Comparator.comparing(SubProcessRelationEntity::getId))
                    .limit(limit)
                    .toList();
        }
        /** 测试标记：哪些子实例已终态（模拟 process_instance.status<>0 的联表条件）。 */
        private final java.util.Set<Long> terminalChildren = java.util.concurrent.ConcurrentHashMap.newKeySet();

        /** 方法说明：测试辅助——标记子实例已终态，使挂起关系扫描可见。 */
        void markChildTerminal(Long childInstanceId) { terminalChildren.add(childInstanceId); }

        @Override
        /** 方法说明：返回"子实例已终态但关系仍 CREATED"的挂起关系（内存替身按标记模拟联表条件）。 */
        public List<SubProcessRelationEntity> findCreatedWithTerminalChildAfterId(Long afterId, int limit) {
            return byChild.values().stream()
                    .filter(e -> "CREATED".equals(e.getStatus()) && terminalChildren.contains(e.getChildInstanceId()))
                    .filter(e -> e.getId() != null && e.getId() > afterId)
                    .sorted(java.util.Comparator.comparing(SubProcessRelationEntity::getId))
                    .limit(limit)
                    .toList();
        }
        /** 方法说明：按子实例 ID 查询父子关系（测试替身）。 */
        @Override public SubProcessRelationEntity findByChildInstance(Long childInstanceId) {
            return byChild.get(childInstanceId);
        }
    }

    /** 内存版流程变量 Mapper，模拟子流程终态变量回读。 */
    static class InMemoryFormVariableMapper implements FormVariableMapper {
        /** 方法说明：新增或更新记录（测试替身返回影响行数）。 */
        @Override public int upsert(FormVariableEntity entity) { return 1; }
        /** 方法说明：按实例与变量 key 删除表单变量（测试替身）。 */
        @Override public int deleteByInstanceAndKey(Long instanceId, String varKey) { return 0; }
        /** 方法说明：批量新增或更新记录（测试替身返回处理条数）。 */
        @Override public int batchUpsert(java.util.List<FormVariableEntity> entities) { return entities.size(); }
        /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
        @Override public java.util.List<FormVariableEntity> selectByInstanceId(Long instanceId) {
            FormVariableEntity e = new FormVariableEntity();
            e.setInstanceId(instanceId);
            e.setVarKey("result");
            e.setVarValue("child-result");
            return java.util.List.of(e);
        }
    }

    /** 捕获恢复重试投递的命令，用于断言重试机制。 */
    static class CapturingResolver implements com.workflow.resolver.CommandResolver {
        final java.util.List<Command> submitted = new java.util.concurrent.CopyOnWriteArrayList<>();

        /** 方法说明：记录并返回解析成功结果（捕获型命令解析器替身）。 */
        @Override public com.workflow.resolver.ResolveResult resolve(Command command) {
            submitted.add(command);
            return new com.workflow.resolver.ResolveResult(true, command.getInstanceId(), command.getNodeId());
        }
    }
}
