/** 模块说明：通过 MockMvc HTTP 接口契约测试验证 /api/v1/instances/{id}/graph-preview 与子流程归属。 */
package com.workflow.api.controller;

import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.InstanceGraphPreviewService;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.SubProcessLinkView;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.runtime.kernel.RuntimeOverrideLoader;
import com.workflow.runtime.node.RuntimeExecutionOverrides;
import com.workflow.runtime.node.RuntimeExecutionOverrides.ActiveReturnRoute;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;
import org.junit.jupiter.api.Test;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class GraphPreviewApiTest {
    private final JsonMapper objectMapper = JsonMapper.builder().findAndAddModules().build();
    private final JsonDefinitionCompiler compiler = new JsonDefinitionCompiler(objectMapper);

    @Test
    /** 场景 1：缺失条件变量时排他网关不得误猜默认分支；提供变量后准确预测命中分支与下游审批人数。 */
    void graphPreviewDistinguishesMissingVariableFromConditionMatch() throws Exception {
        String json = """
                {
                  "processDefId": 100, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "gw1" }] },
                    { "key": "gw1", "type": "EXCLUSIVE_GATEWAY", "edges": [
                        { "target": "bigApprove", "condition": "amount > 1000" },
                        { "target": "smallApprove" }
                      ] },
                    { "key": "bigApprove", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [201, 202], "edges": [{ "target": "end" }] },
                    { "key": "smallApprove", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [301], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.register(compiled);

        InstanceQueryService queryService = mock(InstanceQueryService.class);
        WorkflowInstanceService instanceService = mock(WorkflowInstanceService.class);
        WorkflowInstanceView detail = new WorkflowInstanceView(
                1001L, 100L, 1, 1001L, "RUNNING", 88L, Map.of(), LocalDateTime.now(), null);
        when(queryService.queryDetail(1001L)).thenReturn(Optional.of(detail));
        when(queryService.queryCurrentNodes(1001L)).thenReturn(List.of(
                new CurrentNodeView(1001L, 1L, "ap1", "ACTIVE", LocalDateTime.now())));
        when(instanceService.records(1001L)).thenReturn(List.of(
                new WorkflowRecordView(1L, 1001L, "start", "ap1", "START", 1L, LocalDateTime.now())));
        when(instanceService.subProcessLinks(1001L)).thenReturn(List.of());

        InstanceGraphPreviewService previewService = new InstanceGraphPreviewService(queryService, instanceService, registry);
        WorkflowInstanceController controller = new WorkflowInstanceController(instanceService, queryService);
        controller.setGraphPreviewService(previewService);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setMessageConverters(new JacksonJsonHttpMessageConverter(objectMapper))
                .build();

        // ① 缺变量 amount：gw1 必须 predictable=false / UNKNOWN，bigApprove 与 smallApprove 均为 UNSTARTED
        when(queryService.queryVariables(1001L)).thenReturn(Map.of());
        mvc.perform(get("/api/v1/instances/1001/graph-preview"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.nodes.start.state").value("COMPLETED"))
                .andExpect(jsonPath("$.data.nodes.ap1.state").value("ACTIVE"))
                .andExpect(jsonPath("$.data.nodes.gw1.state").value("PREDICTED"))
                .andExpect(jsonPath("$.data.nodes.gw1.predictable").value(false))
                .andExpect(jsonPath("$.data.nodes.gw1.routeSource").value("UNKNOWN"))
                .andExpect(jsonPath("$.data.nodes.bigApprove.state").value("UNSTARTED"))
                .andExpect(jsonPath("$.data.nodes.smallApprove.state").value("UNSTARTED"));

        // ② 传入 amount=5000：gw1 命中 bigApprove，且预测 2 人会签
        when(queryService.queryVariables(1001L)).thenReturn(Map.of("amount", 5000));
        mvc.perform(get("/api/v1/instances/1001/graph-preview"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.nodes.gw1.predictable").value(true))
                .andExpect(jsonPath("$.data.nodes.gw1.routeSource").value("CONDITION_EVAL"))
                .andExpect(jsonPath("$.data.nodes.gw1.predictedTargets[0]").value("bigApprove"))
                .andExpect(jsonPath("$.data.nodes.bigApprove.state").value("PREDICTED"))
                .andExpect(jsonPath("$.data.nodes.bigApprove.predictedAssigneeCount").value(2))
                .andExpect(jsonPath("$.data.nodes.bigApprove.assigneeSource").value("STATIC_CONFIG"))
                .andExpect(jsonPath("$.data.nodes.smallApprove.state").value("UNSTARTED"));
    }

    @Test
    /** 场景 2：网关动态指派优先级 > 变量条件；审批人指派 > 静态配置；退回直送覆盖下一跳。 */
    void graphPreviewHonorsDesignationsAndDirectReturn() throws Exception {
        String json = """
                {
                  "processDefId": 200, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "gw1" }] },
                    { "key": "gw1", "type": "EXCLUSIVE_GATEWAY", "edges": [
                        { "target": "branchA", "condition": "amount > 1000" },
                        { "target": "branchB" }
                      ] },
                    { "key": "branchA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201], "edges": [{ "target": "end" }] },
                    { "key": "branchB", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [301], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.register(compiled);

        InstanceQueryService queryService = mock(InstanceQueryService.class);
        WorkflowInstanceService instanceService = mock(WorkflowInstanceService.class);
        RuntimeOverrideLoader overrideLoader = mock(RuntimeOverrideLoader.class);
        WorkflowInstanceView detail = new WorkflowInstanceView(
                2001L, 200L, 1, 2001L, "RUNNING", 88L, Map.of("amount", 5000), LocalDateTime.now(), null);
        when(queryService.queryDetail(2001L)).thenReturn(Optional.of(detail));
        when(queryService.queryCurrentNodes(2001L)).thenReturn(List.of(
                new CurrentNodeView(2001L, 1L, "ap1", "ACTIVE", LocalDateTime.now())));
        when(queryService.queryVariables(2001L)).thenReturn(Map.of("amount", 5000));
        when(instanceService.records(2001L)).thenReturn(List.of());
        when(instanceService.subProcessLinks(2001L)).thenReturn(List.of());

        // 虽然 amount=5000 命中 branchA，但动态指派 gw1 -> branchB，且指派 branchB 审批人为 [888, 999]
        when(overrideLoader.loadOverrides(anyLong(), anyLong(), any(), any(), anyBoolean()))
                .thenReturn(new RuntimeExecutionOverrides(
                        Map.of("branchB", List.of(888L, 999L)),
                        Map.of("gw1", List.of("branchB")),
                        List.of(), Map.of(), 88L, false, null));

        InstanceGraphPreviewService previewService = new InstanceGraphPreviewService(queryService, instanceService, registry);
        previewService.setDependencies(null, overrideLoader, null, null, null);
        WorkflowInstanceController controller = new WorkflowInstanceController(instanceService, queryService);
        controller.setGraphPreviewService(previewService);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setMessageConverters(new JacksonJsonHttpMessageConverter(objectMapper))
                .build();

        mvc.perform(get("/api/v1/instances/2001/graph-preview"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.nodes.gw1.routeSource").value("GATEWAY_DESIGNATION"))
                .andExpect(jsonPath("$.data.nodes.gw1.predictedTargets[0]").value("branchB"))
                .andExpect(jsonPath("$.data.nodes.branchB.state").value("PREDICTED"))
                .andExpect(jsonPath("$.data.nodes.branchB.assigneeSource").value("DESIGNATION"))
                .andExpect(jsonPath("$.data.nodes.branchB.predictedAssigneeCount").value(2))
                .andExpect(jsonPath("$.data.nodes.branchB.predictedAssignees[0]").value(888))
                .andExpect(jsonPath("$.data.nodes.branchA.state").value("UNSTARTED"));

        // 验证退回直送（DIRECT_RETURN）：ap1 直接预测跳到 branchA
        when(overrideLoader.loadOverrides(anyLong(), anyLong(), any(), any(), anyBoolean()))
                .thenReturn(new RuntimeExecutionOverrides(
                        Map.of(), Map.of(),
                        List.of(new ActiveReturnRoute(1L, 2001L, "branchA", "ap1",
                                ReturnMode.DIRECT_RETURN, ReturnAssigneeMode.CONFIGURED_ASSIGNEES)),
                        Map.of(), 88L, false, null));

        mvc.perform(get("/api/v1/instances/2001/graph-preview"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.nodes.ap1.routeSource").value("DIRECT_RETURN"))
                .andExpect(jsonPath("$.data.nodes.ap1.predictedTargets[0]").value("branchA"))
                .andExpect(jsonPath("$.data.nodes.branchA.state").value("PREDICTED"));
    }

    @Test
    /** 场景 3：多实例并行子流程等待聚合，精准标出阻塞中的子实例与子流程当前处理人。 */
    void graphPreviewAggregatesMultiSubProcessBlockingAndAssignees() throws Exception {
        String json = """
                {
                  "processDefId": 300, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "sub" }] },
                    { "key": "sub", "type": "SUBPROCESS",
                      "subProcessKeys": ["subA", "subB"], "completionCondition": "ALL",
                      "edges": [{ "target": "finalAp" }] },
                    { "key": "finalAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [501], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.register(compiled);

        InstanceQueryService queryService = mock(InstanceQueryService.class);
        WorkflowInstanceService instanceService = mock(WorkflowInstanceService.class);
        TaskInstanceMapper taskMapper = mock(TaskInstanceMapper.class);

        when(queryService.queryDetail(3001L)).thenReturn(Optional.of(new WorkflowInstanceView(
                3001L, 300L, 1, 3001L, "RUNNING", 88L, Map.of(), LocalDateTime.now(), null)));
        when(queryService.queryCurrentNodes(3001L)).thenReturn(List.of(
                new CurrentNodeView(3001L, 1L, "sub", "WAITING", LocalDateTime.now())));
        when(queryService.queryVariables(3001L)).thenReturn(Map.of());
        when(instanceService.records(3001L)).thenReturn(List.of());
        when(instanceService.subProcessLinks(3001L)).thenReturn(List.of(
                new SubProcessLinkView(4001L, 301L, 1, "subA", "COMPLETED", "ALL", 2, "WAIT",
                        List.of(), LocalDateTime.now(), LocalDateTime.now(), "INSTANCE", null, null, null, "sub"),
                new SubProcessLinkView(4002L, 302L, 1, "subB", "CREATED", "ALL", 2, "WAIT",
                        List.of(), LocalDateTime.now(), null, "INSTANCE", null, null, null, "sub")));
        when(queryService.queryCurrentNodes(4001L)).thenReturn(List.of());
        when(queryService.queryCurrentNodes(4002L)).thenReturn(List.of(
                new CurrentNodeView(4002L, 2L, "subTask", "ACTIVE", LocalDateTime.now())));
        TaskInstanceEntity subTask = new TaskInstanceEntity();
        subTask.setId(9001L);
        subTask.setInstanceId(4002L);
        subTask.setNodeId(2L);
        subTask.setAssigneeId(606L);
        subTask.setStatus(0);
        when(taskMapper.selectByInstanceId(4001L)).thenReturn(List.of());
        when(taskMapper.selectByInstanceId(4002L)).thenReturn(List.of(subTask));

        InstanceGraphPreviewService previewService = new InstanceGraphPreviewService(queryService, instanceService, registry);
        previewService.setDependencies(null, null, taskMapper, null, null);
        WorkflowInstanceController controller = new WorkflowInstanceController(instanceService, queryService);
        controller.setGraphPreviewService(previewService);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setMessageConverters(new JacksonJsonHttpMessageConverter(objectMapper))
                .build();

        mvc.perform(get("/api/v1/instances/3001/graph-preview"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.nodes.sub.state").value("WAITING"))
                .andExpect(jsonPath("$.data.nodes.sub.subProcessSummary.totalCount").value(2))
                .andExpect(jsonPath("$.data.nodes.sub.subProcessSummary.completedCount").value(1))
                .andExpect(jsonPath("$.data.nodes.sub.subProcessSummary.remainingRequired").value(1))
                .andExpect(jsonPath("$.data.nodes.sub.subProcessSummary.children[0].childInstanceId").value(4001))
                .andExpect(jsonPath("$.data.nodes.sub.subProcessSummary.children[0].blockingParent").value(false))
                .andExpect(jsonPath("$.data.nodes.sub.subProcessSummary.children[1].childInstanceId").value(4002))
                .andExpect(jsonPath("$.data.nodes.sub.subProcessSummary.children[1].blockingParent").value(true))
                .andExpect(jsonPath("$.data.nodes.sub.subProcessSummary.children[1].pendingTasks[0].assigneeId").value(606))
                .andExpect(jsonPath("$.data.nodes.finalAp.state").value("PREDICTED"))
                .andExpect(jsonPath("$.data.nodes.finalAp.predictedAssigneeCount").value(1));
    }

    @Test
    /** 场景 4：异步不阻塞子流程（waitForCompletion=false）在运行图中不得标为 WAITING 或阻塞主流程。 */
    void graphPreviewMarksAsyncSubProcessAsNonBlockingCompleted() throws Exception {
        String json = """
                {
                  "processDefId": 310, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "subAsync" }] },
                    { "key": "subAsync", "type": "SUBPROCESS",
                      "subProcessKeys": ["subA"], "waitForCompletion": false,
                      "edges": [{ "target": "finalAp" }] },
                    { "key": "finalAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [501], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.register(compiled);

        InstanceQueryService queryService = mock(InstanceQueryService.class);
        WorkflowInstanceService instanceService = mock(WorkflowInstanceService.class);
        TaskInstanceMapper taskMapper = mock(TaskInstanceMapper.class);

        when(queryService.queryDetail(3101L)).thenReturn(Optional.of(new WorkflowInstanceView(
                3101L, 310L, 1, 3101L, "RUNNING", 88L, Map.of(), LocalDateTime.now(), null)));
        when(queryService.queryCurrentNodes(3101L)).thenReturn(List.of(
                new CurrentNodeView(3101L, 2L, "finalAp", "ACTIVE", LocalDateTime.now())));
        when(queryService.queryVariables(3101L)).thenReturn(Map.of());
        when(instanceService.records(3101L)).thenReturn(List.of(
                new WorkflowRecordView(1L, 3101L, "start", "subAsync", "START", 1L, LocalDateTime.now()),
                new WorkflowRecordView(2L, 3101L, "subAsync", "finalAp", "AUTO", 2L, LocalDateTime.now())));
        when(instanceService.subProcessLinks(3101L)).thenReturn(List.of(
                new SubProcessLinkView(4101L, 311L, 1, "subA", "CREATED", "ALL", 1, "WAIT",
                        List.of(), LocalDateTime.now(), null, "INSTANCE", null, null, null, "subAsync")));
        when(queryService.queryCurrentNodes(4101L)).thenReturn(List.of(
                new CurrentNodeView(4101L, 3L, "subTask", "ACTIVE", LocalDateTime.now())));
        when(taskMapper.selectByInstanceId(4101L)).thenReturn(List.of());

        InstanceGraphPreviewService previewService = new InstanceGraphPreviewService(queryService, instanceService, registry);
        previewService.setDependencies(null, null, taskMapper, null, null);
        WorkflowInstanceController controller = new WorkflowInstanceController(instanceService, queryService);
        controller.setGraphPreviewService(previewService);
        MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                .setMessageConverters(new JacksonJsonHttpMessageConverter(objectMapper))
                .build();

        mvc.perform(get("/api/v1/instances/3101/graph-preview"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.nodes.subAsync.state").value("COMPLETED"))
                .andExpect(jsonPath("$.data.nodes.subAsync.subProcessSummary.waitForCompletion").value(false))
                .andExpect(jsonPath("$.data.nodes.subAsync.subProcessSummary.remainingRequired").value(0))
                .andExpect(jsonPath("$.data.nodes.subAsync.subProcessSummary.children[0].blockingParent").value(false))
                .andExpect(jsonPath("$.data.nodes.finalAp.state").value("ACTIVE"));
    }
}
