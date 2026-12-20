package com.workflow.api.controller;

import tools.jackson.databind.json.JsonMapper;
import com.workflow.TestDoubles;
import com.workflow.api.dto.Command;
import com.workflow.api.dto.ProcessDefinitionView;
import com.workflow.api.idempotent.IdempotentCommandAspect;
import com.workflow.api.security.OperatorIdArgumentResolver;
import com.workflow.api.security.OperatorIdentityAdvice;
import com.workflow.api.security.OperatorIdentityResolver;
import com.workflow.changeset.ChangeSet;
import com.workflow.definition.service.ProcessDefinitionService;
import com.workflow.infra.idempotent.IdempotencyGuard;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.DefinitionTrajectoryView;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.SubProcessLinkView;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.instance.WorkflowStatusView;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.resolver.CommandResolver;
import com.workflow.resolver.ResolveResult;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.runtime.recall.RecallNotAllowedException;
import com.workflow.runtime.recall.RecallResult;
import com.workflow.runtime.recall.RecallService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ApiControllerContractTest {
    private final JsonMapper objectMapper = JsonMapper.builder().findAndAddModules().build();
    private final JacksonJsonHttpMessageConverter jsonConverter =
            new JacksonJsonHttpMessageConverter(objectMapper);

    /** 方法说明：验证流程定义部署、列表、详情与删除端点返回约定载荷。 */
    @Test
    void processDefinitionEndpointsExposeExpectedPayloads() throws Exception {
        ProcessDefinitionService service = mock(ProcessDefinitionService.class);
        ProcessDefinitionView view = new ProcessDefinitionView(
                11L, "demo", "演示流程", 3, "start", 2, "{\"nodes\":[]}", 1, LocalDateTime.now());
        when(service.deploy(any())).thenReturn(view);
        when(service.listAll()).thenReturn(List.of(view));
        when(service.getById(11L)).thenReturn(view);
        doNothing().when(service).delete(11L);

        MockMvc mvc = standalone(new ProcessDefinitionController(service));

        mvc.perform(post("/api/v1/definitions/deploy")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"keyName":"demo","name":"演示流程","definitionJson":"{\\"nodes\\":[]}"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.id").value(11))
                .andExpect(jsonPath("$.data.keyName").value("demo"));

        mvc.perform(get("/api/v1/definitions"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].id").value(11));

        mvc.perform(get("/api/v1/definitions/11"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.name").value("演示流程"));

        mvc.perform(delete("/api/v1/definitions/11"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));
    }

    @Test
    /** 方法说明：启用状态切换返回最新定义视图；删除已创建过实例的定义返回 409 WF-3204 提示不可删除。 */
    void processDefinitionStatusToggleAndDeleteProtectionContract() throws Exception {
        ProcessDefinitionService service = mock(ProcessDefinitionService.class);
        ProcessDefinitionView disabled = new ProcessDefinitionView(
                11L, "demo", "演示流程", 3, "start", 2, "{\"nodes\":[]}", 0, LocalDateTime.now());
        when(service.updateStatus(11L, 0)).thenReturn(disabled);
        org.mockito.Mockito.doThrow(new IllegalStateException(
                "该流程定义已创建过流程实例，不能删除；只能删除从未创建过流程实例的版本 demo v2"))
                .when(service).delete(12L);
        MockMvc mvc = standalone(new ProcessDefinitionController(service));

        mvc.perform(post("/api/v1/definitions/11/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"status\":0}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.id").value(11))
                .andExpect(jsonPath("$.data.status").value(0));

        mvc.perform(post("/api/v1/definitions/11/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"status\":2}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-1001"));

        mvc.perform(delete("/api/v1/definitions/12"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-3204"))
                .andExpect(jsonPath("$.errorMessage").value(org.hamcrest.Matchers.containsString("不能删除")));
    }

    @Test
    /** 方法说明：停用流程定义后发起实例返回 409 WF-3205，而不是 500 内部错误。 */
    void disabledDefinitionStartReturnsConflict() throws Exception {
        WorkflowInstanceService service = mock(WorkflowInstanceService.class);
        InstanceQueryService instanceQueryService = mock(InstanceQueryService.class);
        when(service.start(any())).thenThrow(new com.workflow.instance.ProcessDefinitionDisabledException(
                "流程定义已停用，不能发起流程：演示流程 v1"));
        MockMvc mvc = standalone(new WorkflowInstanceController(service, instanceQueryService));

        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"processDefId":11,"definitionVersion":1,"startedBy":88,"variables":{}}"""))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-3205"))
                .andExpect(jsonPath("$.errorMessage").value(org.hamcrest.Matchers.containsString("已停用")));
    }

    /** 方法说明：验证实例启动、详情、状态、当前节点、变量、记录、列表、轨迹、子流程与父实例端点返回约定载荷。 */
    @Test
    void workflowInstanceEndpointsExposeExpectedPayloads() throws Exception {
        WorkflowInstanceService service = mock(WorkflowInstanceService.class);
        InstanceQueryService instanceQueryService = mock(InstanceQueryService.class);
        WorkflowInstanceView instance = new WorkflowInstanceView(
                101L, 11L, 3, 1001L, "RUNNING", 88L, Map.of("amount", 200),
                LocalDateTime.now(), null, null, null, 0);
        when(service.start(any())).thenReturn(instance);
        when(instanceQueryService.queryDetail(101L)).thenReturn(Optional.of(instance));
        when(instanceQueryService.queryStatus(101L)).thenReturn(Optional.of(new WorkflowStatusView(101L, "RUNNING", 1001L)));
        when(instanceQueryService.queryCurrentNodes(101L)).thenReturn(List.of(
                new CurrentNodeView(101L, 5001L, "ap1", "ACTIVE", LocalDateTime.now())));
        when(instanceQueryService.queryVariables(101L)).thenReturn(Map.of("amount", 200));
        when(service.records(101L)).thenReturn(List.of(
                new WorkflowRecordView(1L, 101L, null, "ap1", "START", 1L, LocalDateTime.now())));
        when(service.listByProcessDefId(11L)).thenReturn(List.of(instance));
        when(service.trajectoryByProcessDefId(11L)).thenReturn(new DefinitionTrajectoryView(
                11L, 200, 1, 3, LocalDateTime.now(), LocalDateTime.now(),
                List.of(new DefinitionTrajectoryView.NodeVisit("ap1", 2)),
                List.of(
                        new DefinitionTrajectoryView.EdgeVisit(null, "ap1", 1),
                        new DefinitionTrajectoryView.EdgeVisit("ap1", "end", 2))));
        when(service.subProcessLinks(101L)).thenReturn(List.of(
                new SubProcessLinkView(201L, 12L, 1, "child", "COMPLETED", "ALL", 1, "WAIT",
                        List.of("amount"), LocalDateTime.now(), LocalDateTime.now())));
        when(service.parentOf(101L)).thenReturn(new WorkflowInstanceView(
                99L, 9L, 1, 901L, "RUNNING", 88L, Map.of(), LocalDateTime.now(), null));

        MockMvc mvc = standalone(new WorkflowInstanceController(service, instanceQueryService));

        mvc.perform(post("/api/v1/instances/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"processDefId":11,"definitionVersion":3,"startedBy":88,"variables":{"amount":200}}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.instanceId").value(101));

        mvc.perform(get("/api/v1/instances/101"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.processDefId").value(11));

        mvc.perform(get("/api/v1/instances/101/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.status").value("RUNNING"));

        mvc.perform(get("/api/v1/instances/101/current-nodes"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].nodeDefKey").value("ap1"));

        mvc.perform(get("/api/v1/instances/101/variables"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.amount").value(200));

        mvc.perform(get("/api/v1/instances/101/records"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].transitionType").value("START"));

        mvc.perform(get("/api/v1/definitions/11/instances"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].instanceId").value(101));

        mvc.perform(get("/api/v1/definitions/11/trajectory"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.instanceLimit").value(200))
                .andExpect(jsonPath("$.data.totalTransitions").value(3))
                .andExpect(jsonPath("$.data.nodes[0].nodeDefKey").value("ap1"))
                .andExpect(jsonPath("$.data.edges[1].traversalCount").value(2));

        mvc.perform(get("/api/v1/instances/101/sub-processes"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].childInstanceId").value(201));

        mvc.perform(get("/api/v1/instances/101/parent"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.instanceId").value(99));
    }

    /** 方法说明：验证审批、驳回、转办、加签、退回节点、跳转节点与撤回端点构造的命令字段与动作正确。 */
    @Test
    void approvalEndpointsBuildExpectedCommands() throws Exception {
        CommandResolver resolver = mock(CommandResolver.class);
        when(resolver.resolve(any())).thenReturn(new ResolveResult(true, 101L, 5001L));
        ApprovalController controller = new ApprovalController(resolver);
        MockMvc mvc = standaloneApproval(controller);

        mvc.perform(post("/api/v1/tasks/10/approve")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-approve","opinion":"同意","variables":{"amount":200}}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.confirmed").value(true));

        mvc.perform(post("/api/v1/tasks/10/reject")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-reject","opinion":"不同意"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));

        mvc.perform(post("/api/v1/tasks/10/transfer")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-transfer","targetAssigneeId":66}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));

        mvc.perform(post("/api/v1/instances/101/add-sign")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-add-sign","targetAssigneeId":77,"taskId":10,"position":"BEFORE","strategy":"BEFORE","rejectPolicy":"HANDOFF_TO_ADDER"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));

        mvc.perform(post("/api/v1/tasks/10/reject-to-node")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-reject-node","targetNodeDefKey":"ap1","opinion":"退回重填"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));

        mvc.perform(post("/api/v1/tasks/10/jump-to-node")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-jump-node","targetNodeDefKey":"end","opinion":"特事跳审"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));

        mvc.perform(post("/api/v1/instances/101/withdraw")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-withdraw"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));

        ArgumentCaptor<Command> captor = ArgumentCaptor.forClass(Command.class);
        verify(resolver, times(7)).resolve(captor.capture());
        List<Command> commands = captor.getAllValues();

        org.junit.jupiter.api.Assertions.assertEquals("cmd-approve", commands.get(0).getCommandId());
        org.junit.jupiter.api.Assertions.assertEquals(com.workflow.common.enums.ActionType.APPROVE, commands.get(0).getAction());
        org.junit.jupiter.api.Assertions.assertEquals(10L, commands.get(0).getTaskId());
        org.junit.jupiter.api.Assertions.assertEquals("同意", commands.get(0).getOpinion());
        org.junit.jupiter.api.Assertions.assertEquals(200, ((Map<?, ?>) commands.get(0).getExtra().get("variables")).get("amount"));

        org.junit.jupiter.api.Assertions.assertEquals(com.workflow.common.enums.ActionType.REJECT, commands.get(1).getAction());
        org.junit.jupiter.api.Assertions.assertEquals(com.workflow.common.enums.ActionType.TRANSFER, commands.get(2).getAction());
        org.junit.jupiter.api.Assertions.assertEquals(66L, commands.get(2).getTargetAssigneeId());
        org.junit.jupiter.api.Assertions.assertEquals(com.workflow.common.enums.ActionType.ADD_SIGN, commands.get(3).getAction());
        org.junit.jupiter.api.Assertions.assertEquals(101L, commands.get(3).getInstanceId());
        org.junit.jupiter.api.Assertions.assertEquals(10L, commands.get(3).getTaskId());
        org.junit.jupiter.api.Assertions.assertEquals("BEFORE", commands.get(3).getExtra().get("position"));
        org.junit.jupiter.api.Assertions.assertEquals("BEFORE", commands.get(3).getExtra().get("addSignStrategy"));
        org.junit.jupiter.api.Assertions.assertEquals("HANDOFF_TO_ADDER", commands.get(3).getExtra().get("addSignRejectPolicy"));
        org.junit.jupiter.api.Assertions.assertEquals(com.workflow.common.enums.ActionType.REJECT_TO_NODE, commands.get(4).getAction());
        org.junit.jupiter.api.Assertions.assertEquals("ap1", commands.get(4).getTargetNodeDefKey());
        org.junit.jupiter.api.Assertions.assertEquals("退回重填", commands.get(4).getOpinion());
        org.junit.jupiter.api.Assertions.assertEquals(com.workflow.common.enums.ActionType.JUMP_TO_NODE, commands.get(5).getAction());
        org.junit.jupiter.api.Assertions.assertEquals("end", commands.get(5).getTargetNodeDefKey());
        org.junit.jupiter.api.Assertions.assertEquals("特事跳审", commands.get(5).getOpinion());
        org.junit.jupiter.api.Assertions.assertEquals(com.workflow.common.enums.ActionType.WITHDRAW, commands.get(6).getAction());
        org.junit.jupiter.api.Assertions.assertEquals(101L, commands.get(6).getInstanceId());
    }

    /** 方法说明：验证任务撤回确认结果、操作人身份校验、幂等隔离及不允许撤回映射为 409 WF-3204。 */
    @Test
    void recallTaskEndpointReturnsConfirmResultAndMapsRecallNotAllowedTo409() throws Exception {
        CommandResolver resolver = mock(CommandResolver.class);
        RecallService recallService = mock(RecallService.class);
        when(recallService.recall(10L, "cmd-recall-ok", 88L, "误点同意"))
                .thenReturn(new RecallResult(true, 101L, 5001L, 10L, "ap1", false, List.of()));
        when(recallService.recall(10L, "cmd-recall-fail", 0L, "下游已审批"))
                .thenThrow(new RecallNotAllowedException("下游已处理，无法撤回"));

        ApprovalController controller = new ApprovalController(resolver, recallService);
        MockMvc mvc = standaloneApproval(controller);

        // 默认严格模式：携带可信网关头 X-Operator-Id 才允许撤回
        mvc.perform(post("/api/v1/tasks/10/recall")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .content("""
                                {"commandId":"cmd-recall-ok","operatorId":88,"reason":"误点同意"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.confirmed").value(true))
                .andExpect(jsonPath("$.data.instanceId").value(101))
                .andExpect(jsonPath("$.data.nodeId").value(5001));

        // 缺失网关头但请求体自报非 0 operatorId -> 默认严格模式必须按越权拒绝（403 WF-3403）
        mvc.perform(post("/api/v1/tasks/10/recall")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-recall-body-only","operatorId":88,"reason":"伪造未认证请求"}"""))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-3403"));

        // 缺失网关头且开启传统 body 兜底开关时，显式允许本地无网关兼容模式
        MockMvc fallbackMvc = standaloneApproval(
                new ApprovalController(resolver, recallService), true);
        fallbackMvc.perform(post("/api/v1/tasks/10/recall")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-recall-ok","operatorId":88,"reason":"误点同意"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));

        // 不同操作人使用相同 commandId 与相同请求体 -> payloadHash 包含 operatorId，拒绝跨用户重放（WF-1051）
        mvc.perform(post("/api/v1/tasks/10/recall")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "99")
                        .content("""
                                {"commandId":"cmd-recall-ok","reason":"误点同意"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-1051"));

        mvc.perform(post("/api/v1/tasks/10/recall")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-recall-fail","reason":"下游已审批"}"""))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-3204"));

        // 网关认证头 X-Operator-Id 与请求体 operatorId 不一致时拒绝伪造（403 WF-3403）
        mvc.perform(post("/api/v1/tasks/10/recall")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .content("""
                                {"commandId":"cmd-recall-spoof","operatorId":99,"reason":"伪造他人身份"}"""))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-3403"));

        verify(recallService, times(2)).recall(10L, "cmd-recall-ok", 88L, "误点同意");
        verify(recallService).recall(10L, "cmd-recall-fail", 0L, "下游已审批");
        verifyNoInteractions(resolver);

        // 审批接口通过 X-Operator-Id 传入真实操作人时，Command.operatorId 必须记录真实非 0 值
        when(resolver.resolve(any())).thenReturn(new ResolveResult(true, 101L, 5001L));
        mvc.perform(post("/api/v1/tasks/10/approve")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .content("""
                                {"commandId":"cmd-approve-auth","opinion":"同意"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));
        ArgumentCaptor<Command> cmdCaptor = ArgumentCaptor.forClass(Command.class);
        verify(resolver).resolve(cmdCaptor.capture());
        org.junit.jupiter.api.Assertions.assertEquals(88L, cmdCaptor.getValue().getOperatorId());
    }

    /** 方法说明：验证加签缺少 taskId 返回 WF-1001，且校验失败不占用 commandId。 */
    @Test
    void addSignRequiresTaskId() throws Exception {
        CommandResolver resolver = mock(CommandResolver.class);
        ApprovalController controller = new ApprovalController(resolver);
        MockMvc mvc = standaloneApproval(controller);

        mvc.perform(post("/api/v1/instances/101/add-sign")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-add-sign","targetAssigneeId":77,"position":"AFTER"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-1001"));

        verifyNoInteractions(resolver);

        // 校验失败不能占用 commandId：补全 taskId 后同一 commandId 应真正执行
        when(resolver.resolve(any())).thenReturn(new ResolveResult(true, 101L, 5001L));
        mvc.perform(post("/api/v1/instances/101/add-sign")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"commandId":"cmd-add-sign","targetAssigneeId":77,"taskId":10,"position":"AFTER"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));
        verify(resolver).resolve(any());
    }

    /** 方法说明：验证实例任务、pending-feed、任务列表/详情与按流程查询任务端点返回约定载荷。 */
    @Test
    void taskQueryEndpointsExposeExpectedPayloads() throws Exception {
        TaskInstanceMapper mapper = mock(TaskInstanceMapper.class);
        TaskInstanceEntity task = task(10L, 101L, 5001L, 7L, 0, 1L);
        when(mapper.selectByInstanceId(101L)).thenReturn(List.of(task));
        when(mapper.selectByAssignee(eq(7L), eq(0), org.mockito.ArgumentMatchers.isNull(), eq(20))).thenReturn(List.of(task));
        when(mapper.selectById(10L)).thenReturn(task);
        when(mapper.selectByProcessDefId(eq(55L), org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.isNull(), org.mockito.ArgumentMatchers.isNull(), eq(20)))
                .thenReturn(List.of(task));

        PendingTaskFeed feed = new PendingTaskFeed();
        feed.register(100L, 101L);
        feed.register(101L, 102L);
        MockMvc mvc = standalone(new TaskQueryController(mapper, null, null, null, null, feed));

        mvc.perform(get("/api/v1/instances/101/tasks"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].id").value(10))
                .andExpect(jsonPath("$.data[0].assigneeId").value(7));

        mvc.perform(get("/api/v1/tasks/pending-feed?sinceId=100&limit=10"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.tasks[0].taskId").value(101))
                .andExpect(jsonPath("$.data.tasks[0].instanceId").value(102));

        mvc.perform(delete("/api/v1/tasks/pending-feed"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.cleared").value(true));

        // includeSubProcess=true：父实例任务 + 子实例任务聚合（子实例任务带来源 instanceId）
        com.workflow.persistence.mapper.SubProcessRelationMapper relationMapper =
                org.mockito.Mockito.mock(com.workflow.persistence.mapper.SubProcessRelationMapper.class);
        com.workflow.persistence.entity.SubProcessRelationEntity relation =
                new com.workflow.persistence.entity.SubProcessRelationEntity();
        relation.setChildInstanceId(202L);
        when(relationMapper.findByParentInstance(202L)).thenReturn(List.of());
        when(relationMapper.findByParentInstance(101L)).thenReturn(List.of(relation));
        TaskInstanceEntity childTask = task(203L, 202L, 900L, 9L, 0, 0L);
        when(mapper.selectByInstanceId(202L)).thenReturn(List.of(childTask));
        TaskQueryController withChildren = new TaskQueryController(mapper, null, null, null, null, feed);
        withChildren.setSubProcessRelationMapper(relationMapper);
        MockMvc withChildrenMvc = standalone(withChildren);
        withChildrenMvc.perform(get("/api/v1/instances/101/tasks?includeSubProcess=true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[?(@.instanceId == 202)].id").exists());

        mvc.perform(get("/api/v1/tasks?assigneeId=7&status=0&limit=20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].instanceId").value(101));

        // 控台深链：按任务 ID 查询单条任务
        mvc.perform(get("/api/v1/tasks/10"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.id").value(10))
                .andExpect(jsonPath("$.data.instanceId").value(101));

        // 控台“按流程查任务”：走 process_instance JOIN，不叠加 pending-feed
        mvc.perform(get("/api/v1/tasks?processDefId=55&limit=20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].id").value(10));

        // 控台“任务携带所属流程定义元数据与节点名称”
        long apNodeId = com.workflow.common.NodeIdCodec.nodeIdFor(1001L, "ap1");
        TaskInstanceEntity metaTask = task(301L, 101L, apNodeId, 7L, 0, 1L);
        TaskInstanceMapper metaMapper = mock(TaskInstanceMapper.class);
        when(metaMapper.selectByAssignee(eq(7L), eq(0), org.mockito.ArgumentMatchers.isNull(), eq(20)))
                .thenReturn(List.of(metaTask));

        var instanceMapper = mock(com.workflow.persistence.mapper.WorkflowInstanceMapper.class);
        var instanceEntity = new com.workflow.persistence.entity.ProcessInstanceEntity();
        instanceEntity.setId(101L);
        instanceEntity.setProcessDefId(55L);
        instanceEntity.setProcessDefVersion(2);
        when(instanceMapper.findInstancesByIds(List.of(101L))).thenReturn(List.of(instanceEntity));
        when(instanceMapper.findInstanceById(101L)).thenReturn(Optional.of(instanceEntity));

        String defJson = """
                {"nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","name":"初审","strategy":"OR_SIGN","assignees":[7],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""";
        var compiled = new com.workflow.definition.compiler.JsonDefinitionCompiler().compileArtifacts(defJson);
        var registry = mock(com.workflow.definition.registry.ProcessDefinitionRegistry.class);
        when(registry.find(55L, 2)).thenReturn(Optional.of(compiled));

        var execRepo = TestDoubles.executionTokenRepository();
        execRepo.save(101L, 1L, com.workflow.runtime.model.ExecutionToken.root(1001L, "ap1", 55L, 2));

        var defRepo = mock(com.workflow.definition.repository.ProcessDefinitionRepository.class);
        var defEntity = new com.workflow.persistence.entity.ProcessDefinitionEntity(
                55L, "leaveProcess", "请假审批", 2, defJson, 1, LocalDateTime.now(), LocalDateTime.now());
        when(defRepo.findById(55L)).thenReturn(Optional.of(defEntity));

        TaskQueryController richController = new TaskQueryController(
                metaMapper, null, instanceMapper, execRepo, registry, null);
        richController.setDefinitionNameDependencies(defRepo, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        MockMvc richMvc = standalone(richController);

        richMvc.perform(get("/api/v1/tasks?assigneeId=7&status=0&limit=20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].nodeDefKey").value("ap1"))
                .andExpect(jsonPath("$.data[0].nodeName").value("初审"))
                .andExpect(jsonPath("$.data[0].processDefId").value(55))
                .andExpect(jsonPath("$.data[0].processDefKey").value("leaveProcess"))
                .andExpect(jsonPath("$.data[0].processDefName").value("请假审批"))
                .andExpect(jsonPath("$.data[0].definitionVersion").value(2));
    }

    @Test
    /** 方法说明：异步刷盘窗口与新派生 Token 下，/instances/{id}/tasks 须叠加未落库子流程关系并重建缓存解析节点名。 */
    void instanceTasksOverlaysPendingChildRelationsAndRebuildsStaleNodeKeyCache() throws Exception {
        var taskMapper = mock(TaskInstanceMapper.class);
        var instanceMapper = mock(com.workflow.persistence.mapper.WorkflowInstanceMapper.class);
        var relationMapper = mock(com.workflow.persistence.mapper.SubProcessRelationMapper.class);
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        var execRepo = TestDoubles.executionTokenRepository();

        String parentDefJson = """
                {"processDefId":55,"version":1,"startNodeKey":"ap1","nodes":[
                  {"key":"ap1","type":"APPROVAL","name":"初审","strategy":"OR_SIGN","assignees":[7],"edges":[{"target":"ap2"}]},
                  {"key":"ap2","type":"APPROVAL","name":"复审","strategy":"OR_SIGN","assignees":[8],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""";
        String childDefJson = """
                {"processDefId":66,"version":1,"startNodeKey":"c1","nodes":[
                  {"key":"c1","type":"APPROVAL","name":"子审批","strategy":"OR_SIGN","assignees":[9],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""";
        var compiler = new com.workflow.definition.compiler.JsonDefinitionCompiler();
        var parentCompiled = compiler.compileArtifacts(parentDefJson);
        var childCompiled = compiler.compileArtifacts(childDefJson);
        var registry = mock(com.workflow.definition.registry.ProcessDefinitionRegistry.class);
        when(registry.find(55L, 1)).thenReturn(Optional.of(parentCompiled));
        when(registry.find(66L, 1)).thenReturn(Optional.of(childCompiled));

        var defRepo = mock(com.workflow.definition.repository.ProcessDefinitionRepository.class);
        when(defRepo.findById(55L)).thenReturn(Optional.of(new com.workflow.persistence.entity.ProcessDefinitionEntity(
                55L, "parentKey", "主流程", 1, parentDefJson, 1, LocalDateTime.now(), LocalDateTime.now())));
        when(defRepo.findById(66L)).thenReturn(Optional.of(new com.workflow.persistence.entity.ProcessDefinitionEntity(
                66L, "childKey", "子流程", 1, childDefJson, 1, LocalDateTime.now(), LocalDateTime.now())));

        long parentToken1 = 1001L;
        long childToken1 = 2001L;
        long ap1NodeId = com.workflow.common.NodeIdCodec.nodeIdFor(parentToken1, "ap1");
        long c1NodeId = com.workflow.common.NodeIdCodec.nodeIdFor(childToken1, "c1");

        // DB 尚为空（全在 pendingChangeStore 异步窗口中）
        when(taskMapper.selectByInstanceId(101L)).thenReturn(List.of());
        when(taskMapper.selectByInstanceId(201L)).thenReturn(List.of());
        when(relationMapper.findByParentInstance(101L)).thenReturn(List.of());
        when(instanceMapper.findInstancesByIds(anyList())).thenReturn(List.of());
        when(instanceMapper.findInstanceById(101L)).thenReturn(Optional.empty());
        when(instanceMapper.findInstanceById(201L)).thenReturn(Optional.empty());

        ChangeSet parentCs = new ChangeSet();
        parentCs.setInstanceId(101L);
        parentCs.setLsn(1L);
        parentCs.setInstanceStartChange(new com.workflow.changeset.InstanceStartChange(
                101L, 55L, 1, 88L, "RUNNING", Map.of(), LocalDateTime.now(), parentToken1));
        parentCs.addTokenSnapshot(com.workflow.runtime.model.ExecutionToken.root(parentToken1, "ap1", 55L, 1));
        parentCs.getNewTasks().add(new com.workflow.changeset.NewTask(3001L, ap1NodeId, 7L));
        parentCs.addSubProcessRelationChange(com.workflow.changeset.SubProcessRelationChange.created(
                201L, 101L, parentToken1, ap1NodeId, "ap1", 66L, 1, "childKey",
                com.workflow.common.enums.SubProcessCompletionCondition.ALL, 1,
                com.workflow.common.enums.SubProcessErrorPolicy.WAIT, List.of()));
        pendingStore.update(101L, parentCs);

        ChangeSet childCs = new ChangeSet();
        childCs.setInstanceId(201L);
        childCs.setLsn(2L);
        childCs.setInstanceStartChange(new com.workflow.changeset.InstanceStartChange(
                201L, 66L, 1, 88L, "RUNNING", Map.of(), LocalDateTime.now(), childToken1));
        childCs.addTokenSnapshot(com.workflow.runtime.model.ExecutionToken.root(childToken1, "c1", 66L, 1));
        childCs.getNewTasks().add(new com.workflow.changeset.NewTask(3002L, c1NodeId, 9L));
        pendingStore.update(201L, childCs);

        TaskQueryController controller = new TaskQueryController(
                taskMapper, pendingStore, instanceMapper, execRepo, registry, null);
        controller.setSubProcessRelationMapper(relationMapper);
        controller.setDefinitionNameDependencies(defRepo, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        MockMvc taskMvc = standalone(controller);

        // 1) 未刷盘窗口下返回父子两条任务，且两者的 nodeDefKey/nodeName 都解析完整
        taskMvc.perform(get("/api/v1/instances/101/tasks?includeSubProcess=true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.length()").value(2))
                .andExpect(jsonPath("$.data[0].id").value(3002))
                .andExpect(jsonPath("$.data[0].nodeDefKey").value("c1"))
                .andExpect(jsonPath("$.data[0].nodeName").value("子审批"))
                .andExpect(jsonPath("$.data[1].id").value(3001))
                .andExpect(jsonPath("$.data[1].nodeDefKey").value("ap1"))
                .andExpect(jsonPath("$.data[1].nodeName").value("初审"));

        // 2) 实例新派生 Token 后 nodeId 变化：已预热的 nodeKeyCache 必须按需重建并解析出 ap2/复审
        long parentToken2 = 1002L;
        long ap2NodeId = com.workflow.common.NodeIdCodec.nodeIdFor(parentToken2, "ap2");
        ChangeSet nextCs = new ChangeSet();
        nextCs.setInstanceId(101L);
        nextCs.setLsn(3L);
        nextCs.addTokenSnapshot(com.workflow.runtime.model.ExecutionToken.child(
                parentToken2, parentToken1, "ap2", com.workflow.runtime.model.ScopeType.ROOT, 55L, 1));
        nextCs.getNewTasks().add(new com.workflow.changeset.NewTask(3003L, ap2NodeId, 8L));
        pendingStore.update(101L, nextCs);

        taskMvc.perform(get("/api/v1/instances/101/tasks?includeSubProcess=true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0].id").value(3003))
                .andExpect(jsonPath("$.data[0].nodeDefKey").value("ap2"))
                .andExpect(jsonPath("$.data[0].nodeName").value("复审"));
    }

    @Test
    /** 方法说明：/instances/{id}/audit-logs?includeSubProcess=true 须叠加未落盘审计、去重 DB 基线、聚合子流程并反解节点名与处理人。 */
    void auditLogsOverlayPendingSubProcessesAndEnrichesNodeAndAssignee() throws Exception {
        var auditMapper = mock(com.workflow.persistence.mapper.AuditLogMapper.class);
        var taskMapper = mock(TaskInstanceMapper.class);
        var instanceMapper = mock(com.workflow.persistence.mapper.WorkflowInstanceMapper.class);
        var relationMapper = mock(com.workflow.persistence.mapper.SubProcessRelationMapper.class);
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        var execRepo = TestDoubles.executionTokenRepository();

        String parentDefJson = """
                {"processDefId":55,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","name":"发起","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","name":"初审","type":"APPROVAL","strategy":"OR_SIGN","assignees":[7],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""";
        String childDefJson = """
                {"processDefId":66,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","name":"开始","type":"START","edges":[{"target":"c1"}]},
                  {"key":"c1","name":"子审批","type":"APPROVAL","strategy":"OR_SIGN","assignees":[9],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""";
        var compiler = new com.workflow.definition.compiler.JsonDefinitionCompiler();
        var registry = mock(com.workflow.definition.registry.ProcessDefinitionRegistry.class);
        when(registry.find(55L, 1)).thenReturn(Optional.of(compiler.compileArtifacts(parentDefJson)));
        when(registry.find(66L, 1)).thenReturn(Optional.of(compiler.compileArtifacts(childDefJson)));

        var defRepo = mock(com.workflow.definition.repository.ProcessDefinitionRepository.class);
        when(defRepo.findById(55L)).thenReturn(Optional.of(new com.workflow.persistence.entity.ProcessDefinitionEntity(
                55L, "parentKey", "主流程", 1, parentDefJson, 1, LocalDateTime.now(), LocalDateTime.now())));
        when(defRepo.findById(66L)).thenReturn(Optional.of(new com.workflow.persistence.entity.ProcessDefinitionEntity(
                66L, "childKey", "子流程", 1, childDefJson, 1, LocalDateTime.now(), LocalDateTime.now())));

        long parentToken = 1001L;
        long childToken = 2001L;
        long ap1NodeId = com.workflow.common.NodeIdCodec.nodeIdFor(parentToken, "ap1");
        long c1NodeId = com.workflow.common.NodeIdCodec.nodeIdFor(childToken, "c1");

        // 父流程 START 已落库（验证与 pendingChangeStore 同 LSN 确定性 ID 去重不重复）
        LocalDateTime t0 = LocalDateTime.of(2026, 11, 28, 10, 0, 0);
        LocalDateTime t1 = LocalDateTime.of(2026, 11, 28, 10, 1, 0);
        LocalDateTime t2 = LocalDateTime.of(2026, 11, 28, 10, 2, 0);

        com.workflow.persistence.entity.AuditLogEntity dbStart = new com.workflow.persistence.entity.AuditLogEntity();
        dbStart.setId(com.workflow.common.AuditIdCodec.deterministicId(10L, 101L, parentToken, null, "START", 88L, 0));
        dbStart.setInstanceId(101L);
        dbStart.setNodeId(parentToken);
        dbStart.setOperatorId(88L);
        dbStart.setAction("START");
        dbStart.setEffective(true);
        dbStart.setCreatedAt(t0);

        var rel = new com.workflow.persistence.entity.SubProcessRelationEntity();
        rel.setParentInstanceId(101L);
        rel.setChildInstanceId(201L);
        when(relationMapper.findByParentInstance(101L)).thenReturn(List.of(rel));
        when(relationMapper.findByParentInstance(201L)).thenReturn(List.of());
        when(auditMapper.findByInstanceIds(List.of(101L, 201L), 200)).thenReturn(List.of(dbStart));
        when(taskMapper.selectByIds(anyList())).thenReturn(List.of(task(3001L, 101L, ap1NodeId, 7L, 1, 1L)));

        ChangeSet pStart = new ChangeSet();
        pStart.setInstanceId(101L);
        pStart.setLsn(10L);
        pStart.setInstanceStartChange(new com.workflow.changeset.InstanceStartChange(
                101L, 55L, 1, 88L, "RUNNING", Map.of(), t0, parentToken));
        pStart.addTokenSnapshot(com.workflow.runtime.model.ExecutionToken.root(parentToken, "ap1", 55L, 1));
        pStart.getAuditEntries().add(new com.workflow.changeset.AuditEntry(parentToken, null, 88L, "START", null, true));
        pendingStore.update(101L, pStart);

        ChangeSet pApprove = new ChangeSet();
        pApprove.setInstanceId(101L);
        pApprove.setLsn(11L);
        pApprove.setCurrentNodeChange(new com.workflow.changeset.CurrentNodeChange(101L, ap1NodeId, "ap1", "APPROVED", t1));
        pApprove.getAuditEntries().add(new com.workflow.changeset.AuditEntry(ap1NodeId, 3001L, 88L, "APPROVE", "主审同意", true));
        pendingStore.update(101L, pApprove);

        ChangeSet cApprove = new ChangeSet();
        cApprove.setInstanceId(201L);
        cApprove.setLsn(12L);
        cApprove.setInstanceStartChange(new com.workflow.changeset.InstanceStartChange(
                201L, 66L, 1, 88L, "RUNNING", Map.of(), t1, childToken));
        cApprove.setCurrentNodeChange(new com.workflow.changeset.CurrentNodeChange(201L, c1NodeId, "c1", "APPROVED", t2));
        cApprove.addTokenSnapshot(com.workflow.runtime.model.ExecutionToken.root(childToken, "c1", 66L, 1));
        cApprove.getNewTasks().add(new com.workflow.changeset.NewTask(3002L, c1NodeId, 9L));
        cApprove.getAuditEntries().add(new com.workflow.changeset.AuditEntry(c1NodeId, 3002L, 88L, "APPROVE", "子审同意", true));
        pendingStore.update(201L, cApprove);

        AuditLogController auditController = new AuditLogController(auditMapper);
        auditController.setPendingChangeStore(pendingStore);
        auditController.setSubProcessRelationMapper(relationMapper);
        auditController.setTaskInstanceMapper(taskMapper);
        auditController.setWorkflowInstanceMapper(instanceMapper);
        auditController.setExecutionTokenRepository(execRepo);
        auditController.setProcessDefinitionRegistry(registry);
        auditController.setDefinitionRepository(defRepo);
        auditController.setObjectMapper(tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        MockMvc auditMvc = standalone(auditController);

        auditMvc.perform(get("/api/v1/instances/101/audit-logs?includeSubProcess=true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.length()").value(3))
                .andExpect(jsonPath("$.data[0].instanceId").value(201))
                .andExpect(jsonPath("$.data[0].action").value("APPROVE"))
                .andExpect(jsonPath("$.data[0].nodeDefKey").value("c1"))
                .andExpect(jsonPath("$.data[0].nodeName").value("子审批"))
                .andExpect(jsonPath("$.data[0].assigneeId").value(9))
                .andExpect(jsonPath("$.data[1].instanceId").value(101))
                .andExpect(jsonPath("$.data[1].nodeDefKey").value("ap1"))
                .andExpect(jsonPath("$.data[1].nodeName").value("初审"))
                .andExpect(jsonPath("$.data[1].assigneeId").value(7))
                .andExpect(jsonPath("$.data[2].action").value("START"))
                .andExpect(jsonPath("$.data[2].nodeDefKey").value("start"))
                .andExpect(jsonPath("$.data[2].nodeName").value("发起"));

        // 支持按时间正序并补充 START 兜底与终态 INSTANCE_COMPLETED 里程碑
        LocalDateTime tEnd = LocalDateTime.of(2026, 11, 28, 10, 5, 0);
        var inst101 = new com.workflow.persistence.entity.ProcessInstanceEntity();
        inst101.setId(101L);
        inst101.setProcessDefId(55L);
        inst101.setProcessDefVersion(1);
        inst101.setStatus(com.workflow.common.InstanceStatusCodec.encode("COMPLETED"));
        inst101.setStartedBy(88L);
        inst101.setStartedAt(t0);
        inst101.setFinishedAt(tEnd);
        when(instanceMapper.findInstancesByIds(List.of(101L, 201L))).thenReturn(List.of(inst101));

        auditMvc.perform(get("/api/v1/instances/101/audit-logs?includeSubProcess=true&order=asc"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.length()").value(4))
                .andExpect(jsonPath("$.data[0].action").value("START"))
                .andExpect(jsonPath("$.data[3].action").value("INSTANCE_COMPLETED"))
                .andExpect(jsonPath("$.data[3].nodeDefKey").value("end"));

        // W-05: 批量反查实例与任务处理人，绝不退回逐实例 N+1 查询
        verify(instanceMapper, times(2)).findInstancesByIds(List.of(101L, 201L));
        verify(taskMapper, times(2)).selectByIds(anyList());
        verify(instanceMapper, never()).findInstanceById(any());
        verify(taskMapper, never()).selectByInstanceId(any());
    }

    @Test
    /** 方法说明：异步刷盘窗口内 DB 仍返回待办(status=0)时，/tasks 与 /tasks/{id} 必须叠加 PendingChangeStore 的任务审批与同节点兄弟作废状态。 */
    void taskListAndDetailOverlayPendingTaskAndNodeStatuses() throws Exception {
        TaskInstanceMapper mapper = mock(TaskInstanceMapper.class);
        TaskInstanceEntity approvedTask = task(501L, 901L, 8001L, 88L, 0, 0L);
        TaskInstanceEntity siblingTask = task(502L, 901L, 8001L, 89L, 0, 0L);
        when(mapper.selectAll(org.mockito.ArgumentMatchers.isNull(), org.mockito.ArgumentMatchers.isNull(), eq(20)))
                .thenReturn(List.of(siblingTask, approvedTask));
        when(mapper.selectAll(eq(0), org.mockito.ArgumentMatchers.isNull(), eq(20)))
                .thenReturn(List.of(siblingTask, approvedTask));
        when(mapper.selectById(501L)).thenReturn(approvedTask);

        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(901L);
        cs.setNodeId(8001L);
        cs.setLsn(100L);
        cs.getTaskChanges().add(new com.workflow.changeset.TaskStatusChange(501L, 0, 1, 0L));
        cs.setNodeStatusChange(new com.workflow.changeset.NodeStatusChange(
                com.workflow.common.enums.NodeStatus.PENDING,
                com.workflow.common.enums.NodeStatus.APPROVED,
                0L, "ap1", 8001L));
        pendingStore.update(901L, cs);

        MockMvc mvc = standalone(new TaskQueryController(mapper, pendingStore, null, null, null, new PendingTaskFeed()));

        // 全量列表：501 立即显示已通过(1)，同节点兄弟 502 立即显示已作废(4)
        mvc.perform(get("/api/v1/tasks?limit=20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[?(@.id == 501)].status").value(1))
                .andExpect(jsonPath("$.data[?(@.id == 502)].status").value(4));

        // 待办过滤(status=0)：两条任务均已离开待办态，列表立即为空
        mvc.perform(get("/api/v1/tasks?status=0&limit=20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.length()").value(0));

        // 单条任务详情：立即显示最新状态(1)
        mvc.perform(get("/api/v1/tasks/501"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value(1));
    }

    @Test
    /** 方法说明：读库期间 WriteBuffer 恰好完成刷盘并 evict 时，列表、待办过滤、详情与实例任务查询仍必须保持 status=1。 */
    void taskQueriesStayConsistentWhenWriteBufferEvictsDuringDbRead() throws Exception {
        TaskInstanceMapper mapper = mock(TaskInstanceMapper.class);
        TaskInstanceEntity stalePending = task(501L, 901L, 8001L, 88L, 0, 0L);

        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(901L);
        cs.setNodeId(8001L);
        cs.setLsn(100L);
        cs.getTaskChanges().add(new com.workflow.changeset.TaskStatusChange(501L, 0, 1, 0L));

        when(mapper.selectAll(org.mockito.ArgumentMatchers.isNull(), org.mockito.ArgumentMatchers.isNull(), eq(20)))
                .thenAnswer(invocation -> {
                    pendingStore.evict(901L, 100L);
                    return List.of(stalePending);
                });
        when(mapper.selectAll(eq(0), org.mockito.ArgumentMatchers.isNull(), eq(20)))
                .thenAnswer(invocation -> {
                    pendingStore.evict(901L, 100L);
                    return List.of(stalePending);
                });
        when(mapper.selectById(501L))
                .thenAnswer(invocation -> {
                    pendingStore.evict(901L, 100L);
                    return stalePending;
                });
        when(mapper.selectByInstanceId(901L))
                .thenAnswer(invocation -> {
                    pendingStore.evict(901L, 100L);
                    return List.of(stalePending);
                });

        MockMvc mvc = standalone(new TaskQueryController(mapper, pendingStore, null, null, null, new PendingTaskFeed()));

        pendingStore.update(901L, cs);
        mvc.perform(get("/api/v1/tasks?limit=20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[?(@.id == 501)].status").value(1));

        // evict 后再更新同一已驱逐 LSN（100L）不应复活；使用新 LSN（101L）继续验证各端点
        ChangeSet cs101 = new ChangeSet();
        cs101.setInstanceId(901L);
        cs101.setNodeId(8001L);
        cs101.setLsn(101L);
        cs101.getTaskChanges().add(new com.workflow.changeset.TaskStatusChange(501L, 0, 1, 0L));
        when(mapper.selectAll(eq(0), org.mockito.ArgumentMatchers.isNull(), eq(20)))
                .thenAnswer(invocation -> {
                    pendingStore.evict(901L, 101L);
                    return List.of(stalePending);
                });
        pendingStore.update(901L, cs101);
        mvc.perform(get("/api/v1/tasks?status=0&limit=20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.length()").value(0));

        ChangeSet cs102 = new ChangeSet();
        cs102.setInstanceId(901L);
        cs102.setNodeId(8001L);
        cs102.setLsn(102L);
        cs102.getTaskChanges().add(new com.workflow.changeset.TaskStatusChange(501L, 0, 1, 0L));
        when(mapper.selectById(501L))
                .thenAnswer(invocation -> {
                    pendingStore.evict(901L, 102L);
                    return stalePending;
                });
        pendingStore.update(901L, cs102);
        mvc.perform(get("/api/v1/tasks/501"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value(1));

        ChangeSet cs103 = new ChangeSet();
        cs103.setInstanceId(901L);
        cs103.setNodeId(8001L);
        cs103.setLsn(103L);
        cs103.getTaskChanges().add(new com.workflow.changeset.TaskStatusChange(501L, 0, 1, 0L));
        when(mapper.selectByInstanceId(901L))
                .thenAnswer(invocation -> {
                    pendingStore.evict(901L, 103L);
                    return List.of(stalePending);
                });
        pendingStore.update(901L, cs103);
        mvc.perform(get("/api/v1/instances/901/tasks"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[?(@.id == 501)].status").value(1));
    }

    @Test
    /** 方法说明：读库前快照含旧版本变更（expectedVersion=0 -> status=1）而 DB 已推进到更高版本（version=2, status=0）时，绝不回滚 DB 新状态。 */
    void taskOverlayDoesNotRollbackNewerDbVersionFromPreSnapshot() throws Exception {
        TaskInstanceMapper mapper = mock(TaskInstanceMapper.class);
        TaskInstanceEntity recalledInDb = task(501L, 901L, 8001L, 88L, 0, 2L);

        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        ChangeSet staleApprove = new ChangeSet();
        staleApprove.setInstanceId(901L);
        staleApprove.setNodeId(8001L);
        staleApprove.setLsn(100L);
        staleApprove.getTaskChanges().add(new com.workflow.changeset.TaskStatusChange(501L, 0, 1, 0L));
        staleApprove.setNodeStatusChange(new com.workflow.changeset.NodeStatusChange(
                com.workflow.common.enums.NodeStatus.PENDING,
                com.workflow.common.enums.NodeStatus.APPROVED,
                0L, "ap1", 8001L));
        pendingStore.update(901L, staleApprove);

        when(mapper.selectAll(org.mockito.ArgumentMatchers.isNull(), org.mockito.ArgumentMatchers.isNull(), eq(20)))
                .thenAnswer(invocation -> {
                    pendingStore.evict(901L, 100L);
                    return List.of(recalledInDb);
                });

        MockMvc mvc = standalone(new TaskQueryController(mapper, pendingStore, null, null, null, new PendingTaskFeed()));
        mvc.perform(get("/api/v1/tasks?limit=20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[?(@.id == 501)].status").value(0))
                .andExpect(jsonPath("$.data[?(@.id == 501)].version").value(2));
    }

    @Test
    /** 方法说明：PendingChangeStore 驱逐某 LSN 后拒绝同一/更小 LSN 的晚到重复 update，但接受更高 LSN 的新变更。 */
    void pendingChangeStoreRejectsLateUpdateForEvictedLsn() {
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        ChangeSet cs100 = new ChangeSet();
        cs100.setInstanceId(901L);
        cs100.setLsn(100L);
        cs100.getTaskChanges().add(new com.workflow.changeset.TaskStatusChange(501L, 0, 1, 0L));

        pendingStore.evict(901L, 100L);
        pendingStore.update(901L, cs100);
        org.junit.jupiter.api.Assertions.assertTrue(pendingStore.getAll(901L).isEmpty());

        ChangeSet cs99 = new ChangeSet();
        cs99.setInstanceId(901L);
        cs99.setLsn(99L);
        pendingStore.update(901L, cs99);
        org.junit.jupiter.api.Assertions.assertTrue(pendingStore.getAll(901L).isEmpty());

        ChangeSet cs101 = new ChangeSet();
        cs101.setInstanceId(901L);
        cs101.setLsn(101L);
        pendingStore.update(901L, cs101);
        org.junit.jupiter.api.Assertions.assertEquals(1, pendingStore.getAll(901L).size());
        org.junit.jupiter.api.Assertions.assertEquals(101L, pendingStore.getAll(901L).getFirst().getLsn());
    }

    @Test
    /** 方法说明：静态资源不存在（如 Chrome DevTools 探测请求）应安静返回 404 WF-1404 与友好提示，不返回 500。 */
    void resourceNotFoundReturnsFriendly404() {
        var handler = new WorkflowExceptionHandler();
        var ex = new org.springframework.web.servlet.resource.NoResourceFoundException(
                org.springframework.http.HttpMethod.GET,
                ".well-known/appspecific/com.chrome.devtools.json",
                "/.well-known/appspecific/com.chrome.devtools.json");
        var resp = handler.resourceNotFound(ex);
        org.junit.jupiter.api.Assertions.assertEquals(org.springframework.http.HttpStatus.NOT_FOUND, resp.getStatusCode());
        org.junit.jupiter.api.Assertions.assertNotNull(resp.getBody());
        org.junit.jupiter.api.Assertions.assertFalse(resp.getBody().success());
        org.junit.jupiter.api.Assertions.assertEquals("WF-1404", resp.getBody().errorCode());
        org.junit.jupiter.api.Assertions.assertFalse(resp.getBody().retryable());
        org.junit.jupiter.api.Assertions.assertTrue(resp.getBody().errorMessage().contains("请求的资源不存在"));
        org.junit.jupiter.api.Assertions.assertTrue(resp.getBody().errorMessage().contains("com.chrome.devtools.json"));
    }

    @Test
    /** 方法说明：GET /api/v1/tasks 支持按 taskId 精确查询，命中返回单条，未命中或状态不匹配返回空列表。 */
    void tasksEndpointSupportsExactTaskIdSearch() throws Exception {
        TaskInstanceMapper mapper = mock(TaskInstanceMapper.class);
        TaskInstanceEntity found = task(5001L, 101L, 7001L, 88L, 0, 1L);
        when(mapper.selectById(5001L)).thenReturn(found);
        when(mapper.selectById(9999L)).thenReturn(null);

        MockMvc mvc = standalone(new TaskQueryController(mapper));

        mvc.perform(get("/api/v1/tasks").param("taskId", "5001"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.length()").value(1))
                .andExpect(jsonPath("$.data[0].id").value(5001))
                .andExpect(jsonPath("$.data[0].instanceId").value(101));

        mvc.perform(get("/api/v1/tasks").param("taskId", "5001").param("status", "1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.length()").value(0));

        mvc.perform(get("/api/v1/tasks").param("taskId", "9999"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.length()").value(0));

        mvc.perform(get("/api/v1/tasks").param("taskId", "not-a-number"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-1001"));
    }

    /** 方法说明：构建启用幂等切面且默认严格操作人校验的独立 MockMvc。 */
    private MockMvc standaloneApproval(ApprovalController controller) {
        return standaloneApproval(controller, false);
    }

    /** 方法说明：构建挂载幂等切面并按需启用请求体操作人兜底的独立 MockMvc。 */
    private MockMvc standaloneApproval(ApprovalController controller, boolean allowBodyOperatorFallback) {
        AspectJProxyFactory proxyFactory = new AspectJProxyFactory(controller);
        proxyFactory.addAspect(new IdempotentCommandAspect(
                new IdempotencyGuard(TestDoubles.idempotencyStore(), java.time.Duration.ofMinutes(30))));
        return standalone(proxyFactory.getProxy(), allowBodyOperatorFallback);
    }

    /** 方法说明：构建使用统一异常映射与默认严格操作人解析的独立 MockMvc。 */
    private MockMvc standalone(Object controller) {
        return standalone(controller, false);
    }

    /** 方法说明：构建使用统一异常映射、操作人解析与 JSON 转换器的独立 MockMvc。 */
    private MockMvc standalone(Object controller, boolean allowBodyOperatorFallback) {
        OperatorIdentityResolver operatorResolver =
                new OperatorIdentityResolver(allowBodyOperatorFallback);
        return MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new WorkflowExceptionHandler(),
                        new OperatorIdentityAdvice(operatorResolver))
                .setCustomArgumentResolvers(new OperatorIdArgumentResolver(operatorResolver))
                .setMessageConverters(jsonConverter)
                .build();
    }

    /** 方法说明：构造指定字段的 TaskInstanceEntity 测试数据。 */
    private static TaskInstanceEntity task(Long id, Long instanceId, Long nodeId,
                                           Long assigneeId, Integer status, Long version) {
        TaskInstanceEntity entity = new TaskInstanceEntity();
        entity.setId(id);
        entity.setInstanceId(instanceId);
        entity.setNodeId(nodeId);
        entity.setAssigneeId(assigneeId);
        entity.setStatus(status);
        entity.setVersion(version);
        entity.setCreatedAt(LocalDateTime.now());
        return entity;
    }
}
