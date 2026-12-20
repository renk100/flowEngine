/** 模块说明：辅助 HTTP 端点契约测试——覆盖集群归属、激活意图管理、批量驳回与任务操作上下文。 */
package com.workflow.api.controller;

import com.workflow.TestDoubles;
import com.workflow.api.dto.Command;
import com.workflow.api.idempotent.IdempotentCommandAspect;
import com.workflow.api.security.OperatorIdArgumentResolver;
import com.workflow.api.security.OperatorIdentityAdvice;
import com.workflow.api.security.OperatorIdentityResolver;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.infra.idempotent.IdempotencyGuard;
import com.workflow.persistence.entity.ActivationIntentEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.ActivationIntentMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.resolver.BatchTaskApprovalService;
import com.workflow.resolver.CommandResolver;
import com.workflow.resolver.ResolveResult;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class AuxiliaryEndpointsApiTest {

    private final JsonMapper objectMapper = JsonMapper.builder().findAndAddModules().build();
    private final JacksonJsonHttpMessageConverter jsonConverter =
            new JacksonJsonHttpMessageConverter(objectMapper);

    @Test
    /** 方法说明：集群身份与分片归属端点返回网关路由所需的 nodeId/shardKey/ownerNodeId/local 字段。 */
    void clusterEndpointsExposeIdentityAndShardOwnership() throws Exception {
        ModuloShardOwnership ownership = new ModuloShardOwnership(64, 1, 2);
        long instanceId = 101L;
        int expectedShard = ownership.shardOf(instanceId);
        int expectedOwner = ownership.ownerNodeOfShard(expectedShard);
        MockMvc mvc = standalone(new ClusterController(ownership));

        mvc.perform(get("/api/v1/cluster/identity"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.nodeId").value(1))
                .andExpect(jsonPath("$.data.nodeCount").value(2))
                .andExpect(jsonPath("$.data.shardCount").value(64));

        mvc.perform(get("/api/v1/cluster/shard-owner").param("instanceId", String.valueOf(instanceId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.instanceId").value(instanceId))
                .andExpect(jsonPath("$.data.shardKey").value(expectedShard))
                .andExpect(jsonPath("$.data.ownerNodeId").value(expectedOwner))
                .andExpect(jsonPath("$.data.localNodeId").value(1))
                .andExpect(jsonPath("$.data.local").value(expectedOwner == 1));
    }

    @Test
    /** 方法说明：激活意图管理面支持按实例/状态查询，并仅允许重试 FAILED 意图触发异步续跑。 */
    void activationIntentAdminEndpointsQueryAndRetry() throws Exception {
        ActivationIntentMapper mapper = mock(ActivationIntentMapper.class);
        KernelCommandSubmitter submitter = mock(KernelCommandSubmitter.class);
        ActivationIntentEntity failed = new ActivationIntentEntity();
        failed.setId(9001L);
        failed.setInstanceId(101L);
        failed.setTokenId(1001L);
        failed.setNodeKey("approval");
        failed.setStatus(4);
        failed.setAttemptCount(5);
        failed.setLastError("downstream unavailable");
        when(mapper.selectByFilter(101L, 4, 200)).thenReturn(List.of(failed));
        when(mapper.selectById(9001L)).thenReturn(failed);
        when(mapper.resetForRetry(9001L)).thenReturn(1);
        MockMvc mvc = standalone(new ActivationIntentAdminController(mapper, submitter));

        mvc.perform(get("/api/v1/admin/activation-intents")
                        .param("instanceId", "101")
                        .param("status", "4"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data[0].id").value(9001))
                .andExpect(jsonPath("$.data[0].status").value(4))
                .andExpect(jsonPath("$.data[0].lastError").value("downstream unavailable"));

        mvc.perform(post("/api/v1/admin/activation-intents/9001/retry"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data").value(true));
        verify(submitter).triggerAsyncContinuation(101L);

        mvc.perform(post("/api/v1/admin/activation-intents/9999/retry"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-1001"));
    }

    @Test
    /** 方法说明：批量驳回/批量通过端点正确构造子命令动作与幂等键，并按输入顺序汇总逐条结果。 */
    void batchEndpointsSubmitAppropriateCommandsAndAggregateResults() throws Exception {
        CommandResolver resolver = mock(CommandResolver.class);
        when(resolver.resolve(any())).thenReturn(new ResolveResult(true, 101L, 5001L));
        ApprovalController controller = new ApprovalController(resolver);
        BatchTaskApprovalService batchService = new BatchTaskApprovalService(resolver, null, null);
        controller.setBatchTaskApprovalService(batchService);
        MockMvc mvc = standaloneApproval(controller);
        try {
            mvc.perform(post("/api/v1/tasks/batch-reject")
                            .header("X-Operator-Id", "88")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"commandId":"batch-r","taskIds":[10,11],"opinion":"批量驳回"}"""))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.action").value("REJECT"))
                    .andExpect(jsonPath("$.data.total").value(2))
                    .andExpect(jsonPath("$.data.succeeded").value(2))
                    .andExpect(jsonPath("$.data.failed").value(0))
                    .andExpect(jsonPath("$.data.results[0].taskId").value(10))
                    .andExpect(jsonPath("$.data.results[1].taskId").value(11));

            mvc.perform(post("/api/v1/tasks/batch-approve")
                            .header("X-Operator-Id", "88")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("""
                                    {"commandId":"batch-a","taskIds":[12],"opinion":"批量通过",
                                     "variables":{"amount":200}}"""))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.action").value("APPROVE"))
                    .andExpect(jsonPath("$.data.succeeded").value(1));

            ArgumentCaptor<Command> captor = ArgumentCaptor.forClass(Command.class);
            verify(resolver, times(3)).resolve(captor.capture());
            List<Command> commands = captor.getAllValues();
            assertTrue(commands.subList(0, 2).stream()
                    .allMatch(command -> command.getAction() == ActionType.REJECT));
            assertEquals("batch-r:10", commands.get(0).getCommandId());
            assertEquals("batch-r:11", commands.get(1).getCommandId());
            assertEquals(ActionType.APPROVE, commands.get(2).getAction());
            assertEquals(200, ((java.util.Map<?, ?>) commands.get(2).getExtra().get("variables")).get("amount"));
        } finally {
            batchService.close();
        }
    }

    @Test
    /** 方法说明：任务操作上下文端点返回节点类型、退回策略与动态指派规则，任务不存在时返回 WF-1404。 */
    void taskActionContextEndpointExposesReturnPolicyAndDesignationRules() throws Exception {
        long nodeId = NodeIdCodec.nodeIdFor(1001L, "a");
        TaskInstanceEntity task = new TaskInstanceEntity();
        task.setId(10L);
        task.setInstanceId(101L);
        task.setNodeId(nodeId);
        task.setAssigneeId(7L);
        task.setStatus(0);
        task.setVersion(1L);
        task.setCreatedAt(LocalDateTime.now());
        TaskInstanceMapper mapper = mock(TaskInstanceMapper.class);
        when(mapper.selectById(10L)).thenReturn(task);
        when(mapper.selectById(404L)).thenReturn(null);

        WorkflowInstanceMapper instanceMapper = mock(WorkflowInstanceMapper.class);
        ProcessInstanceEntity instance = new ProcessInstanceEntity();
        instance.setId(101L);
        instance.setProcessDefId(55L);
        instance.setProcessDefVersion(2);
        when(instanceMapper.findInstanceById(101L)).thenReturn(Optional.of(instance));

        String defJson = """
                {"nodes":[
                  {"key":"start","type":"START","edges":[{"target":"a"}]},
                  {"key":"a","type":"APPROVAL","name":"初审","strategy":"OR_SIGN","assignees":[7],
                    "returnPolicy":{"mode":"SEQUENTIAL"},
                    "designations":[{"targetNodeKey":"b","type":"ASSIGNEE","required":false,"multiple":true,
                    "candidateAssigneeIds":[201,202],"useTargetNodeAssignees":true}],
                    "edges":[{"target":"b"}]},
                  {"key":"b","type":"APPROVAL","name":"复审","strategy":"OR_SIGN","assignees":[201,301],
                    "edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""";
        var compiled = new JsonDefinitionCompiler().compileArtifacts(defJson);
        ProcessDefinitionRegistry registry = mock(ProcessDefinitionRegistry.class);
        when(registry.find(55L, 2)).thenReturn(Optional.of(compiled));
        var execRepo = TestDoubles.executionTokenRepository();
        execRepo.save(101L, 1L, ExecutionToken.root(1001L, "a", 55L, 2));

        TaskQueryController controller = new TaskQueryController(
                mapper, null, instanceMapper, execRepo, registry, null);
        MockMvc mvc = standalone(controller);

        mvc.perform(get("/api/v1/tasks/10/action-context"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.taskId").value(10))
                .andExpect(jsonPath("$.data.nodeDefKey").value("a"))
                .andExpect(jsonPath("$.data.nodeType").value("APPROVAL"))
                .andExpect(jsonPath("$.data.isStartReturnTask").value(false))
                .andExpect(jsonPath("$.data.willCompleteNodeOnApprove").value(true))
                .andExpect(jsonPath("$.data.returnPolicy.mode").value("SEQUENTIAL"))
                .andExpect(jsonPath("$.data.designationRules[0].targetNodeKey").value("b"))
                .andExpect(jsonPath("$.data.designationRules[0].designationType").value("ASSIGNEE"))
                .andExpect(jsonPath("$.data.designationRules[0].candidateAssigneeIds[0]").value(201))
                .andExpect(jsonPath("$.data.designationRules[0].candidateAssigneeIds[2]").value(301))
                .andExpect(jsonPath("$.data.designationRules[0].useTargetNodeAssignees").value(true))
                .andExpect(jsonPath("$.data.designationRules[0].candidateRestricted").value(true));

        mvc.perform(get("/api/v1/tasks/404/action-context"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(false))
                .andExpect(jsonPath("$.errorCode").value("WF-1404"));
    }

    /** 方法说明：构建带统一切面与操作人解析器的独立 MockMvc（批量端点需经幂等切面）。 */
    private MockMvc standaloneApproval(ApprovalController controller) {
        AspectJProxyFactory proxyFactory = new AspectJProxyFactory(controller);
        proxyFactory.addAspect(new IdempotentCommandAspect(
                new IdempotencyGuard(TestDoubles.idempotencyStore(), Duration.ofMinutes(30))));
        return standalone(proxyFactory.getProxy());
    }

    /** 方法说明：构建带统一异常映射与操作人参数解析的独立 MockMvc。 */
    private MockMvc standalone(Object controller) {
        OperatorIdentityResolver operatorResolver = new OperatorIdentityResolver(false);
        return MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new WorkflowExceptionHandler(),
                        new OperatorIdentityAdvice(operatorResolver))
                .setCustomArgumentResolvers(new OperatorIdArgumentResolver(operatorResolver))
                .setMessageConverters(jsonConverter)
                .build();
    }
}
