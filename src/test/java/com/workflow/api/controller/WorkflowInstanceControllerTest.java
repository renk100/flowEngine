/** 模块说明：验证流程实例控制面 HTTP Controller。 */
package com.workflow.api.controller;

import com.workflow.TestDoubles;
import com.workflow.api.dto.StartWorkflowHttpRequest;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.PendingChangeStore;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowInstanceControllerTest {

    @Test
    /** 方法说明：验证发起流程后可通过 Controller 查询实例、状态、当前节点和记录。 */
    void controllerStartsWorkflowAndQueriesEngineViews() {
        var registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":200,"version":3,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        var instanceRepo = TestDoubles.workflowInstanceRepository();
        var execRepo = TestDoubles.executionTokenRepository();
        var execCache = new L1ExecutionTokenCache(100);
        var stateCache = new PendingChangeStore();

        WorkflowInstanceService service = new WorkflowInstanceService(
                instanceRepo,
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                execRepo);
        InstanceQueryService queryService = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);
        WorkflowInstanceController controller = new WorkflowInstanceController(service, queryService);

        var started = controller.start(new StartWorkflowHttpRequest(
                200L, 3, 88L, Map.of("amount", 1200)));

        assertTrue(started.success());
        assertEquals(1001L, started.data().instanceId());
        assertEquals("RUNNING", controller.status(1001L).data().status());
        assertEquals("START", controller.records(1001L).data().getFirst().transitionType());
        assertEquals(1200, controller.detail(1001L).data().variables().get("amount"));
    }

    @Test
    /** 方法说明：验证查询不存在实例时返回稳定错误响应。 */
    void controllerReturnsNotFoundForUnknownInstance() {
        var instanceRepo = TestDoubles.workflowInstanceRepository();
        var execRepo = TestDoubles.executionTokenRepository();
        var execCache = new L1ExecutionTokenCache(100);
        var stateCache = new PendingChangeStore();
        var registry = new InMemoryProcessDefinitionRegistry();

        WorkflowInstanceService service = new WorkflowInstanceService(
                instanceRepo,
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                execRepo);
        InstanceQueryService queryService = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);
        WorkflowInstanceController controller = new WorkflowInstanceController(service, queryService);

        var response = controller.detail(404L);

        assertFalse(response.success());
        assertEquals("WF-1404", response.errorCode());
    }
}
