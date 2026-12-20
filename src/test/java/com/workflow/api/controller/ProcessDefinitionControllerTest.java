/** 模块说明：验证 ProcessDefinition REST API 控制器。 */
package com.workflow.api.controller;

import com.workflow.TestDoubles;
import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.DeployProcessDefinitionRequest;
import com.workflow.api.dto.ProcessDefinitionView;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.definition.service.ProcessDefinitionService;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessDefinitionControllerTest {

    /** 方法说明：验证控制器部署流程定义后可查询列表与详情，列表项不返回定义 JSON。 */
    @Test
    void controllerDeploysProcessDefinitionAndExposesListAndDetail() {
        var service = new ProcessDefinitionService(
                TestDoubles.processDefinitionRepository(),
                new InMemoryProcessDefinitionRegistry(),
                new JsonDefinitionCompiler(),
                new AtomicLong(5000L)::incrementAndGet);
        var controller = new ProcessDefinitionController(service);

        String json = """
                {
                  "processDefId": 500,
                  "version": 1,
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        ApiResponse<ProcessDefinitionView> deployResponse = controller.deploy(
                new DeployProcessDefinitionRequest("leaveProcess", "请假流程", json));

        assertTrue(deployResponse.success());
        assertEquals(5001L, deployResponse.data().id());
        assertEquals("leaveProcess", deployResponse.data().keyName());
        assertEquals(1, deployResponse.data().version());
        assertEquals("start", deployResponse.data().startNodeKey());
        assertEquals(2, deployResponse.data().nodeCount());

        ApiResponse<List<ProcessDefinitionView>> listResponse = controller.listAll();
        assertTrue(listResponse.success());
        assertEquals(1, listResponse.data().size());
        assertEquals("start", listResponse.data().getFirst().startNodeKey());
        assertEquals(2, listResponse.data().getFirst().nodeCount());
        assertNull(listResponse.data().getFirst().definitionJson());

        ApiResponse<ProcessDefinitionView> detailResponse = controller.getById(5001L);
        assertTrue(detailResponse.success());
        assertEquals("请假流程", detailResponse.data().name());
        assertNotNull(detailResponse.data().definitionJson());
    }

    /** 方法说明：验证列表接口仅读取摘要列，不回退全字段查询，且摘要项 definitionJson 为 null。 */
    @Test
    void listAllReadsSummaryColumnsWithoutDefinitionJson() {
        ProcessDefinitionEntity summaryOnly = new ProcessDefinitionEntity(
                6001L, "expenseFlow", "报销流程", 3, "entry", 7, null, 1,
                LocalDateTime.now(), LocalDateTime.now());
        ProcessDefinitionRepository stubRepo = new ProcessDefinitionRepository() {
            /** 方法说明：保存流程定义的桩实现，测试中不执行落库。 */
            @Override public void save(ProcessDefinitionEntity entity) { }
            /** 方法说明：按主键查询流程定义的桩实现，固定返回空。 */
            @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.empty(); }
            /** 方法说明：按 keyName 与版本查询流程定义的桩实现，固定返回空。 */
            @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) { return Optional.empty(); }
            /** 方法说明：全字段查询桩实现，调用即失败以证明列表接口不会回退该方法。 */
            @Override public List<ProcessDefinitionEntity> findAll() { throw new AssertionError("listAll 不应回退全字段 findAll"); }
            /** 方法说明：返回预置摘要记录，验证 listAll 优先读取摘要列。 */
            @Override public List<ProcessDefinitionEntity> findAllSummaries() { return List.of(summaryOnly); }
            /** 方法说明：返回下一版本号的桩实现，固定返回 1。 */
            @Override public int getNextVersion(String keyName) { return 1; }
        };
        var service = new ProcessDefinitionService(
                stubRepo,
                new InMemoryProcessDefinitionRegistry(),
                new JsonDefinitionCompiler(),
                () -> 1L);
        var controller = new ProcessDefinitionController(service);

        ApiResponse<List<ProcessDefinitionView>> response = controller.listAll();

        assertTrue(response.success());
        assertEquals(1, response.data().size());
        ProcessDefinitionView item = response.data().getFirst();
        assertEquals(6001L, item.id());
        assertEquals("expenseFlow", item.keyName());
        assertEquals("entry", item.startNodeKey());
        assertEquals(7, item.nodeCount());
        assertNull(item.definitionJson());
    }
}
