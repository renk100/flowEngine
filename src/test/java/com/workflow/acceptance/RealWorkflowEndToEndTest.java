/** 模块说明：通过真实 HTTP、MySQL、Redis、Hikari 和异步运行时执行完整流程链路验收。 */
package com.workflow.acceptance;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 默认关闭的真实环境验收：开启后不清理数据，便于直接在 MySQL 表中核对完整链路。
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_REAL_E2E", matches = "true")
class RealWorkflowEndToEndTest {
    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    /** 方法说明：执行部署、启动、任务创建、审批、节点离开、实例完成和数据库核验全流程。 */
    void runsDeployStartApproveAndPersistedFlow() throws Exception {
        String keyName = "real-e2e-" + UUID.randomUUID();
        String definitionJson = """
                {
                  "processDefId": 1,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"approve"}]},
                    {"key":"approve","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[0],"edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        Map<String, Object> deploy = post("/api/v1/definitions/deploy", Map.of(
                "keyName", keyName, "name", "真实端到端验收", "definitionJson", definitionJson));
        assertTrue(Boolean.TRUE.equals(deploy.get("success")), deploy.toString());
        Map<String, Object> definition = data(deploy);
        long processDefId = number(definition.get("id"));
        int version = (int) number(definition.get("version"));

        Map<String, Object> start = post("/api/v1/instances/start", Map.of(
                "processDefId", processDefId, "definitionVersion", version,
                "startedBy", 0L, "variables", Map.of("amount", 1200)));
        assertTrue(Boolean.TRUE.equals(start.get("success")), start.toString());
        long instanceId = number(data(start).get("instanceId"));

        long taskId = awaitLong("SELECT id FROM task_instance WHERE instance_id=? AND status=0 ORDER BY id LIMIT 1", instanceId);
        assertTrue(taskId > 0, "approval task was not persisted");

        Map<String, Object> approve = post("/api/v1/tasks/" + taskId + "/approve", Map.of(
                "commandId", "real-e2e-approve-" + instanceId, "opinion", "真实验收通过"));
        assertTrue(Boolean.TRUE.equals(approve.get("success")), approve.toString());

        awaitEquals(1L, "SELECT status FROM process_instance WHERE id=?", instanceId);
        awaitEquals(1L, "SELECT status FROM task_instance WHERE id=?", taskId);
        assertTrue(awaitLong("SELECT COUNT(*) FROM pending_change WHERE instance_id=?", instanceId) >= 2);
        assertTrue(awaitLong("SELECT COUNT(*) FROM audit_log WHERE instance_id=?", instanceId) >= 1);
        assertTrue(awaitLong("SELECT COUNT(*) FROM node_transition_log WHERE instance_id=?", instanceId) >= 1);
        assertTrue(awaitLong("SELECT COUNT(*) FROM node_aggregate WHERE instance_id=?", instanceId) >= 2);
        long eventCount = awaitLong("SELECT COUNT(*) FROM event_outbox WHERE instance_id=?", instanceId);
        assertTrue(eventCount >= 1, "event outbox count=" + eventCount);

        System.out.printf("real-e2e flow processDefId=%d version=%d instanceId=%d taskId=%d pendingChanges=%d audits=%d transitions=%d events=%d%n",
                processDefId, version, instanceId, taskId,
                awaitLong("SELECT COUNT(*) FROM pending_change WHERE instance_id=?", instanceId),
                awaitLong("SELECT COUNT(*) FROM audit_log WHERE instance_id=?", instanceId),
                awaitLong("SELECT COUNT(*) FROM node_transition_log WHERE instance_id=?", instanceId),
                eventCount);
    }

    /** 方法说明：提交真实 HTTP JSON 请求，统一设置 JSON 请求头。 */
    private Map<String, Object> post(String path, Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        var response = restTemplate.postForEntity("http://localhost:" + port + path,
                new HttpEntity<>(body, headers), Map.class);
        assertEquals(200, response.getStatusCode().value(), response.toString());
        assertNotNull(response.getBody());
        return response.getBody();
    }

    /** 方法说明：从统一响应中提取 data 映射。 */
    @SuppressWarnings("unchecked")
    private Map<String, Object> data(Map<String, Object> response) {
        return (Map<String, Object>) response.get("data");
    }

    /** 方法说明：将数值对象转换为 long。 */
    private long number(Object value) {
        return ((Number) value).longValue();
    }

    /** 方法说明：等待异步 WriteBuffer 把业务表刷盘，避免把最终一致窗口误判为流程失败。 */
    private long awaitLong(String sql, Object... args) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            Long value = queryLongOrZero(sql, args);
            if (value != null && value > 0) {
                return value;
            }
            Thread.sleep(100);
        }
        return queryLongOrZero(sql, args);
    }

    /** 方法说明：等待指定数据库状态达到期望值。 */
    private void awaitEquals(long expected, String sql, Object... args) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            Long value = queryLongOrZero(sql, args);
            if (value != null && value == expected) {
                return;
            }
            Thread.sleep(100);
        }
        assertEquals(expected, queryLongOrZero(sql, args));
    }

    /** 方法说明：异步落库窗口内无记录时返回 0，避免把空结果误判为数据库异常。 */
    private Long queryLongOrZero(String sql, Object... args) {
        try {
            Long value = jdbcTemplate.queryForObject(sql, Long.class, args);
            return value == null ? 0L : value;
        } catch (EmptyResultDataAccessException ignored) {
            return 0L;
        }
    }
}
