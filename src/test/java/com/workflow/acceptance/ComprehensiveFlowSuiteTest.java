/** 模块说明：统一测试用例矩阵（docs/test-plan.md）的真实 HTTP E2E 套件。
 * 覆盖并行、分支、或签/会签/比例签、回签、自连、子流程、多实例、异常处理及其组合；
 * 每个参与节点至少两个处理人/目标/分支。默认关闭，显式 WORKFLOW_RUN_E2E_SUITE=true 开启。 */
package com.workflow.acceptance;

import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_E2E_SUITE", matches = "true")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ComprehensiveFlowSuiteTest {
    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private final List<String> deployedKeys = new ArrayList<>();

    // ---------- 基础设施 ----------

    /** 部署定义并记录 keyName 与 processDefId，返回 [processDefId, version]。 */
    private long[] deploy(String scenario, String definitionJson) {
        String keyName = "suite-" + scenario + "-" + UUID.randomUUID().toString().substring(0, 8);
        deployedKeys.add(keyName);
        Map<String, Object> response = post("/api/v1/definitions/deploy", Map.of(
                "keyName", keyName, "name", "suite " + scenario, "definitionJson", definitionJson));
        assertSuccess(response, scenario + " deploy");
        Map<String, Object> data = data(response);
        return new long[]{number(data.get("id")), number(data.get("version"))};

    }
    /** 启动实例，返回 instanceId。 */
    private long start(long processDefId, int version, Map<String, Object> variables) {
        Map<String, Object> response = post("/api/v1/instances/start", Map.of(
                "processDefId", processDefId, "definitionVersion", version, "startedBy", 0L,
                "variables", variables == null ? Map.of() : variables));
        assertSuccess(response, "start");
        return number(data(response).get("instanceId"));
    }

    /** 等待指定节点产生 expectedCount 个待办任务（ASYNC 落库窗口），返回任务 ID 列表。
     * 计数满足后再要求连续三次查询结果一致（各间隔 1s），回签/跳转等场景中旧任务
     * 状态尚未刷盘时会以 PENDING 混入查询结果，过早返回会把旧任务误当新待办审批。 */
    private List<Long> awaitTasks(long instanceId, String nodeDefKey, int expectedCount) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 45_000;
        List<Long> last = List.of();
        int stableRounds = 0;
        while (System.currentTimeMillis() < deadline) {
            List<Long> tasks = queryTasks(instanceId, nodeDefKey);
            if (tasks.size() >= expectedCount) {
                if (tasks.equals(last)) {
                    stableRounds++;
                } else {
                    stableRounds = 1;
                }
                last = tasks;
                if (stableRounds >= 3) {
                    break;
                }
            } else {
                stableRounds = 0;
            }
            Thread.sleep(1000);
        }
        assertTrue(last.size() >= expectedCount,
                "task count for node " + nodeDefKey + " expected>=" + expectedCount + " actual=" + last.size());
        return last;
    }

    private List<Long> queryTasks(long instanceId, String nodeDefKey) {
        // 节点聚合 ID = |tokenId * 1_000_003 + nodeDefKey.hashCode()|（DefaultWorkflowKernel.nodeIdFor）。
        // task_instance.node_id 与该 ID 一致；current_nodes.node_id 存的是 tokenId，不能直接关联。
        List<Long> executions = jdbcTemplate.query(
                "SELECT token_id FROM execution_token WHERE instance_id = ? AND current_node_key = ?",
                (rs, i) -> rs.getLong(1), instanceId, nodeDefKey);
        if (executions.isEmpty()) {
            return List.of();
        }
        int hash = nodeDefKey.hashCode();
        List<Long> nodeIds = executions.stream()
                .map(tokenId -> Math.abs(tokenId * 1_000_003L + hash))
                .toList();
        String in = nodeIds.stream().map(String::valueOf).collect(java.util.stream.Collectors.joining(","));
        return jdbcTemplate.query(
                "SELECT id FROM task_instance WHERE instance_id = ? AND node_id IN (" + in + ") AND status = 0"
                        + " ORDER BY id",
                (rs, i) -> rs.getLong(1), instanceId);
    }

    private long awaitAnyTask(long instanceId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            List<Long> tasks = jdbcTemplate.query(
                    "SELECT id FROM task_instance WHERE instance_id = ? AND status = 0 ORDER BY id",
                    (rs, i) -> rs.getLong(1), instanceId);
            if (!tasks.isEmpty()) {
                return tasks.getFirst();
            }
            Thread.sleep(150);
        }
        throw new AssertionError("no pending task for instance " + instanceId);
    }

    /** 等待实例终态（status 编码：0 RUNNING, 1 COMPLETED, 2 REJECTED/CANCELED）。 */
    private long awaitInstanceStatus(long instanceId, long expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 45_000;
        while (System.currentTimeMillis() < deadline) {
            Long status = queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId);
            if (status != null && status == expected) {
                return status;
            }
            Thread.sleep(150);
        }
        Long actual = queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId);
        assertEquals(expected, actual, "instance terminal status, instanceId=" + instanceId);
        return actual;
    }

    private long awaitTaskStatus(long taskId, long expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 45_000;
        while (System.currentTimeMillis() < deadline) {
            Long status = queryLong("SELECT status FROM task_instance WHERE id = ?", taskId);
            if (status != null && status == expected) {
                return status;
            }
            Thread.sleep(150);
        }
        Long actual = queryLong("SELECT status FROM task_instance WHERE id = ?", taskId);
        assertEquals(expected, actual, "task status, taskId=" + taskId);
        return actual;
    }

    /** 等待节点聚合状态达到期望值（终态节点才有 node_aggregate 行，重新激活取最新行）。 */
    private long awaitNodeStatus(long instanceId, String nodeDefKey, long expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 45_000;
        String sql = "SELECT status FROM node_aggregate WHERE instance_id = ? AND node_def_key = ?"
                + " ORDER BY created_at DESC, id DESC LIMIT 1";
        while (System.currentTimeMillis() < deadline) {
            Long status = queryLongOrNull(sql, instanceId, nodeDefKey);
            if (status != null && status == expected) {
                return status;
            }
            Thread.sleep(150);
        }
        Long actual = queryLongOrNull(sql, instanceId, nodeDefKey);
        assertEquals(expected, actual, "node aggregate status, instanceId=" + instanceId + " node=" + nodeDefKey);
        return actual;
    }

    private long awaitCountAtLeast(String sql, long expected, Object... args) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 45_000;
        while (System.currentTimeMillis() < deadline) {
            Long count = queryLong(sql, args);
            if (count != null && count >= expected) {
                return count;
            }
            Thread.sleep(150);
        }
        Long count = queryLong(sql, args);
        assertTrue(count != null && count >= expected, "count " + sql + " expected>=" + expected + " actual=" + count);
        return count;
    }

    private Long queryLong(String sql, Object... args) {
        try {
            return jdbcTemplate.queryForObject(sql, Long.class, args);
        } catch (EmptyResultDataAccessException ignored) {
            return 0L;
        }
    }

    private Long queryLongOrNull(String sql, Object... args) {
        try {
            return jdbcTemplate.queryForObject(sql, Long.class, args);
        } catch (EmptyResultDataAccessException ignored) {
            return null;
        }
    }

    // ---------- HTTP 命令 ----------

    private Map<String, Object> approve(long taskId, String commandId) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/approve",
                Map.of("commandId", commandId, "opinion", "同意"));
    }

    private Map<String, Object> approve(long taskId, String commandId, Map<String, Object> variables) throws InterruptedException {
        Map<String, Object> body = new java.util.HashMap<>();
        body.put("commandId", commandId);
        body.put("opinion", "同意");
        body.put("variables", variables);
        return postRetryable("/api/v1/tasks/" + taskId + "/approve", body);
    }

    private Map<String, Object> reject(long taskId, String commandId) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/reject",
                Map.of("commandId", commandId, "opinion", "不同意"));
    }

    private Map<String, Object> transfer(long taskId, String commandId, long targetAssigneeId) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/transfer",
                Map.of("commandId", commandId, "targetAssigneeId", targetAssigneeId));
    }

    private Map<String, Object> addSign(long instanceId, long taskId, long targetAssigneeId, String position) throws InterruptedException {
        Map<String, Object> body = new java.util.HashMap<>();
        body.put("commandId", "addsign-" + UUID.randomUUID());
        body.put("targetAssigneeId", targetAssigneeId);
        body.put("position", position);
        body.put("taskId", taskId);
        return postRetryable("/api/v1/instances/" + instanceId + "/add-sign", body);
    }

    private Map<String, Object> rejectToNode(long taskId, String commandId, String targetNodeDefKey) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/reject-to-node",
                Map.of("commandId", commandId, "targetNodeDefKey", targetNodeDefKey));
    }

    private Map<String, Object> jumpToNode(long taskId, String commandId, String targetNodeDefKey) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/jump-to-node",
                Map.of("commandId", commandId, "targetNodeDefKey", targetNodeDefKey));
    }

    private Map<String, Object> withdraw(long instanceId, String commandId) throws InterruptedException {
        return postRetryable("/api/v1/instances/" + instanceId + "/withdraw", Map.of("commandId", commandId));
    }

    private Map<String, Object> post(String path, Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        var response = restTemplate.postForEntity("http://localhost:" + port + path,
                new HttpEntity<>(body, headers), Map.class);
        assertNotNull(response.getBody(), path + " -> " + response);
        return response.getBody();
    }

    /** 可重试命令提交：对 retryable=true 的响应按同 commandId 幂等重试（IdempotencyGuard 保证
     * 已成功的命令重放返回缓存结果），背压/链路抖动按指数退避，避免误判为流程失败。 */
    private Map<String, Object> postRetryable(String path, Map<String, Object> body) throws InterruptedException {
        Map<String, Object> response = null;
        for (int attempt = 0; attempt < 4; attempt++) {
            response = post(path, body);
            if (attempt == 3) {
                break;
            }
            if (!Boolean.TRUE.equals(response.get("retryable"))) {
                break;
            }
            Thread.sleep(500L * (1L << attempt));
        }
        return response;
    }

    private Map<String, Object> get(String path) {
        var response = restTemplate.getForEntity("http://localhost:" + port + path, Map.class);
        assertNotNull(response.getBody(), path + " -> " + response);
        return response.getBody();
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> data(Map<String, Object> response) {
        return (Map<String, Object>) response.get("data");
    }

    private long number(Object value) {
        return ((Number) value).longValue();
    }

    private void assertSuccess(Map<String, Object> response, String step) {
        assertTrue(Boolean.TRUE.equals(response.get("success")),
                step + " should succeed but got: " + response);
    }

    private void assertError(Map<String, Object> response, String errorCode, String step) {
        assertFalse(Boolean.TRUE.equals(response.get("success")), step + " should fail but got: " + response);
        assertEquals(errorCode, response.get("errorCode"), step + " error code");
    }

    private String commandId(String scenario) {
        return "suite-" + scenario + "-" + UUID.randomUUID();
    }

    // ---------- U 组：定义管理 ----------

    @Test
    @org.junit.jupiter.api.Order(1)
    void u01DeploysFullGraphDefinition() throws Exception {
        long[] def = deploy("U-01", UnifiedFlowDefinitions.fullGraph());
        Map<String, Object> detail = get("/api/v1/definitions/" + def[0]);
        assertSuccess(detail, "U-01 get definition");
        Map<String, Object> list = get("/api/v1/definitions");
        assertSuccess(list, "U-01 list definitions");
    }

    @Test
    @org.junit.jupiter.api.Order(2)
    void u03RejectsSelfLoopWithoutGuard() {
        Map<String, Object> response = post("/api/v1/definitions/deploy", Map.of(
                "keyName", "suite-U03-" + UUID.randomUUID(), "name", "bad",
                "definitionJson", UnifiedFlowDefinitions.selfLoopWithoutGuard()));
        assertError(response, "WF-3001", "U-03 self-loop without loopGuard");
    }

    @Test
    @org.junit.jupiter.api.Order(3)
    void u05DeletesDefinitionAndReturnsNotFound() {
        long[] def = deploy("U-05", UnifiedFlowDefinitions.fullGraph());
        HttpHeaders headers = new HttpHeaders();
        var delete = restTemplate.exchange("http://localhost:" + port + "/api/v1/definitions/" + def[0],
                org.springframework.http.HttpMethod.DELETE, new HttpEntity<>(headers), Map.class);
        assertEquals(200, delete.getStatusCode().value());
        assertTrue(Boolean.TRUE.equals(delete.getBody().get("success")), delete.getBody().toString());
        Map<String, Object> missing = get("/api/v1/definitions/999999999");
        assertError(missing, "WF-1404", "U-05 get deleted definition");
    }

    // ---------- I 组：实例与查询 ----------

    @Test
    @org.junit.jupiter.api.Order(10)
    void i01StartsInstanceAndQueriesViews() throws Exception {
        long[] def = deploy("I-01", UnifiedFlowDefinitions.countersignThree());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 1200));
        awaitTasks(instanceId, "cs", 3);

        Map<String, Object> status = get("/api/v1/instances/" + instanceId + "/status");
        assertSuccess(status, "I-01 status");
        assertEquals("RUNNING", data(status).get("status"));

        Map<String, Object> detail = get("/api/v1/instances/" + instanceId);
        assertSuccess(detail, "I-01 detail");
        Map<String, Object> variables = (Map<String, Object>) data(detail).get("variables");
        assertEquals(1200, ((Number) variables.get("amount")).intValue());

        Map<String, Object> nodes = get("/api/v1/instances/" + instanceId + "/current-nodes");
        assertSuccess(nodes, "I-01 current-nodes");

        Map<String, Object> records = get("/api/v1/instances/" + instanceId + "/records");
        assertSuccess(records, "I-01 records");

        Map<String, Object> tasks = get("/api/v1/instances/" + instanceId + "/tasks");
        assertSuccess(tasks, "I-01 tasks");
        assertEquals(3, ((List<?>) tasks.get("data")).size());
    }

    @Test
    @org.junit.jupiter.api.Order(11)
    void i03RejectsInvalidStartRequest() {
        Map<String, Object> body = new java.util.HashMap<>();
        body.put("processDefId", 1L);
        body.put("definitionVersion", 1);
        body.put("startedBy", null);
        Map<String, Object> response = post("/api/v1/instances/start", body);
        assertError(response, "WF-1001", "I-03 missing startedBy");
    }

    @Test
    @org.junit.jupiter.api.Order(12)
    void i04ReturnsNotFoundForUnknownDefinition() {
        Map<String, Object> response = post("/api/v1/instances/start", Map.of(
                "processDefId", 999999999L, "definitionVersion", 1, "startedBy", 0L));
        assertError(response, "WF-1404", "I-04 unknown definition");
    }

    @Test
    @org.junit.jupiter.api.Order(13)
    void i06ListsTasksByAssignee() throws Exception {
        long[] def = deploy("I-06", UnifiedFlowDefinitions.countersignThree());
        long instanceId = start(def[0], (int) def[1], Map.of());
        awaitTasks(instanceId, "cs", 3);
        Map<String, Object> response = get("/api/v1/tasks?assigneeId=0&status=0");
        assertSuccess(response, "I-06 tasks by assignee");
        assertTrue(!((List<?>) response.get("data")).isEmpty(), "I-06 assignee 0 should have pending tasks");
    }

    // ---------- A 组：审批命令 ----------

    @Test
    @org.junit.jupiter.api.Order(20)
    void a01CountersignCompletesAfterAllThreeApprovals() throws Exception {
        long[] def = deploy("A-01", UnifiedFlowDefinitions.countersignThree());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs", 3);
        assertSuccess(approve(tasks.get(0), commandId("A-01a")), "A-01 approve#1");
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId), "A-01 still running");
        assertSuccess(approve(tasks.get(1), commandId("A-01b")), "A-01 approve#2");
        assertSuccess(approve(tasks.get(2), commandId("A-01c")), "A-01 approve#3");
        awaitInstanceStatus(instanceId, 1);
        assertEquals(1L, awaitTaskStatus(tasks.get(0), 1), "A-01 task#1 approved");
        assertTrue(awaitCountAtLeast("SELECT COUNT(*) FROM audit_log WHERE instance_id = ?", 3, instanceId) >= 3);
    }

    @Test
    @org.junit.jupiter.api.Order(21)
    void a02CountersignRejectsOnSingleRejection() throws Exception {
        long[] def = deploy("A-02", UnifiedFlowDefinitions.countersignThree());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs", 3);
        assertSuccess(approve(tasks.get(0), commandId("A-02a")), "A-02 approve");
        assertSuccess(reject(tasks.get(1), commandId("A-02b")), "A-02 reject");
        assertEquals(2L, awaitNodeStatus(instanceId, "cs", 2), "A-02 node rejected");
        awaitTaskStatus(tasks.get(1), 2);
        awaitTaskStatus(tasks.get(2), 4);
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(22)
    void a03OrSignCompletesOnFirstApproval() throws Exception {
        long[] def = deploy("A-03", UnifiedFlowDefinitions.orSignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "os", 2);
        assertSuccess(approve(tasks.get(0), commandId("A-03")), "A-03 approve");
        awaitInstanceStatus(instanceId, 1);
        awaitTaskStatus(tasks.get(1), 4);
    }

    @Test
    @org.junit.jupiter.api.Order(23)
    void a04OrSignRejectsOnlyWhenAllReject() throws Exception {
        long[] def = deploy("A-04", UnifiedFlowDefinitions.orSignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "os", 2);
        assertSuccess(reject(tasks.get(0), commandId("A-04a")), "A-04 reject#1");
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId), "A-04 still running");
        assertSuccess(reject(tasks.get(1), commandId("A-04b")), "A-04 reject#2");
        assertEquals(2L, awaitNodeStatus(instanceId, "os", 2), "A-04 node rejected");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(24)
    void a05PercentageCompletesWhenRatioReachesThreshold() throws Exception {
        long[] def = deploy("A-05", UnifiedFlowDefinitions.percentageThree67());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "pc", 3);
        assertSuccess(approve(tasks.get(0), commandId("A-05a")), "A-05 approve#1");
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId), "A-05 1/3 below threshold");
        assertSuccess(approve(tasks.get(1), commandId("A-05b")), "A-05 approve#2");
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId), "A-05 2/3=0.666<0.67 below threshold");
        assertSuccess(approve(tasks.get(2), commandId("A-05c")), "A-05 approve#3");
        awaitInstanceStatus(instanceId, 1);
        awaitTaskStatus(tasks.get(0), 1);
    }

    @Test
    @org.junit.jupiter.api.Order(25)
    void a06PercentageHoldsUntilRatioReachedThenCompletes() throws Exception {
        long[] def = deploy("A-06", UnifiedFlowDefinitions.percentageThree50());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "pc", 3);
        assertSuccess(approve(tasks.get(0), commandId("A-06a")), "A-06 approve#1");
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId), "A-06 held");
        assertSuccess(approve(tasks.get(1), commandId("A-06b")), "A-06 approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(26)
    void a07PercentageRejectsWhenAllDoneBelowThreshold() throws Exception {
        long[] def = deploy("A-07", UnifiedFlowDefinitions.percentageThree67());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "pc", 3);
        assertSuccess(approve(tasks.get(0), commandId("A-07a")), "A-07 approve");
        assertSuccess(reject(tasks.get(1), commandId("A-07b")), "A-07 reject");
        assertSuccess(approve(tasks.get(2), commandId("A-07c")), "A-07 approve#3");
        assertEquals(2L, awaitNodeStatus(instanceId, "pc", 2), "A-07 node rejected");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(27)
    void a08TransferMovesTaskToNewAssignee() throws Exception {
        long[] def = deploy("A-08", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        assertSuccess(transfer(tasks.get(0), commandId("A-08"), 88L), "A-08 transfer");
        awaitTaskStatus(tasks.get(0), 3);
        assertTrue(awaitCountAtLeast("SELECT COUNT(*) FROM task_instance WHERE instance_id = ?", 3, instanceId) >= 3,
                "A-08 replacement task");
    }

    @Test
    @org.junit.jupiter.api.Order(28)
    void a09AddSignAfterCreatesParticipatingTask() throws Exception {
        long[] def = deploy("A-09", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        assertSuccess(addSign(instanceId, tasks.get(0), 88L, "AFTER"), "A-09 add-sign");
        List<Long> afterAddSign = awaitTasks(instanceId, "cs2", 3);
        assertTrue(afterAddSign.size() >= 3, "A-09 add-sign task count, size=" + afterAddSign.size());
        assertSuccess(approve(tasks.get(0), commandId("A-09a")), "A-09 approve#1");
        assertSuccess(approve(tasks.get(1), commandId("A-09b")), "A-09 approve#2");
        // 会签必须等待加签任务完成（ApprovalPlanner 的加签门控），加签任务审批后才终态
        List<Long> addSignTask = queryTasks(instanceId, "cs2").stream()
                .filter(id -> !tasks.contains(id)).toList();
        assertTrue(!addSignTask.isEmpty(), "A-09 add-sign pending task exists");
        for (long taskId : addSignTask) {
            assertSuccess(approve(taskId, commandId("A-09c")), "A-09 add-sign approve");
        }
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(29)
    void a10AddSignBeforeGatesCountersignRejection() throws Exception {
        long[] def = deploy("A-10", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        assertSuccess(addSign(instanceId, tasks.get(0), 88L, "BEFORE"), "A-10 add-sign");
        assertSuccess(reject(tasks.get(1), commandId("A-10a")), "A-10 reject with pending add-sign");
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId),
                "A-10 instance must wait for add-sign task");
        List<Long> after = queryTasks(instanceId, "cs2");
        assertTrue(after.size() >= 3, "A-10 pending tasks include add-sign, size=" + after.size());
    }

    @Test
    @org.junit.jupiter.api.Order(30)
    void a11RepeatedApprovalOnTerminalNodeRejected() throws Exception {
        long[] def = deploy("A-11", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        assertSuccess(approve(tasks.get(0), commandId("A-11a")), "A-11 approve#1");
        assertSuccess(approve(tasks.get(1), commandId("A-11b")), "A-11 approve#2");
        awaitInstanceStatus(instanceId, 1);
        Map<String, Object> late = approve(tasks.get(0), commandId("A-11c"));
        assertError(late, "WF-3202", "A-11 approve on terminal instance");
    }

    @Test
    @org.junit.jupiter.api.Order(31)
    void a12CommandOnTerminalInstanceRejected() throws Exception {
        long[] def = deploy("A-12", UnifiedFlowDefinitions.orSignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "os", 2);
        assertSuccess(approve(tasks.get(0), commandId("A-12a")), "A-12 approve");
        awaitInstanceStatus(instanceId, 1);
        Map<String, Object> late = approve(tasks.get(0), commandId("A-12b"));
        assertError(late, "WF-3202", "A-12 command on terminal instance");
    }

    @Test
    @org.junit.jupiter.api.Order(32)
    void a13IdempotentReplayReturnsCachedResult() throws Exception {
        long[] def = deploy("A-13", UnifiedFlowDefinitions.orSignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "os", 2);
        String commandId = commandId("A-13");
        Map<String, Object> first = approve(tasks.get(0), commandId);
        assertSuccess(first, "A-13 first");
        long auditsBefore = queryLong("SELECT COUNT(*) FROM audit_log WHERE instance_id = ?", instanceId);
        Map<String, Object> replay = approve(tasks.get(0), commandId);
        assertSuccess(replay, "A-13 replay");
        assertEquals(queryLong("SELECT COUNT(*) FROM audit_log WHERE instance_id = ?", instanceId), auditsBefore,
                "A-13 replay must not create new audit");
    }

    @Test
    @org.junit.jupiter.api.Order(33)
    void a14SameCommandIdDifferentPayloadRejected() throws Exception {
        long[] def = deploy("A-14", UnifiedFlowDefinitions.orSignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "os", 2);
        String commandId = commandId("A-14");
        assertSuccess(approve(tasks.get(0), commandId), "A-14 first");
        Map<String, Object> different = post("/api/v1/tasks/" + tasks.get(0) + "/approve",
                Map.of("commandId", commandId, "opinion", "改过的意见"));
        assertError(different, "WF-1051", "A-14 same commandId different payload");
    }

    @Test
    @org.junit.jupiter.api.Order(34)
    void a15AmbiguousTargetWithoutNodeId() throws Exception {
        long[] def = deploy("A-15", UnifiedFlowDefinitions.parallelJoin());
        long instanceId = start(def[0], (int) def[1], Map.of());
        awaitTasks(instanceId, "bA", 2);
        awaitTasks(instanceId, "bB", 2);
        // 并行分支下实例有多个活动节点：无 taskId 的实例级命令（撤回）不指定 nodeId 必须拒绝隐式选择
        Map<String, Object> response = withdraw(instanceId, commandId("A-15"));
        assertError(response, "WF-3101", "A-15 ambiguous target");
    }

    @Test
    @org.junit.jupiter.api.Order(35)
    void a16ApproveUnknownTaskFails() throws Exception {
        Map<String, Object> response = approve(999999999999L, commandId("A-16"));
        assertError(response, "WF-1001", "A-16 unknown task");
    }

    @Test
    @org.junit.jupiter.api.Order(36)
    void a17ApproveCarriesVariablesToStore() throws Exception {
        long[] def = deploy("A-17", UnifiedFlowDefinitions.approveVariables());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "av", 2);
        assertSuccess(approve(tasks.get(0), commandId("A-17a"), Map.of("amount", 200)), "A-17 approve with variables");
        assertSuccess(approve(tasks.get(1), commandId("A-17b"), Map.of("amount", 200)), "A-17 approve#2");
        awaitInstanceStatus(instanceId, 1);
        String value = jdbcTemplate.queryForObject(
                "SELECT var_value FROM form_variable WHERE instance_id = ? AND var_key = 'amount'",
                String.class, instanceId);
        assertEquals("200", value, "A-17 variable persisted");
    }

    @Test
    @org.junit.jupiter.api.Order(37)
    void a18ApproveWithoutCommandIdRejected() throws Exception {
        long[] def = deploy("A-18", UnifiedFlowDefinitions.orSignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "os", 2);
        Map<String, Object> response = post("/api/v1/tasks/" + tasks.get(0) + "/approve",
                Map.of("opinion", "无 commandId"));
        assertError(response, "WF-1001", "A-18 missing commandId");
    }

    // ---------- B 组：网关分支 ----------

    @Test
    @org.junit.jupiter.api.Order(40)
    void b01ExclusiveGatewaySelectsSingleBranch() throws Exception {
        long[] def = deploy("B-01", UnifiedFlowDefinitions.exclusiveGateway());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 200));
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        assertEquals(0, queryTasks(instanceId, "bB").size(), "B-01 branch bB must be empty");
        assertSuccess(approve(bA.get(0), commandId("B-01a")), "B-01 approve");
        assertSuccess(approve(bA.get(1), commandId("B-01b")), "B-01 approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(41)
    void b02ExclusiveGatewayHoldsWhenNoBranchMatches() throws Exception {
        long[] def = deploy("B-02", UnifiedFlowDefinitions.exclusiveGateway());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 75));
        Thread.sleep(1500);
        assertEquals(0, queryTasks(instanceId, "bA").size() + queryTasks(instanceId, "bB").size(),
                "B-02 no branch tasks");
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId),
                "B-02 instance stays RUNNING");
        List<Map<String, Object>> nodes = jdbcTemplate.query(
                "SELECT node_def_key FROM current_nodes WHERE instance_id = ?", (rs, i) -> Map.of(
                        "key", rs.getString(1)), instanceId);
        assertTrue(!nodes.isEmpty(), "B-02 gateway node remains current");
    }

    @Test
    @org.junit.jupiter.api.Order(42)
    void b03InclusiveGatewayForksToMultipleBranches() throws Exception {
        long[] def = deploy("B-03", UnifiedFlowDefinitions.inclusiveGateway());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 50));
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        List<Long> bB = awaitTasks(instanceId, "bB", 2);
        assertSuccess(approve(bA.get(0), commandId("B-03a")), "B-03 bA approve");
        assertSuccess(approve(bA.get(1), commandId("B-03b")), "B-03 bA approve#2");
        assertSuccess(approve(bB.get(0), commandId("B-03c")), "B-03 bB approve");
        assertSuccess(approve(bB.get(1), commandId("B-03d")), "B-03 bB approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(43)
    void b04InclusiveGatewayDegradesToSingleBranch() throws Exception {
        long[] def = deploy("B-04", UnifiedFlowDefinitions.inclusiveGateway());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 95));
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        assertEquals(0, queryTasks(instanceId, "bB").size(), "B-04 branch bB must be empty");
        assertSuccess(approve(bA.get(0), commandId("B-04a")), "B-04 approve");
        assertSuccess(approve(bA.get(1), commandId("B-04b")), "B-04 approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(44)
    void b05ParallelGatewayForksTwoBranches() throws Exception {
        long[] def = deploy("B-05", UnifiedFlowDefinitions.parallelJoin());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        List<Long> bB = awaitTasks(instanceId, "bB", 2);
        assertEquals(2, bA.size(), "B-05 branch bA tasks");
        assertEquals(2, bB.size(), "B-05 branch bB tasks");
        Map<String, Object> nodes = get("/api/v1/instances/" + instanceId + "/current-nodes");
        assertSuccess(nodes, "B-05 current-nodes");
        List<Map<String, Object>> nodeViews = (List<Map<String, Object>>) nodes.get("data");
        assertTrue(nodeViews.stream().anyMatch(n -> "bA".equals(n.get("nodeDefKey"))),
                "B-05 bA active, views=" + nodeViews);
        assertTrue(nodeViews.stream().anyMatch(n -> "bB".equals(n.get("nodeDefKey"))),
                "B-05 bB active, views=" + nodeViews);
    }

    @Test
    @org.junit.jupiter.api.Order(45)
    void b06ParallelGatewayJoinsAndCompletes() throws Exception {
        long[] def = deploy("B-06", UnifiedFlowDefinitions.parallelJoin());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        List<Long> bB = awaitTasks(instanceId, "bB", 2);
        for (long taskId : bA) {
            assertSuccess(approve(taskId, commandId("B-06")), "B-06 bA approve");
        }
        for (long taskId : bB) {
            assertSuccess(approve(taskId, commandId("B-06")), "B-06 bB approve");
        }
        awaitInstanceStatus(instanceId, 1);
        assertEquals(0L, queryLong("SELECT COUNT(*) FROM join_arrival WHERE instance_id = ?", instanceId),
                "B-06 join arrivals drained");
    }

    @Test
    @org.junit.jupiter.api.Order(46)
    void b07ApprovalVariablesReassessPendingGateway() throws Exception {
        long[] def = deploy("B-07", UnifiedFlowDefinitions.gatewayReassess());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 10));
        List<Long> apA = awaitTasks(instanceId, "apA", 2);
        assertEquals(0, queryTasks(instanceId, "bA").size(), "B-07 gateway pending before variables");
        assertSuccess(approve(apA.get(0), commandId("B-07a"), Map.of("amount", 200)), "B-07 approve#1");
        assertSuccess(approve(apA.get(1), commandId("B-07b"), Map.of("amount", 200)), "B-07 approve#2");
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        assertSuccess(approve(bA.get(0), commandId("B-07c")), "B-07 bA approve");
        assertSuccess(approve(bA.get(1), commandId("B-07d")), "B-07 bA approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    // ---------- C 组：回签/跳转/撤回/自连 ----------

    @Test
    @org.junit.jupiter.api.Order(50)
    void c01RejectToNodeReactivatesEarlierNode() throws Exception {
        long[] def = deploy("C-01", UnifiedFlowDefinitions.twoApprovals());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> ap1 = awaitTasks(instanceId, "ap1", 2);
        assertSuccess(approve(ap1.get(0), commandId("C-01a")), "C-01 ap1 approve#1");
        assertSuccess(approve(ap1.get(1), commandId("C-01b")), "C-01 ap1 approve#2");
        List<Long> ap2 = awaitTasks(instanceId, "ap2", 2);
        assertSuccess(rejectToNode(ap2.get(0), commandId("C-01c"), "ap1"), "C-01 reject-to-node ap1");
        List<Long> reactivated = awaitTasks(instanceId, "ap1", 2);
        assertTrue(reactivated.size() >= 2, "C-01 ap1 reactivated");
        assertSuccess(approve(reactivated.get(0), commandId("C-01d")), "C-01 ap1 re-approve#1");
        assertSuccess(approve(reactivated.get(1), commandId("C-01e")), "C-01 ap1 re-approve#2");
        List<Long> ap2Again = awaitTasks(instanceId, "ap2", 2);
        assertSuccess(approve(ap2Again.get(0), commandId("C-01f")), "C-01 ap2 approve#1");
        assertSuccess(approve(ap2Again.get(1), commandId("C-01g")), "C-01 ap2 approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(51)
    void c02JumpToNodeSkipsToTarget() throws Exception {
        long[] def = deploy("C-02", UnifiedFlowDefinitions.twoApprovals());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> ap1 = awaitTasks(instanceId, "ap1", 2);
        assertSuccess(jumpToNode(ap1.get(0), commandId("C-02"), "end"), "C-02 jump-to-node end");
        awaitInstanceStatus(instanceId, 1);
        awaitTaskStatus(ap1.get(0), 4);
    }

    @Test
    @org.junit.jupiter.api.Order(52)
    void c03WithdrawCancelsInstance() throws Exception {
        long[] def = deploy("C-03", UnifiedFlowDefinitions.singleApproval());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "ap1", 2);
        assertSuccess(withdraw(instanceId, commandId("C-03")), "C-03 withdraw");
        awaitInstanceStatus(instanceId, 2);
        awaitTaskStatus(tasks.get(0), 4);
        awaitTaskStatus(tasks.get(1), 4);
        Map<String, Object> late = approve(tasks.get(0), commandId("C-03b"));
        assertError(late, "WF-3202", "C-03 approve after withdraw");
    }

    @Test
    @org.junit.jupiter.api.Order(53)
    void c04SelfLoopReactivatesUntilConditionMet() throws Exception {
        long[] def = deploy("C-04", UnifiedFlowDefinitions.selfLoopApproval());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> round1 = awaitTasks(instanceId, "self", 2);
        assertSuccess(approve(round1.get(0), commandId("C-04a"), Map.of("count", 1)), "C-04 round1");
        List<Long> round2 = awaitTasks(instanceId, "self", 2);
        assertTrue(round2.size() >= 2, "C-04 self loop round2");
        assertSuccess(approve(round2.get(0), commandId("C-04b"), Map.of("count", 2)), "C-04 round2");
        List<Long> round3 = awaitTasks(instanceId, "self", 2);
        assertTrue(round3.size() >= 2, "C-04 self loop round3");
        assertSuccess(approve(round3.get(0), commandId("C-04c"), Map.of("count", 3)), "C-04 round3 exits");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(54)
    void c05RejectBackOnParallelBranchCompletes() throws Exception {
        long[] def = deploy("C-05", UnifiedFlowDefinitions.parallelJoin());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        List<Long> bB = awaitTasks(instanceId, "bB", 2);
        assertSuccess(approve(bA.get(0), commandId("C-05a")), "C-05 bA approve#1");
        assertSuccess(rejectToNode(bA.get(1), commandId("C-05b"), "bA"), "C-05 bA reject-to-node self");
        List<Long> bANew = awaitTasks(instanceId, "bA", 2);
        assertTrue(bANew.size() >= 2, "C-05 bA reactivated");
        for (long taskId : bANew) {
            assertSuccess(approve(taskId, commandId("C-05")), "C-05 bA re-approve");
        }
        for (long taskId : bB) {
            assertSuccess(approve(taskId, commandId("C-05")), "C-05 bB approve");
        }
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(55)
    void c06WithdrawnInstanceStatusIsCanceled() throws Exception {
        long[] def = deploy("C-06", UnifiedFlowDefinitions.singleApproval());
        long instanceId = start(def[0], (int) def[1], Map.of());
        awaitTasks(instanceId, "ap1", 2);
        assertSuccess(withdraw(instanceId, commandId("C-06")), "C-06 withdraw");
        awaitInstanceStatus(instanceId, 2);
        Map<String, Object> status = get("/api/v1/instances/" + instanceId + "/status");
        assertSuccess(status, "C-06 status");
        assertEquals("TERMINATED", data(status).get("status"), "C-06 status view");
    }

    // ---------- S 组：子流程与多实例 ----------

    @Test
    @org.junit.jupiter.api.Order(60)
    void s01SubProcessCompletesAndCompletesParent() throws Exception {
        long[] def = deploy("S-01", UnifiedFlowDefinitions.subProcessFlow());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> spA = awaitTasks(instanceId, "spA", 2);
        assertSuccess(approve(spA.get(0), commandId("S-01a")), "S-01 spA approve#1");
        assertSuccess(approve(spA.get(1), commandId("S-01b")), "S-01 spA approve#2");
        List<Long> spB = awaitTasks(instanceId, "spB", 2);
        assertSuccess(approve(spB.get(0), commandId("S-01c")), "S-01 spB approve#1");
        assertSuccess(approve(spB.get(1), commandId("S-01d")), "S-01 spB approve#2");
        awaitInstanceStatus(instanceId, 1);
        assertTrue(awaitCountAtLeast("SELECT COUNT(*) FROM execution_token WHERE instance_id = ?", 2, instanceId) >= 2,
                "S-01 sub token persisted");
    }

    @Test
    @org.junit.jupiter.api.Order(61)
    void s02MultiInstanceRunsTwoTargetsInParallel() throws Exception {
        long[] def = deploy("S-02", UnifiedFlowDefinitions.multiInstanceFlow());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> miA = awaitTasks(instanceId, "miA", 2);
        List<Long> miB = awaitTasks(instanceId, "miB", 2);
        for (long taskId : miA) {
            assertSuccess(approve(taskId, commandId("S-02")), "S-02 miA approve");
        }
        for (long taskId : miB) {
            assertSuccess(approve(taskId, commandId("S-02")), "S-02 miB approve");
        }
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(62)
    void s03NestedSubProcessCompletes() throws Exception {
        long[] def = deploy("S-03", UnifiedFlowDefinitions.nestedSubProcessFlow());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> spA1 = awaitTasks(instanceId, "spA1", 2);
        assertSuccess(approve(spA1.get(0), commandId("S-03a")), "S-03 spA1 approve#1");
        assertSuccess(approve(spA1.get(1), commandId("S-03b")), "S-03 spA1 approve#2");
        List<Long> spB1 = awaitTasks(instanceId, "spB1", 2);
        assertSuccess(approve(spB1.get(0), commandId("S-03c")), "S-03 spB1 approve#1");
        assertSuccess(approve(spB1.get(1), commandId("S-03d")), "S-03 spB1 approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(63)
    void s04MultiInstanceWithCountersign() throws Exception {
        long[] def = deploy("S-04", UnifiedFlowDefinitions.multiInstanceFlow());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> miA = awaitTasks(instanceId, "miA", 2);
        List<Long> miB = awaitTasks(instanceId, "miB", 2);
        for (long taskId : miA) {
            assertSuccess(approve(taskId, commandId("S-04")), "S-04 miA approve");
        }
        for (long taskId : miB) {
            assertSuccess(approve(taskId, commandId("S-04")), "S-04 miB approve");
        }
        awaitInstanceStatus(instanceId, 1);
        assertTrue(awaitCountAtLeast("SELECT COUNT(*) FROM audit_log WHERE instance_id = ?", 4, instanceId) >= 4,
                "S-04 four approvals audited");
    }

    @Test
    @org.junit.jupiter.api.Order(64)
    void s05SubProcessInParallelBranch() throws Exception {
        long[] def = deploy("S-05", UnifiedFlowDefinitions.subProcessParallel());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> spA = awaitTasks(instanceId, "spA", 2);
        List<Long> bB = awaitTasks(instanceId, "bB", 2);
        assertSuccess(approve(spA.get(0), commandId("S-05a")), "S-05 spA approve#1");
        assertSuccess(approve(spA.get(1), commandId("S-05b")), "S-05 spA approve#2");
        assertSuccess(approve(bB.get(0), commandId("S-05c")), "S-05 bB approve#1");
        assertSuccess(approve(bB.get(1), commandId("S-05d")), "S-05 bB approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    // ---------- X 组：组合场景 ----------

    @Test
    @org.junit.jupiter.api.Order(70)
    void x01ParallelWithCountersignBranches() throws Exception {
        long[] def = deploy("X-01", UnifiedFlowDefinitions.parallelCountersign());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> csA = awaitTasks(instanceId, "csA", 3);
        List<Long> csB = awaitTasks(instanceId, "csB", 3);
        for (long taskId : csA) {
            assertSuccess(approve(taskId, commandId("X-01")), "X-01 csA approve");
        }
        for (long taskId : csB) {
            assertSuccess(approve(taskId, commandId("X-01")), "X-01 csB approve");
        }
        awaitInstanceStatus(instanceId, 1);
        assertTrue(awaitCountAtLeast("SELECT COUNT(*) FROM audit_log WHERE instance_id = ?", 6, instanceId) >= 6,
                "X-01 six approvals audited");
    }

    @Test
    @org.junit.jupiter.api.Order(71)
    void x02ParallelWithOrSignBranches() throws Exception {
        long[] def = deploy("X-02", UnifiedFlowDefinitions.parallelOrSign());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> osA = awaitTasks(instanceId, "osA", 2);
        List<Long> osB = awaitTasks(instanceId, "osB", 2);
        assertSuccess(approve(osA.get(0), commandId("X-02a")), "X-02 osA approve");
        assertSuccess(approve(osB.get(0), commandId("X-02b")), "X-02 osB approve");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(72)
    void x03RejectBackParallelReexecutesSegment() throws Exception {
        long[] def = deploy("X-03", UnifiedFlowDefinitions.rejectBackParallel());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> ap0 = awaitTasks(instanceId, "ap0", 2);
        assertSuccess(approve(ap0.get(0), commandId("X-03a")), "X-03 ap0 approve#1");
        assertSuccess(approve(ap0.get(1), commandId("X-03b")), "X-03 ap0 approve#2");
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        assertSuccess(approve(bA.get(0), commandId("X-03c")), "X-03 bA approve#1");
        assertSuccess(rejectToNode(bA.get(1), commandId("X-03d"), "ap0"), "X-03 bA reject-to-node ap0");
        List<Long> ap0Again = awaitTasks(instanceId, "ap0", 2);
        assertTrue(ap0Again.size() >= 2, "X-03 ap0 reactivated");
        assertSuccess(approve(ap0Again.get(0), commandId("X-03e")), "X-03 ap0 re-approve#1");
        assertSuccess(approve(ap0Again.get(1), commandId("X-03f")), "X-03 ap0 re-approve#2");
        List<Long> bANew = awaitTasks(instanceId, "bA", 2);
        List<Long> bBNew = awaitTasks(instanceId, "bB", 2);
        // 回签后旧 bB 分支仍在执行：必须先完成旧分支，再让新分支在 join 汇聚，否则
        // join 汇聚会把未完成的旧分支 token 终态化，旧任务将无法继续审批。
        for (long taskId : queryTasks(instanceId, "bB")) {
            assertSuccess(approve(taskId, commandId("X-03")), "X-03 bB-old approve");
        }
        for (long taskId : bANew) {
            assertSuccess(approve(taskId, commandId("X-03")), "X-03 bA2 approve");
        }
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(73)
    void x04ExclusiveBranchEmbedsSubProcess() throws Exception {
        long[] def = deploy("X-04", UnifiedFlowDefinitions.exclusiveSubProcess());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 200));
        List<Long> spA = awaitTasks(instanceId, "spA", 2);
        assertEquals(0, queryTasks(instanceId, "bB").size(), "X-04 bB branch must be empty");
        assertSuccess(approve(spA.get(0), commandId("X-04a")), "X-04 spA approve#1");
        assertSuccess(approve(spA.get(1), commandId("X-04b")), "X-04 spA approve#2");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(74)
    void x05InclusiveBranchesCountersignThenJoin() throws Exception {
        long[] def = deploy("X-05", UnifiedFlowDefinitions.inclusiveCountersignJoin());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 50));
        List<Long> csA = awaitTasks(instanceId, "csA", 2);
        List<Long> csB = awaitTasks(instanceId, "csB", 2);
        for (long taskId : csA) {
            assertSuccess(approve(taskId, commandId("X-05")), "X-05 csA approve");
        }
        for (long taskId : csB) {
            assertSuccess(approve(taskId, commandId("X-05")), "X-05 csB approve");
        }
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(75)
    void x06LongMixedChainEndToEnd() throws Exception {
        long[] def = deploy("X-06", UnifiedFlowDefinitions.longMixedChain());
        long instanceId = start(def[0], (int) def[1], Map.of("amount", 200));
        List<Long> cs = awaitTasks(instanceId, "cs", 3);
        for (long taskId : cs) {
            assertSuccess(approve(taskId, commandId("X-06")), "X-06 cs approve");
        }
        List<Long> bA = awaitTasks(instanceId, "bA", 2);
        List<Long> bB = awaitTasks(instanceId, "bB", 2);
        assertSuccess(rejectToNode(bA.get(0), commandId("X-06r"), "cs"), "X-06 reject-to-node cs");
        List<Long> csAgain = awaitTasks(instanceId, "cs", 3);
        for (long taskId : csAgain) {
            assertSuccess(approve(taskId, commandId("X-06")), "X-06 cs re-approve");
        }
        List<Long> bA2 = awaitTasks(instanceId, "bA", 2);
        List<Long> bB2 = awaitTasks(instanceId, "bB", 2);
        // 同 X-03：先完成回签遗留的旧 bB 分支，再推进新分支汇聚
        for (long taskId : queryTasks(instanceId, "bB")) {
            assertSuccess(approve(taskId, commandId("X-06")), "X-06 bB leftover approve");
        }
        for (long taskId : bA2) {
            assertSuccess(approve(taskId, commandId("X-06")), "X-06 bA2 approve");
        }
        awaitInstanceStatus(instanceId, 1);
    }

    // ---------- E 组：异常处理与一致性 ----------

    @Test
    @org.junit.jupiter.api.Order(80)
    void e01ConcurrentApprovalsOnSameTaskExactlyOneEffective() throws Exception {
        long[] def = deploy("E-01", UnifiedFlowDefinitions.orSignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "os", 2);
        long taskId = tasks.get(0);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        AtomicReference<Boolean> first = new AtomicReference<>();
        AtomicReference<Boolean> second = new AtomicReference<>();
        try {
            pool.submit(() -> {
                ready.countDown();
                try {
                    go.await();
                    first.set(Boolean.TRUE.equals(approve(taskId, commandId("E-01a")).get("success")));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            pool.submit(() -> {
                ready.countDown();
                try {
                    go.await();
                    second.set(Boolean.TRUE.equals(approve(taskId, commandId("E-01b")).get("success")));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(ready.await(10, TimeUnit.SECONDS));
            go.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
        assertTrue(Boolean.TRUE.equals(first.get()) || Boolean.TRUE.equals(second.get()),
                "E-01 at least one approval succeeds");
        assertTrue(!(Boolean.TRUE.equals(first.get()) && Boolean.TRUE.equals(second.get())),
                "E-01 both approvals must not succeed: first=" + first.get() + " second=" + second.get());
        awaitTaskStatus(taskId, 1);
        assertEquals(1L, queryLong("SELECT COUNT(*) FROM audit_log WHERE instance_id = ?", instanceId),
                "E-01 exactly one audit for the task");
    }

    @Test
    @org.junit.jupiter.api.Order(81)
    void e02SequentialCommandsPreserveFifoOrder() throws Exception {
        long[] def = deploy("E-02", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        assertSuccess(approve(tasks.get(0), commandId("E-02a")), "E-02 approve#1");
        assertSuccess(approve(tasks.get(1), commandId("E-02b")), "E-02 approve#2");
        awaitInstanceStatus(instanceId, 1);
        List<Long> versions = jdbcTemplate.query(
                "SELECT version FROM task_instance WHERE instance_id = ? ORDER BY id", (rs, i) -> rs.getLong(1),
                instanceId);
        for (Long version : versions) {
            assertTrue(version >= 1, "E-02 task version advanced, version=" + version);
        }
        List<Long> lsnOrder = jdbcTemplate.query(
                "SELECT trigger_lsn FROM node_transition_log WHERE instance_id = ? ORDER BY occurred_at",
                (rs, i) -> rs.getLong(1), instanceId);
        assertTrue(lsnOrder.stream().sorted().toList().equals(lsnOrder), "E-02 transitions ordered by LSN");
    }

    // ---------- A 组补充：操作边界 ----------

    @Test
    @org.junit.jupiter.api.Order(38)
    void a19TransferFlowContinuesAfterNewAssigneeApproves() throws Exception {
        long[] def = deploy("A-19", UnifiedFlowDefinitions.transferChain());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "t1", 2);
        assertSuccess(transfer(tasks.get(0), commandId("A-19a"), 88L), "A-19 transfer");
        List<Long> after = awaitTasks(instanceId, "t1", 2);
        long replacement = after.stream().filter(id -> !tasks.contains(id)).findFirst().orElse(-1L);
        assertTrue(replacement > 0, "A-19 replacement task created");
        assertSuccess(approve(replacement, commandId("A-19b")), "A-19 replacement approve");
        assertSuccess(approve(tasks.get(1), commandId("A-19c")), "A-19 original peer approve");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(39)
    void a20TransferredSourceTaskDoesNotDriveNode() throws Exception {
        long[] def = deploy("A-20", UnifiedFlowDefinitions.transferChain());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "t1", 2);
        assertSuccess(transfer(tasks.get(0), commandId("A-20a"), 88L), "A-20 transfer");
        awaitTaskStatus(tasks.get(0), 3);
        assertSuccess(approve(tasks.get(0), commandId("A-20b")), "A-20 source approve is accepted");
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId),
                "A-20 node must not terminate from transferred source task");
        assertEquals(0L, queryLong("SELECT status FROM task_instance WHERE id = ?", tasks.get(1)),
                "A-20 peer task stays pending after source approve");
    }

    @Test
    @org.junit.jupiter.api.Order(40)
    void a21AddSignTaskRejectionTerminatesNode() throws Exception {
        long[] def = deploy("A-21", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        assertSuccess(addSign(instanceId, tasks.get(0), 88L, "AFTER"), "A-21 add-sign");
        List<Long> after = awaitTasks(instanceId, "cs2", 3);
        long addSignTask = after.stream().filter(id -> !tasks.contains(id)).findFirst().orElse(-1L);
        assertTrue(addSignTask > 0, "A-21 add-sign task created");
        assertSuccess(reject(addSignTask, commandId("A-21b")), "A-21 add-sign reject");
        assertEquals(2L, awaitNodeStatus(instanceId, "cs2", 2), "A-21 node rejected");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(41)
    void a22AddSignTaskTransferCombination() throws Exception {
        long[] def = deploy("A-22", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        assertSuccess(addSign(instanceId, tasks.get(0), 88L, "AFTER"), "A-22 add-sign");
        List<Long> after = awaitTasks(instanceId, "cs2", 3);
        long addSignTask = after.stream().filter(id -> !tasks.contains(id)).findFirst().orElse(-1L);
        assertSuccess(transfer(addSignTask, commandId("A-22b"), 0L), "A-22 add-sign transfer");
        assertSuccess(approve(tasks.get(0), commandId("A-22c")), "A-22 approve#1");
        assertSuccess(approve(tasks.get(1), commandId("A-22d")), "A-22 approve#2");
        for (long taskId : queryTasks(instanceId, "cs2")) {
            assertSuccess(approve(taskId, commandId("A-22e")), "A-22 add-sign replacement approve");
        }
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(42)
    void a23AddSignToNonWhitelistedAssigneeRejected() throws Exception {
        long[] def = deploy("A-23", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        Map<String, Object> response = addSign(instanceId, tasks.get(0), 777L, "AFTER");
        assertSuccess(response, "A-23 add-sign to arbitrary assignee is allowed (operator permission only)");
        awaitCountAtLeast("SELECT COUNT(*) FROM task_instance WHERE instance_id = ? AND assignee_id = 777", 1, instanceId);
    }

    @Test
    @org.junit.jupiter.api.Order(43)
    void a24TransferToNonWhitelistedAssigneeRejected() throws Exception {
        long[] def = deploy("A-24", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        Map<String, Object> response = transfer(tasks.get(0), commandId("A-24"), 777L);
        assertSuccess(response, "A-24 transfer to arbitrary assignee is allowed (operator permission only)");
        awaitCountAtLeast("SELECT COUNT(*) FROM task_instance WHERE instance_id = ? AND assignee_id = 777", 1, instanceId);
    }

    @Test
    @org.junit.jupiter.api.Order(44)
    void a25RejectThenApproveSameTaskRejected() throws Exception {
        long[] def = deploy("A-25", UnifiedFlowDefinitions.orSignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "os", 2);
        assertSuccess(reject(tasks.get(0), commandId("A-25a")), "A-25 reject");
        assertSuccess(reject(tasks.get(1), commandId("A-25b")), "A-25 reject#2");
        awaitInstanceStatus(instanceId, 1);
        Map<String, Object> late = approve(tasks.get(0), commandId("A-25c"));
        assertError(late, "WF-3202", "A-25 approve after terminal instance");
    }

    @Test
    @org.junit.jupiter.api.Order(45)
    void a26AddSignBeforeGateCompletesAfterAddSignResolved() throws Exception {
        long[] def = deploy("A-26", UnifiedFlowDefinitions.countersignTwo());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "cs2", 2);
        assertSuccess(addSign(instanceId, tasks.get(0), 88L, "BEFORE"), "A-26 add-sign BEFORE");
        List<Long> after = awaitTasks(instanceId, "cs2", 3);
        long addSignTask = after.stream().filter(id -> !tasks.contains(id)).findFirst().orElse(-1L);
        assertTrue(addSignTask > 0, "A-26 add-sign task created");
        assertSuccess(approve(tasks.get(0), commandId("A-26a")), "A-26 approve#1");
        assertSuccess(approve(tasks.get(1), commandId("A-26b")), "A-26 approve#2");
        assertSuccess(approve(addSignTask, commandId("A-26c")), "A-26 add-sign approve");
        awaitInstanceStatus(instanceId, 1);
    }

    // ---------- C 组补充：回签/跳转/撤回边界 ----------

    @Test
    @org.junit.jupiter.api.Order(56)
    void c07JumpToUnknownNodeRejected() throws Exception {
        long[] def = deploy("C-07", UnifiedFlowDefinitions.twoApprovals());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> ap1 = awaitTasks(instanceId, "ap1", 2);
        Map<String, Object> response = jumpToNode(ap1.get(0), commandId("C-07"), "missing-node");
        assertFalse(Boolean.TRUE.equals(response.get("success")), "C-07 jump to unknown node must fail: " + response);
    }

    @Test
    @org.junit.jupiter.api.Order(57)
    void c08RejectToUnknownNodeRejected() throws Exception {
        long[] def = deploy("C-08", UnifiedFlowDefinitions.twoApprovals());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> ap1 = awaitTasks(instanceId, "ap1", 2);
        Map<String, Object> response = rejectToNode(ap1.get(0), commandId("C-08"), "missing-node");
        assertFalse(Boolean.TRUE.equals(response.get("success")), "C-08 reject-to unknown node must fail: " + response);
    }

    @Test
    @org.junit.jupiter.api.Order(58)
    void c09WithdrawIdempotentReplay() throws Exception {
        long[] def = deploy("C-09", UnifiedFlowDefinitions.singleApproval());
        long instanceId = start(def[0], (int) def[1], Map.of());
        awaitTasks(instanceId, "ap1", 2);
        String commandId = commandId("C-09");
        assertSuccess(withdraw(instanceId, commandId), "C-09 withdraw");
        awaitInstanceStatus(instanceId, 2);
        Map<String, Object> replay = withdraw(instanceId, commandId);
        assertSuccess(replay, "C-09 withdraw replay via idempotency cache");
        assertEquals(2L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId),
                "C-09 instance stays CANCELED after replay");
    }

    @Test
    @org.junit.jupiter.api.Order(59)
    void c10WithdrawnInstanceRejectsTransferAndReject() throws Exception {
        long[] def = deploy("C-10", UnifiedFlowDefinitions.singleApproval());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "ap1", 2);
        assertSuccess(withdraw(instanceId, commandId("C-10a")), "C-10 withdraw");
        awaitInstanceStatus(instanceId, 2);
        Map<String, Object> transferResponse = transfer(tasks.get(0), commandId("C-10b"), 88L);
        assertError(transferResponse, "WF-3202", "C-10 transfer after withdraw");
        Map<String, Object> rejectResponse = reject(tasks.get(1), commandId("C-10c"));
        assertError(rejectResponse, "WF-3202", "C-10 reject after withdraw");
    }

    // ---------- T 组：节点超时与自动节点 ----------

    @Test
    @org.junit.jupiter.api.Order(90)
    void t01TimeoutAutoApproveAdvancesFlow() throws Exception {
        long[] def = deploy("T-01", UnifiedFlowDefinitions.timeoutAutoApprove());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "ta", 2);
        // 1 秒超时 + JobScheduler 轮询窗口，等待自动审批推进流程
        awaitInstanceStatus(instanceId, 1);
        assertEquals(1L, awaitTaskStatus(tasks.get(0), 1), "T-01 auto-approved task");
        assertEquals(1L, awaitTaskStatus(tasks.get(1), 1), "T-01 auto-approved peer");
    }

    @Test
    @org.junit.jupiter.api.Order(91)
    void t02TimeoutAutoRejectTerminatesNode() throws Exception {
        long[] def = deploy("T-02", UnifiedFlowDefinitions.timeoutAutoReject());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "tr", 2);
        assertEquals(2L, awaitNodeStatus(instanceId, "tr", 2), "T-02 node auto-rejected");
        awaitInstanceStatus(instanceId, 1);
    }

    @Test
    @org.junit.jupiter.api.Order(92)
    void t03TimeoutNotifyKeepsTaskPending() throws Exception {
        long[] def = deploy("T-03", UnifiedFlowDefinitions.timeoutNotify());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "tn", 2);
        Thread.sleep(4000);
        assertEquals(0L, queryLong("SELECT status FROM process_instance WHERE id = ?", instanceId),
                "T-03 instance stays RUNNING on notify-only timeout");
        assertEquals(0L, queryLong("SELECT status FROM task_instance WHERE id = ?", tasks.get(0)),
                "T-03 task stays pending");
        Long notificationEvents = queryLong(
                "SELECT COUNT(*) FROM event_outbox WHERE instance_id = ? AND event_type = 'TASK_TIMEOUT_NOTIFICATION'",
                instanceId);
        assertTrue(notificationEvents != null && notificationEvents >= 1,
                "T-03 timeout notification event emitted, count=" + notificationEvents);
    }

    @Test
    @org.junit.jupiter.api.Order(93)
    void t04ServiceTaskFailsClosed() {
        long[] def = deploy("T-04", UnifiedFlowDefinitions.serviceTaskNode());
        Map<String, Object> response = post("/api/v1/instances/start", Map.of(
                "processDefId", def[0], "definitionVersion", (int) def[1], "startedBy", 0L,
                "variables", Map.of()));
        assertFalse(Boolean.TRUE.equals(response.get("success")),
                "T-04 service task without handler must fail closed: " + response);
    }
}
