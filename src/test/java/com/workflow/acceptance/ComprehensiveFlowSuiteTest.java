/** 模块说明：统一测试用例矩阵（docs/testing/test-plan.md）的真实 HTTP E2E 套件。
 * 覆盖并行、分支、或签/会签/比例签、回签、自连、子流程、多实例、异常处理及其组合；
 * 每个参与节点至少两个处理人/目标/分支。默认关闭，显式 WORKFLOW_RUN_E2E_SUITE=true 开启。 */
package com.workflow.acceptance;

import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.resttestclient.TestRestTemplate;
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

    /** 方法说明：按节点 key 计算聚合节点 ID 并查询该节点上的待办任务 ID 列表。 */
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

    /** 方法说明：轮询等待实例产生任意待办任务并返回首个任务 ID。 */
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

    /** 方法说明：轮询等待任务状态达到期望值并返回状态码。 */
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

    /** 方法说明：轮询等待指定 SQL 计数达到期望下限并返回最终计数。 */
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

    /** 方法说明：查询单个 long 统计值，空结果按 0 返回。 */
    private Long queryLong(String sql, Object... args) {
        try {
            return jdbcTemplate.queryForObject(sql, Long.class, args);
        } catch (EmptyResultDataAccessException ignored) {
            return 0L;
        }
    }

    /** 方法说明：查询单个 long 值，空结果返回 null。 */
    private Long queryLongOrNull(String sql, Object... args) {
        try {
            return jdbcTemplate.queryForObject(sql, Long.class, args);
        } catch (EmptyResultDataAccessException ignored) {
            return null;
        }
    }

    // ---------- HTTP 命令 ----------

    /** 方法说明：提交审批通过命令（使用可重试 HTTP 调用）。 */
    private Map<String, Object> approve(long taskId, String commandId) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/approve",
                Map.of("commandId", commandId, "opinion", "同意"));
    }

    /** 方法说明：提交携带流程变量的审批通过命令。 */
    private Map<String, Object> approve(long taskId, String commandId, Map<String, Object> variables) throws InterruptedException {
        Map<String, Object> body = new java.util.HashMap<>();
        body.put("commandId", commandId);
        body.put("opinion", "同意");
        body.put("variables", variables);
        return postRetryable("/api/v1/tasks/" + taskId + "/approve", body);
    }

    /** 方法说明：提交审批驳回命令。 */
    private Map<String, Object> reject(long taskId, String commandId) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/reject",
                Map.of("commandId", commandId, "opinion", "不同意"));
    }

    /** 方法说明：提交任务转办命令。 */
    private Map<String, Object> transfer(long taskId, String commandId, long targetAssigneeId) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/transfer",
                Map.of("commandId", commandId, "targetAssigneeId", targetAssigneeId));
    }

    /** 方法说明：提交加签命令并自动生成唯一 commandId。 */
    private Map<String, Object> addSign(long instanceId, long taskId, long targetAssigneeId, String position) throws InterruptedException {
        Map<String, Object> body = new java.util.HashMap<>();
        body.put("commandId", "addsign-" + UUID.randomUUID());
        body.put("targetAssigneeId", targetAssigneeId);
        body.put("position", position);
        body.put("taskId", taskId);
        return postRetryable("/api/v1/instances/" + instanceId + "/add-sign", body);
    }

    /** 方法说明：提交退回指定节点的命令。 */
    private Map<String, Object> rejectToNode(long taskId, String commandId, String targetNodeDefKey) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/reject-to-node",
                Map.of("commandId", commandId, "targetNodeDefKey", targetNodeDefKey));
    }

    /** 方法说明：提交跳转到指定节点的命令。 */
    private Map<String, Object> jumpToNode(long taskId, String commandId, String targetNodeDefKey) throws InterruptedException {
        return postRetryable("/api/v1/tasks/" + taskId + "/jump-to-node",
                Map.of("commandId", commandId, "targetNodeDefKey", targetNodeDefKey));
    }

    /** 方法说明：提交实例撤回命令。 */
    private Map<String, Object> withdraw(long instanceId, String commandId) throws InterruptedException {
        return postRetryable("/api/v1/instances/" + instanceId + "/withdraw", Map.of("commandId", commandId));
    }

    /** 方法说明：直接发送 JSON POST 请求并返回响应体（不做成功断言）。 */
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

    /** 方法说明：发送 HTTP GET 请求并返回响应体。 */
    private Map<String, Object> get(String path) {
        var response = restTemplate.getForEntity("http://localhost:" + port + path, Map.class);
        assertNotNull(response.getBody(), path + " -> " + response);
        return response.getBody();
    }

    /** 方法说明：从统一响应结构中提取 data 映射。 */
    @SuppressWarnings("unchecked")
    private Map<String, Object> data(Map<String, Object> response) {
        return (Map<String, Object>) response.get("data");
    }

    /** 方法说明：将响应中的数值对象转换为 long。 */
    private long number(Object value) {
        return ((Number) value).longValue();
    }

    /** 方法说明：断言统一响应 success=true。 */
    private void assertSuccess(Map<String, Object> response, String step) {
        assertTrue(Boolean.TRUE.equals(response.get("success")),
                step + " should succeed but got: " + response);
    }

    /** 方法说明：断言统一响应失败且错误码匹配。 */
    private void assertError(Map<String, Object> response, String errorCode, String step) {
        assertFalse(Boolean.TRUE.equals(response.get("success")), step + " should fail but got: " + response);
        assertEquals(errorCode, response.get("errorCode"), step + " error code");
    }

    /** 方法说明：生成带场景前缀的唯一幂等命令 ID。 */
    private String commandId(String scenario) {
        return "suite-" + scenario + "-" + UUID.randomUUID();
    }

    // ---------- U 组：定义管理 ----------

    /** 方法说明：U-01 部署全节点类型流程定义，验证详情查询与定义列表接口可用。 */
    @Test
    @org.junit.jupiter.api.Order(1)
    void u01DeploysFullGraphDefinition() throws Exception {
        long[] def = deploy("U-01", UnifiedFlowDefinitions.fullGraph());
        Map<String, Object> detail = get("/api/v1/definitions/" + def[0]);
        assertSuccess(detail, "U-01 get definition");
        Map<String, Object> list = get("/api/v1/definitions");
        assertSuccess(list, "U-01 list definitions");
    }

    /** 方法说明：U-03 部署无 loopGuard 的自环定义，预期被编译校验拒绝并返回 WF-3001。 */
    @Test
    @org.junit.jupiter.api.Order(2)
    void u03RejectsSelfLoopWithoutGuard() {
        Map<String, Object> response = post("/api/v1/definitions/deploy", Map.of(
                "keyName", "suite-U03-" + UUID.randomUUID(), "name", "bad",
                "definitionJson", UnifiedFlowDefinitions.selfLoopWithoutGuard()));
        assertError(response, "WF-3001", "U-03 self-loop without loopGuard");
    }

    /** 方法说明：U-05 删除已部署定义后验证删除成功，且查询不存在的定义返回 WF-1404。 */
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

    /** 方法说明：I-01 发起会签流程并验证实例详情、状态、当前节点、变量、记录与待办查询。 */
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

    /** 方法说明：I-03 发起时缺少 startedBy，预期参数校验失败返回 WF-1001。 */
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

    /** 方法说明：I-04 使用不存在的流程定义发起实例，预期返回 WF-1404。 */
    @Test
    @org.junit.jupiter.api.Order(12)
    void i04ReturnsNotFoundForUnknownDefinition() {
        Map<String, Object> response = post("/api/v1/instances/start", Map.of(
                "processDefId", 999999999L, "definitionVersion", 1, "startedBy", 0L));
        assertError(response, "WF-1404", "I-04 unknown definition");
    }

    /** 方法说明：I-06 发起会签流程后按处理人与状态查询待办任务列表。 */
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

    /** 方法说明：A-01 三人会签全部通过后节点完成、实例完成，并产生审计记录。 */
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

    /** 方法说明：A-02 三人会签中任意一人驳回后节点驳回，剩余任务作废，实例按驳回路径完成。 */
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

    /** 方法说明：A-03 两人或签中首人通过即完成节点与实例，并作废其余待办。 */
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

    /** 方法说明：A-04 两人或签必须全部驳回才判定节点驳回，首人驳回时流程继续等待。 */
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

    /** 方法说明：A-05 比例签阈值 0.67 需三人全部通过（3/3）才达到阈值并完成流程。 */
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

    /** 方法说明：A-06 比例签阈值 0.5 在前两人通过（2/3）达到阈值后完成流程。 */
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

    /** 方法说明：A-07 比例签三人审批完毕但通过比例低于阈值时节点驳回。 */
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

    /** 方法说明：A-08 转办将原任务置为转办态并生成新处理人的替代任务。 */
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

    /** 方法说明：A-09 会签后加签生成参与任务，必须等待加签任务审批后才完成节点。 */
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

    /** 方法说明：A-10 会签前加签未处理时会签驳回必须等待加签任务，流程保持运行。 */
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

    /** 方法说明：A-11 实例完成后再次审批已终态任务，预期返回 WF-3202。 */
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

    /** 方法说明：A-12 实例终态后继续提交审批命令，预期返回 WF-3202。 */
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

    /** 方法说明：A-13 使用相同 commandId 重放已成功审批，应返回缓存结果且不新增审计记录。 */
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

    /** 方法说明：A-14 相同 commandId 携带不同请求载荷，预期幂等校验失败返回 WF-1051。 */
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

    /** 方法说明：A-15 并行多活动节点下未指定节点目标直接撤回，预期因目标歧义返回 WF-3101。 */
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

    /** 方法说明：A-16 审批不存在的任务 ID，预期返回 WF-1001。 */
    @Test
    @org.junit.jupiter.api.Order(35)
    void a16ApproveUnknownTaskFails() throws Exception {
        Map<String, Object> response = approve(999999999999L, commandId("A-16"));
        assertError(response, "WF-1001", "A-16 unknown task");
    }

    /** 方法说明：A-17 审批通过时携带流程变量，验证变量持久化到表单变量表。 */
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

    /** 方法说明：A-18 审批请求缺少 commandId，预期参数校验失败返回 WF-1001。 */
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

    /** 方法说明：B-01 排他网关在 amount=200 时仅命中 amount>100 分支，另一分支不产生任务。 */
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

    /** 方法说明：B-02 排他网关无分支条件命中时保持挂起，不产生任务且实例保持运行。 */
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

    /** 方法说明：B-03 包容网关 amount=50 同时命中两个分支并并行推进至完成。 */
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

    /** 方法说明：B-04 包容网关 amount=95 仅命中一个分支并退化单分支完成。 */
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

    /** 方法说明：B-05 并行网关分叉两条分支，各自生成独立待办且当前节点均可见。 */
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

    /** 方法说明：B-06 并行两分支审批完成后 Join 汇聚并清理到达记录，实例完成。 */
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

    /** 方法说明：B-07 启动变量未命中网关时挂起，审批携带新变量后重新评估网关并推进分支。 */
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

    /** 方法说明：C-01 审批节点退回前置节点 ap1 后重新激活审批并再次流转完成。 */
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

    /** 方法说明：C-02 跳转到 END 节点后实例直接完成，原待办任务被作废。 */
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

    /** 方法说明：C-03 撤回取消实例并作废任务，撤回后不能再审批。 */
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

    /** 方法说明：C-04 带 loopGuard 的自连审批在变量满足退出条件后完成循环。 */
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

    /** 方法说明：C-05 并行分支内回签自身重新激活该分支，与另一分支汇聚后完成。 */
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

    /** 方法说明：C-06 撤回后实例状态查询展示为 TERMINATED，数据库编码为取消态。 */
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

    /** 方法说明：S-01 子流程内审批完成后联动完成父流程，并持久化子流程 Token。 */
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

    /** 方法说明：S-02 多实例并行运行两个子目标，全部审批完成后实例结束。 */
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

    /** 方法说明：S-03 嵌套子流程逐层审批完成后联动父流程结束。 */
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

    /** 方法说明：S-04 多实例子目标内嵌会签，全部审批完成后验证审计数量。 */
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

    /** 方法说明：S-05 并行分支中一侧为子流程一侧为审批，全部完成后父实例结束。 */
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

    /** 方法说明：X-01 并行分支各执行三人会签，全部通过并汇聚后完成实例。 */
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

    /** 方法说明：X-02 并行分支各执行两人或签，各取首位通过后汇聚完成。 */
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

    /** 方法说明：X-03 并行分支回签至前置审批后整段重走，并处理旧分支遗留任务后完成。 */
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

    /** 方法说明：X-04 排他分支命中内嵌子流程，仅子流程分支推进并完成实例。 */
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

    /** 方法说明：X-05 包容网关双分支各自会签后汇聚并完成实例。 */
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

    /** 方法说明：X-06 长混合链路端到端：会签、排他、并行、回签重走与汇聚最终完成。 */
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

    /** 方法说明：E-01 并发审批同一任务仅允许一个请求生效，审计记录只产生一条。 */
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

    /** 方法说明：E-02 顺序审批命令保持 FIFO 顺序，任务版本递增且流转 LSN 有序。 */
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

    /** 方法说明：A-19 转办后由新处理人审批替代任务，配合原会签同事完成后流程继续。 */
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

    /** 方法说明：A-20 已转办的源任务即使被审批也不驱动节点状态，节点继续等待同事任务。 */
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

    /** 方法说明：A-21 加签任务被驳回时直接终止所在节点并按驳回结果结束流程。 */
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

    /** 方法说明：A-22 加签任务转办后由新处理人完成，结合原会签任务使节点完成。 */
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

    /** 方法说明：A-23 加签可指定任意处理人（仅校验操作人权限），任务成功生成。 */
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

    /** 方法说明：A-24 转办可指定任意处理人（仅校验操作人权限），替代任务成功生成。 */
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

    /** 方法说明：A-25 或签全部驳回实例结束后再次审批原任务，预期返回 WF-3202。 */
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

    /** 方法说明：A-26 会签前加签场景下，原会签任务全部通过后仍需等待加签任务审批才完成。 */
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

    /** 方法说明：C-07 跳转到不存在的目标节点应返回失败响应。 */
    @Test
    @org.junit.jupiter.api.Order(56)
    void c07JumpToUnknownNodeRejected() throws Exception {
        long[] def = deploy("C-07", UnifiedFlowDefinitions.twoApprovals());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> ap1 = awaitTasks(instanceId, "ap1", 2);
        Map<String, Object> response = jumpToNode(ap1.get(0), commandId("C-07"), "missing-node");
        assertFalse(Boolean.TRUE.equals(response.get("success")), "C-07 jump to unknown node must fail: " + response);
    }

    /** 方法说明：C-08 退回到不存在的目标节点应返回失败响应。 */
    @Test
    @org.junit.jupiter.api.Order(57)
    void c08RejectToUnknownNodeRejected() throws Exception {
        long[] def = deploy("C-08", UnifiedFlowDefinitions.twoApprovals());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> ap1 = awaitTasks(instanceId, "ap1", 2);
        Map<String, Object> response = rejectToNode(ap1.get(0), commandId("C-08"), "missing-node");
        assertFalse(Boolean.TRUE.equals(response.get("success")), "C-08 reject-to unknown node must fail: " + response);
    }

    /** 方法说明：C-09 相同 commandId 重复撤回应幂等返回缓存成功结果，实例保持取消态。 */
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

    /** 方法说明：C-10 撤回后的实例继续转办或驳回任务均应返回 WF-3202。 */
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

    /** 方法说明：T-01 节点超时 1 秒自动审批（AUTO_APPROVE）推进流程并完成实例。 */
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

    /** 方法说明：T-02 节点超时自动驳回（AUTO_REJECT）终止节点并按驳回路径完成实例。 */
    @Test
    @org.junit.jupiter.api.Order(91)
    void t02TimeoutAutoRejectTerminatesNode() throws Exception {
        long[] def = deploy("T-02", UnifiedFlowDefinitions.timeoutAutoReject());
        long instanceId = start(def[0], (int) def[1], Map.of());
        List<Long> tasks = awaitTasks(instanceId, "tr", 2);
        assertEquals(2L, awaitNodeStatus(instanceId, "tr", 2), "T-02 node auto-rejected");
        awaitInstanceStatus(instanceId, 1);
    }

    /** 方法说明：T-03 节点超时仅通知（NOTIFY）保持任务待办与实例运行，仅发出超时通知事件。 */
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

    /** 方法说明：T-04 无处理器的 SERVICE_TASK 节点按 fail-closed 策略发起失败。 */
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
