/** 模块说明：通过真实 HTTP 端口 + MySQL + Redis 执行运行图预测与多子流程阻塞等待全链路接口测试。 */
package com.workflow.acceptance;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 真实全栈 HTTP 接口测试（非 Mock / 非单测）：
 * 开启方式：WORKFLOW_RUN_REAL_E2E=true mvn -o test -Dtest=RealGraphPreviewHttpTest
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_REAL_E2E", matches = "true")
class RealGraphPreviewHttpTest {
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    @LocalServerPort
    private int port;

    private final JsonMapper mapper = JsonMapper.builder().findAndAddModules().build();
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    @Test
    /** 真实接口场景 1：缺失变量不可预测 -> 变量命中条件预测 -> 审批流转后三态实时切换 -> 动态指派覆盖。 */
    void realHttpGraphPreviewVariablesAndDesignations() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String defJson = """
                {
                  "processDefId": 1,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88],
                      "designations": [
                        { "targetNodeKey": "gw1", "type": "GATEWAY_BRANCH", "required": false },
                        { "targetNodeKey": "smallAp", "type": "ASSIGNEE", "required": false, "multiple": true }
                      ],
                      "edges": [{ "target": "gw1" }] },
                    { "key": "gw1", "type": "EXCLUSIVE_GATEWAY", "edges": [
                        { "target": "bigAp", "condition": "amount > 1000" },
                        { "target": "smallAp" }
                      ] },
                    { "key": "bigAp", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [201, 202], "edges": [{ "target": "end" }] },
                    { "key": "smallAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [301], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        Map<String, Object> def = deploy("gp-var-" + suffix, "运行图预测测试-" + suffix, defJson);
        long defId = num(def.get("id"));
        int version = (int) num(def.get("version"));

        // 1A. 不带 amount 启动：gw1 不可预测（待上游指派或缺少变量）
        long instNoVar = startInstance(defId, version, Map.of());
        Map<String, Object> preview1 = dataMap(get("/api/v1/instances/" + instNoVar + "/graph-preview", 88L));
        Map<String, Object> nodes1 = map(preview1.get("nodes"));
        assertEquals("COMPLETED", map(nodes1.get("start")).get("state"));
        assertEquals("ACTIVE", map(nodes1.get("ap1")).get("state"));
        assertEquals(Boolean.FALSE, map(nodes1.get("gw1")).get("predictable"));
        assertEquals("UNKNOWN", map(nodes1.get("gw1")).get("routeSource"));
        assertEquals("UNSTARTED", map(nodes1.get("bigAp")).get("state"));

        // 1B. 带 amount=5000 启动，并真实执行 ap1 审批并指派 gw1 -> smallAp、smallAp -> [777, 888]
        long instVar = startInstance(defId, version, Map.of("amount", 5000));
        List<Map<String, Object>> tasks = dataList(get("/api/v1/instances/" + instVar + "/tasks", 88L));
        long ap1TaskId = num(tasks.getFirst().get("id"));

        Map<String, Object> approveResp = post("/api/v1/tasks/" + ap1TaskId + "/approve", Map.of(
                "commandId", "gp-approve-" + suffix,
                "opinion", "指派小额分支并指定两人",
                "designations", List.of(
                        Map.of("targetNodeKey", "gw1", "type", "GATEWAY_BRANCH", "values", List.of("smallAp")),
                        Map.of("targetNodeKey", "smallAp", "type", "ASSIGNEE", "values", List.of("777", "888")))),
                88L);
        assertEquals(Boolean.TRUE, approveResp.get("success"), approveResp.toString());

        // 立即通过真实 HTTP 查询 graph-preview：ap1=COMPLETED, gw1=COMPLETED/GATEWAY_DESIGNATION, smallAp=ACTIVE
        Map<String, Object> preview2 = dataMap(get("/api/v1/instances/" + instVar + "/graph-preview", 88L));
        Map<String, Object> nodes2 = map(preview2.get("nodes"));
        assertEquals("COMPLETED", map(nodes2.get("ap1")).get("state"));
        assertEquals("ACTIVE", map(nodes2.get("smallAp")).get("state"));
        assertEquals("DESIGNATION", map(nodes2.get("smallAp")).get("assigneeSource"));
        assertEquals(2L, num(map(nodes2.get("smallAp")).get("predictedAssigneeCount")));
        assertEquals("UNSTARTED", map(nodes2.get("bigAp")).get("state"));
        assertEquals("PREDICTED", map(nodes2.get("end")).get("state"));
    }

    @Test
    /** 真实接口场景 2：多实例并行子流程（ALL）阻塞等待标记、parentNodeKey 归属与子流程待办处理人列表。 */
    void realHttpMultiSubProcessBlockingAndAssignees() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String keyA = "gp-sub-a-" + suffix;
        String keyB = "gp-sub-b-" + suffix;

        String childAJson = """
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "apA" }] },
                    { "key": "apA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        String childBJson = """
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "apB" }] },
                    { "key": "apB", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        deploy(keyA, "子流程A-" + suffix, childAJson);
        deploy(keyB, "子流程B-" + suffix, childBJson);

        String parentJson = """
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "subNode" }] },
                    { "key": "subNode", "type": "SUBPROCESS",
                      "subProcessKeys": ["%s", "%s"], "completionCondition": "ALL",
                      "edges": [{ "target": "finalAp" }] },
                    { "key": "finalAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [202], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """.formatted(keyA, keyB);
        Map<String, Object> parentDef = deploy("gp-parent-" + suffix, "父流程-" + suffix, parentJson);
        long parentId = startInstance(num(parentDef.get("id")), (int) num(parentDef.get("version")), Map.of());

        // 等待两个子流程均启动完成
        List<Map<String, Object>> subLinks = awaitSubLinks(parentId, 2);
        for (Map<String, Object> link : subLinks) {
            assertEquals("subNode", link.get("parentNodeKey"), "独立子流程关系必须返回 parentNodeKey");
        }

        // ① 校验初始 graph-preview：subNode=WAITING，2 条子流程均 blockingParent=true 且包含真实待办处理人
        Map<String, Object> preview1 = awaitSubPreview(parentId, 2, 2);
        Map<String, Object> subSummary1 = map(map(map(preview1.get("nodes")).get("subNode")).get("subProcessSummary"));
        assertEquals("ALL", subSummary1.get("completionCondition"));
        List<Map<String, Object>> children1 = listOfMaps(subSummary1.get("children"));
        assertEquals(2, children1.size());
        long childATaskId = -1L;
        long childBTaskId = -1L;
        for (Map<String, Object> ch : children1) {
            assertEquals(Boolean.TRUE, ch.get("blockingParent"), ch.toString());
            List<Map<String, Object>> pending = listOfMaps(ch.get("pendingTasks"));
            assertEquals(1, pending.size(), "每个子实例应各有 1 条待办: " + ch);
            String key = String.valueOf(ch.get("childProcessKey"));
            if (keyA.equals(key)) {
                assertEquals(101L, num(pending.getFirst().get("assigneeId")));
                childATaskId = num(pending.getFirst().get("taskId"));
            } else if (keyB.equals(key)) {
                assertEquals(102L, num(pending.getFirst().get("assigneeId")));
                childBTaskId = num(pending.getFirst().get("taskId"));
            }
        }
        assertTrue(childATaskId > 0 && childBTaskId > 0);
        assertEquals("PREDICTED", map(map(preview1.get("nodes")).get("finalAp")).get("state"));
        assertEquals(1L, num(map(map(preview1.get("nodes")).get("finalAp")).get("predictedAssigneeCount")));

        // ② 通过子流程 A：subA 不再阻塞，subB 仍 blockingParent=true，remainingRequired=1
        assertEquals(Boolean.TRUE, post("/api/v1/tasks/" + childATaskId + "/approve",
                Map.of("commandId", "gp-subA-" + suffix, "opinion", "子流程A通过"), 101L).get("success"));
        Map<String, Object> preview2 = awaitSubPreview(parentId, 1, 1);
        List<Map<String, Object>> children2 = listOfMaps(
                map(map(map(preview2.get("nodes")).get("subNode")).get("subProcessSummary")).get("children"));
        for (Map<String, Object> ch : children2) {
            String key = String.valueOf(ch.get("childProcessKey"));
            if (keyA.equals(key)) {
                assertEquals("COMPLETED", ch.get("status"));
                assertEquals(Boolean.FALSE, ch.get("blockingParent"));
            } else if (keyB.equals(key)) {
                assertEquals(Boolean.TRUE, ch.get("blockingParent"));
                assertFalse(listOfMaps(ch.get("pendingTasks")).isEmpty());
            }
        }

        // ③ 通过子流程 B：主流程应放行到 finalAp=ACTIVE，subNode=COMPLETED
        assertEquals(Boolean.TRUE, post("/api/v1/tasks/" + childBTaskId + "/approve",
                Map.of("commandId", "gp-subB-" + suffix, "opinion", "子流程B通过"), 102L).get("success"));
        Map<String, Object> preview3 = awaitNodeState(parentId, "finalAp", "ACTIVE");
        assertEquals("COMPLETED", map(map(preview3.get("nodes")).get("subNode")).get("state"));
        assertEquals("ACTIVE", map(map(preview3.get("nodes")).get("finalAp")).get("state"));
    }

    @Test
    /** 真实接口场景 3：ANY 条件子流程节点级开关 cancelRemainingOnComplete（默认自动取消 vs 显式关闭保留待办）。 */
    void realHttpSubProcessAnyCancelRemainingToggle() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String childKey = "gp-any-child-" + suffix;
        String childJson = """
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap" }] },
                    { "key": "ap", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        deploy(childKey, "ANY子流程-" + suffix, childJson);

        // 3A. 默认开启（未传 cancelRemainingOnComplete）：完成第 1 个子流程后，剩余兄弟自动变为 CANCELED 且无待办
        String parentAutoJson = """
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "subNode" }] },
                    { "key": "subNode", "type": "SUBPROCESS",
                      "subProcessKeys": ["%s", "%s"], "completionCondition": "ANY",
                      "edges": [{ "target": "finalAp" }] },
                    { "key": "finalAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [202], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """.formatted(childKey, childKey);
        Map<String, Object> parentAutoDef = deploy("gp-any-auto-" + suffix, "ANY默认取消-" + suffix, parentAutoJson);
        long parentAutoId = startInstance(num(parentAutoDef.get("id")), (int) num(parentAutoDef.get("version")), Map.of());
        Map<String, Object> autoPreview = awaitSubPreview(parentAutoId, 0, 1);
        List<Map<String, Object>> autoChildren = listOfMaps(
                map(map(map(autoPreview.get("nodes")).get("subNode")).get("subProcessSummary")).get("children"));
        assertEquals(2, autoChildren.size());
        long firstTaskId = num(listOfMaps(autoChildren.getFirst().get("pendingTasks")).getFirst().get("taskId"));
        assertEquals(Boolean.TRUE, post("/api/v1/tasks/" + firstTaskId + "/approve",
                Map.of("commandId", "gp-any-auto-ok-" + suffix, "opinion", "任一完成"), 101L).get("success"));
        awaitNodeState(parentAutoId, "finalAp", "ACTIVE");
        long deadline = System.currentTimeMillis() + 15_000;
        boolean siblingsCanceled = false;
        while (System.currentTimeMillis() < deadline) {
            Map<String, Object> p = dataMap(get("/api/v1/instances/" + parentAutoId + "/graph-preview", 88L));
            List<Map<String, Object>> chs = listOfMaps(
                    map(map(map(p.get("nodes")).get("subNode")).get("subProcessSummary")).get("children"));
            long completedCnt = chs.stream().filter(c -> "COMPLETED".equals(c.get("status"))).count();
            long canceledCnt = chs.stream().filter(c -> "CANCELED".equals(c.get("status"))
                    && listOfMaps(c.get("pendingTasks")).isEmpty()).count();
            if (completedCnt == 1 && canceledCnt == 1) {
                siblingsCanceled = true;
                break;
            }
            Thread.sleep(150);
        }
        assertTrue(siblingsCanceled, "默认 ANY 放行后，剩余兄弟子流程必须变为 CANCELED 且待办清空");

        // 3B. 显式关闭 cancelRemainingOnComplete=false：放行后兄弟子流程保留 CREATED/待办
        String parentKeepJson = """
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "subNode" }] },
                    { "key": "subNode", "type": "SUBPROCESS",
                      "subProcessKeys": ["%s", "%s"], "completionCondition": "ANY", "cancelRemainingOnComplete": false,
                      "edges": [{ "target": "finalAp" }] },
                    { "key": "finalAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [202], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """.formatted(childKey, childKey);
        Map<String, Object> parentKeepDef = deploy("gp-any-keep-" + suffix, "ANY保留兄弟-" + suffix, parentKeepJson);
        long parentKeepId = startInstance(num(parentKeepDef.get("id")), (int) num(parentKeepDef.get("version")), Map.of());
        Map<String, Object> keepPreview = awaitSubPreview(parentKeepId, 0, 1);
        List<Map<String, Object>> keepChildren = listOfMaps(
                map(map(map(keepPreview.get("nodes")).get("subNode")).get("subProcessSummary")).get("children"));
        long keepFirstTaskId = num(listOfMaps(keepChildren.getFirst().get("pendingTasks")).getFirst().get("taskId"));
        assertEquals(Boolean.TRUE, post("/api/v1/tasks/" + keepFirstTaskId + "/approve",
                Map.of("commandId", "gp-any-keep-ok-" + suffix, "opinion", "任一完成保留兄弟"), 101L).get("success"));
        awaitNodeState(parentKeepId, "finalAp", "ACTIVE");
        Thread.sleep(500);
        Map<String, Object> afterKeep = dataMap(get("/api/v1/instances/" + parentKeepId + "/graph-preview", 88L));
        List<Map<String, Object>> chsKeep = listOfMaps(
                map(map(map(afterKeep.get("nodes")).get("subNode")).get("subProcessSummary")).get("children"));
        assertEquals(1L, chsKeep.stream().filter(c -> "COMPLETED".equals(c.get("status"))).count());
        assertEquals(1L, chsKeep.stream().filter(c -> "CREATED".equals(c.get("status"))
                && !listOfMaps(c.get("pendingTasks")).isEmpty()).count(), "关闭开关后剩余子流程必须保留待办");
    }

    // ==================== HTTP 辅助方法 ====================

    /** 方法说明：通过真实 HTTP 部署流程定义并返回响应 data 映射。 */
    private Map<String, Object> deploy(String keyName, String name, String defJson) throws Exception {
        Map<String, Object> resp = post("/api/v1/definitions/deploy", Map.of(
                "keyName", keyName, "name", name, "definitionJson", defJson), 88L);
        assertEquals(Boolean.TRUE, resp.get("success"), resp.toString());
        return dataMap(resp);
    }

    /** 方法说明：通过真实 HTTP 发起流程实例并返回 instanceId。 */
    private long startInstance(long defId, int version, Map<String, Object> variables) throws Exception {
        Map<String, Object> resp = post("/api/v1/instances/start", Map.of(
                "processDefId", defId, "definitionVersion", version,
                "startedBy", 88L, "variables", variables), 88L);
        assertEquals(Boolean.TRUE, resp.get("success"), resp.toString());
        return num(dataMap(resp).get("instanceId"));
    }

    /** 方法说明：轮询等待父实例子流程关系数量达到期望值。 */
    private List<Map<String, Object>> awaitSubLinks(long parentId, int expectedCount) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            List<Map<String, Object>> links = dataList(get("/api/v1/instances/" + parentId + "/sub-processes", 88L));
            if (links.size() >= expectedCount) {
                return links;
            }
            Thread.sleep(150);
        }
        List<Map<String, Object>> links = dataList(get("/api/v1/instances/" + parentId + "/sub-processes", 88L));
        assertEquals(expectedCount, links.size(), "子流程启动超时: " + links);
        return links;
    }

    /** 方法说明：轮询等待运行图预测中子流程汇总达到预期完成数、剩余数且待办就绪。 */
    private Map<String, Object> awaitSubPreview(long parentId, int expectedCompleted, int expectedRemaining) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        Map<String, Object> last = null;
        while (System.currentTimeMillis() < deadline) {
            last = dataMap(get("/api/v1/instances/" + parentId + "/graph-preview", 88L));
            Object subRaw = map(map(last.get("nodes")).get("subNode")).get("subProcessSummary");
            if (subRaw instanceof Map<?, ?> sub) {
                long completed = num(sub.get("completedCount"));
                long remaining = num(sub.get("remainingRequired"));
                List<Map<String, Object>> children = listOfMaps(sub.get("children"));
                boolean tasksReady = children.stream().allMatch(ch ->
                        "COMPLETED".equals(ch.get("status")) || !listOfMaps(ch.get("pendingTasks")).isEmpty());
                if (completed == expectedCompleted && remaining == expectedRemaining && tasksReady) {
                    return last;
                }
            }
            Thread.sleep(150);
        }
        assertNotNull(last);
        Map<String, Object> sub = map(map(map(last.get("nodes")).get("subNode")).get("subProcessSummary"));
        assertEquals(expectedCompleted, num(sub.get("completedCount")), last.toString());
        assertEquals(expectedRemaining, num(sub.get("remainingRequired")), last.toString());
        return last;
    }

    /** 方法说明：轮询等待指定节点在运行图预测中达到期望状态。 */
    private Map<String, Object> awaitNodeState(long instanceId, String nodeKey, String expectedState) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        Map<String, Object> last = null;
        while (System.currentTimeMillis() < deadline) {
            last = dataMap(get("/api/v1/instances/" + instanceId + "/graph-preview", 88L));
            Object state = map(map(last.get("nodes")).get(nodeKey)).get("state");
            if (expectedState.equals(state)) {
                return last;
            }
            Thread.sleep(150);
        }
        assertNotNull(last);
        assertEquals(expectedState, map(map(last.get("nodes")).get(nodeKey)).get("state"), last.toString());
        return last;
    }

    /** 方法说明：使用指定操作人请求头发送 HTTP GET 并反序列化响应。 */
    private Map<String, Object> get(String path, long operatorId) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .header("X-Operator-Id", String.valueOf(operatorId))
                .GET()
                .timeout(Duration.ofSeconds(15))
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, resp.statusCode(), "GET " + path + " => " + resp.body());
        return mapper.readValue(resp.body(), MAP_TYPE);
    }

    /** 方法说明：使用指定操作人请求头发送 JSON POST 并反序列化响应。 */
    private Map<String, Object> post(String path, Map<String, Object> body, long operatorId) throws Exception {
        String json = mapper.writeValueAsString(body);
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .header("X-Operator-Id", String.valueOf(operatorId))
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .timeout(Duration.ofSeconds(15))
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, resp.statusCode(), "POST " + path + " => " + resp.body());
        return mapper.readValue(resp.body(), MAP_TYPE);
    }

    /** 方法说明：从响应中提取 data 映射。 */
    @SuppressWarnings("unchecked")
    private Map<String, Object> dataMap(Map<String, Object> resp) {
        return (Map<String, Object>) resp.get("data");
    }

    /** 方法说明：从响应中提取 data 列表并转换为 Map 列表。 */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> dataList(Map<String, Object> resp) {
        return (List<Map<String, Object>>) resp.get("data");
    }

    /** 方法说明：将对象安全转换为 Map，非映射时返回空 Map。 */
    @SuppressWarnings("unchecked")
    private Map<String, Object> map(Object obj) {
        return obj instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    /** 方法说明：将对象安全转换为 Map 列表，非列表时返回空列表。 */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> listOfMaps(Object obj) {
        return obj instanceof List<?> l ? (List<Map<String, Object>>) l : List.of();
    }

    /** 方法说明：将数值对象转换为 long。 */
    private long num(Object v) {
        return ((Number) v).longValue();
    }
}
