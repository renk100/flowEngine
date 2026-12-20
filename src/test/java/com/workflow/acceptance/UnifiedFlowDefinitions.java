/** 模块说明：统一测试用例的流程定义 JSON 工厂（docs/testing/test-plan.md 矩阵的唯一数据源）。
 * 每个参与节点至少两个处理人/目标/分支；定义 JSON 统一使用 edges 连线语法
 * （{"target":...} 无条件线 / {"trigger":"REJECT"} 驳回线 / {"condition":...} 条件线）。 */
package com.workflow.acceptance;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public final class UnifiedFlowDefinitions {

    /** 方法说明：工具类私有构造器，禁止实例化流程定义 JSON 工厂。 */
    private UnifiedFlowDefinitions() {
    }

    /** 拼接节点 JSON 数组与顶层定义。 */
    private static String definition(String startKey, String... nodes) {
        return "{\"processDefId\":1,\"version\":1,\"startNodeKey\":\"" + startKey + "\",\"nodes\":["
                + String.join(",", nodes) + "]}";
    }

    /** 审批节点：passTarget 为无条件线；rejectTarget 非空时生成显式驳回线。 */
    private static String approval(String key, String strategy, double threshold,
                                   List<Long> assignees, String passTarget, String rejectTarget) {
        return approval(key, strategy, threshold, assignees, passTarget, rejectTarget, List.of(), 0);
    }

    /** 方法说明：构造可附加条件线与 loopGuard 的审批节点 JSON。 */
    private static String approval(String key, String strategy, double threshold,
                                   List<Long> assignees, String passTarget, String rejectTarget,
                                   List<String> conditionalEdges, int loopGuard) {
        List<String> edges = new java.util.ArrayList<>();
        if (passTarget != null) {
            edges.add(edge(passTarget));
        }
        edges.addAll(conditionalEdges);
        if (rejectTarget != null) {
            edges.add(rejectEdge(rejectTarget));
        }
        return nodeJson(key, "APPROVAL", strategy, threshold, assignees,
                edges, null, List.of(), loopGuard);
    }

    /** 方法说明：构造带无条件出线的 START 节点 JSON。 */
    private static String start(String key, String target) {
        return nodeJson(key, "START", null, 1.0, List.of(),
                List.of(edge(target)), null, List.of(), 0);
    }

    /** 方法说明：构造无出线的 END 节点 JSON。 */
    private static String end(String key) {
        return nodeJson(key, "END", null, 1.0, List.of(),
                List.of(), null, List.of(), 0);
    }

    /** 网关节点：出线只由 edges 表达（条件线/无条件默认线），不再有 transitions。 */
    private static String gateway(String key, String type, List<String> edges) {
        return nodeJson(key, type, null, 1.0, List.of(), edges, null, List.of(), 0);
    }

    /** 方法说明：构造指向指定子流程起始节点的 SUBPROCESS 节点 JSON。 */
    private static String subProcess(String key, String subStartKey) {
        return nodeJson(key, "SUBPROCESS", null, 1.0, List.of(),
                List.of(), subStartKey, List.of(), 0);
    }

    /** 方法说明：构造带多实例目标列表的 MULTI_INSTANCE 节点 JSON。 */
    private static String multiInstance(String key, List<String> targets) {
        return nodeJson(key, "MULTI_INSTANCE", null, 1.0, List.of(),
                List.of(), null, targets, 0);
    }

    /** 条件线 JSON：condition 为表达式，命中才走。 */
    private static String branch(String condition, String target) {
        return "{\"target\":\"" + target + "\",\"condition\":\"" + condition + "\"}";
    }

    /** 无条件线 JSON：节点正常完成（PASS）即走。 */
    private static String edge(String target) {
        return "{\"target\":\"" + target + "\"}";
    }

    /** 驳回线 JSON：仅审批驳回（REJECT）时走。 */
    private static String rejectEdge(String target) {
        return "{\"target\":\"" + target + "\",\"trigger\":\"REJECT\"}";
    }

    /** 方法说明：按统一 schema 拼装单个节点 JSON，按需输出策略、阈值、处理人、出线与子流程属性。 */
    private static String nodeJson(String key, String type, String strategy, double threshold,
                                   List<Long> assignees, List<String> edges,
                                   String subStartKey, List<String> miTargets, int loopGuard) {
        StringBuilder json = new StringBuilder("{\"key\":\"").append(key)
                .append("\",\"type\":\"").append(type).append("\"");
        if (strategy != null) {
            json.append(",\"strategy\":\"").append(strategy).append("\"");
        }
        if (threshold > 0 && threshold < 1.0) {
            json.append(",\"percentageThreshold\":").append(threshold);
        }
        if (!assignees.isEmpty()) {
            json.append(",\"assignees\":[")
                    .append(assignees.stream().map(String::valueOf).collect(Collectors.joining(",")))
                    .append("]");
        }
        if (!edges.isEmpty()) {
            json.append(",\"edges\":[").append(String.join(",", edges)).append("]");
        }
        if (subStartKey != null) {
            json.append(",\"subProcessStartNodeKey\":\"").append(subStartKey).append("\"");
        }
        if (!miTargets.isEmpty()) {
            json.append(",\"multiInstanceTargets\":[")
                    .append(miTargets.stream().map(t -> "\"" + t + "\"").collect(Collectors.joining(",")))
                    .append("]");
        }
        if (loopGuard > 0) {
            json.append(",\"loopGuard\":").append(loopGuard);
        }
        return json.append("}").toString();
    }

    private static final List<Long> TWO = List.of(0L, 88L);
    private static final List<Long> THREE = List.of(0L, 88L, 99L);

    // ---------- U 组：定义管理 ----------

    /** U-01：全节点类型多节点图（会签×2 → 排他网关 → 双终点）。 */
    public static String fullGraph() {
        return definition("start",
                start("start", "ap1"),
                approval("ap1", "COUNTERSIGN", 1.0, TWO, "ap2", null),
                approval("ap2", "COUNTERSIGN", 1.0, TWO, "exg", null),
                gateway("exg", "EXCLUSIVE_GATEWAY",
                        List.of(branch("amount > 100", "end"), branch("amount <= 100", "end2"))),
                end("end"), end("end2"));
    }

    /** U-03：自环无 loopGuard 的非法定义。 */
    public static String selfLoopWithoutGuard() {
        return definition("start",
                start("start", "loop"),
                approval("loop", "OR_SIGN", 1.0, TWO, "loop", null));
    }

    // ---------- A 组：审批命令 ----------

    /** A-01/A-02：会签三人。 */
    public static String countersignThree() {
        return definition("start",
                start("start", "cs"),
                approval("cs", "COUNTERSIGN", 1.0, THREE, "end", "end"),
                end("end"));
    }

    /** A-03/A-04：或签两人。 */
    public static String orSignTwo() {
        return definition("start",
                start("start", "os"),
                approval("os", "OR_SIGN", 1.0, TWO, "end", "end"),
                end("end"));
    }

    /** A-05/A-07：比例签三人阈值 0.67。 */
    public static String percentageThree67() {
        return definition("start",
                start("start", "pc"),
                approval("pc", "PERCENTAGE", 0.67, THREE, "end", "end"),
                end("end"));
    }

    /** A-06：比例签三人阈值 0.5（挂起后补齐）。 */
    public static String percentageThree50() {
        return definition("start",
                start("start", "pc"),
                approval("pc", "PERCENTAGE", 0.5, THREE, "end", "end"),
                end("end"));
    }

    /** A-08/A-09/A-10：两人会签（转办/加签场景）。 */
    public static String countersignTwo() {
        return definition("start",
                start("start", "cs2"),
                approval("cs2", "COUNTERSIGN", 1.0, TWO, "end", "end"),
                end("end"));
    }

    /** A-17：审批携带变量。 */
    public static String approveVariables() {
        return definition("start",
                start("start", "av"),
                approval("av", "COUNTERSIGN", 1.0, TWO, "end", "end"),
                end("end"));
    }

    // ---------- B 组：网关分支 ----------

    /** B-01/B-02：排他网关两分支（amount>100→bA；amount<50→bB；都不命中则挂起——无默认线）。 */
    public static String exclusiveGateway() {
        return definition("start",
                start("start", "exg"),
                gateway("exg", "EXCLUSIVE_GATEWAY",
                        List.of(branch("amount > 100", "bA"), branch("amount < 50", "bB"))),
                approval("bA", "COUNTERSIGN", 1.0, TWO, "end", null),
                approval("bB", "COUNTERSIGN", 1.0, TWO, "end", null),
                end("end"));
    }

    /** B-03/B-04：包容网关两分支（amount>10→bA；amount<90→bB）。 */
    public static String inclusiveGateway() {
        return definition("start",
                start("start", "ing"),
                gateway("ing", "INCLUSIVE_GATEWAY",
                        List.of(branch("amount > 10", "bA"), branch("amount < 90", "bB"))),
                approval("bA", "COUNTERSIGN", 1.0, TWO, "end", null),
                approval("bB", "COUNTERSIGN", 1.0, TWO, "end", null),
                end("end"));
    }

    /** B-05/B-06/C-05：并行网关两分支 → JOIN → END。 */
    public static String parallelJoin() {
        return definition("start",
                start("start", "pg"),
                gateway("pg", "PARALLEL_GATEWAY",
                        List.of(branch("1 == 1", "bA"), branch("1 == 1", "bB"))),
                approval("bA", "COUNTERSIGN", 1.0, TWO, "join", null),
                approval("bB", "COUNTERSIGN", 1.0, TWO, "join", null),
                gateway("join", "JOIN_GATEWAY", List.of(edge("end"))),
                end("end"));
    }

    /** B-07：审批带变量触发挂起网关重评估（start 变量不命中 → approve 变量命中）。 */
    public static String gatewayReassess() {
        return definition("start",
                start("start", "apA"),
                approval("apA", "COUNTERSIGN", 1.0, TWO, "exg", null),
                gateway("exg", "EXCLUSIVE_GATEWAY", List.of(branch("amount > 100", "bA"))),
                approval("bA", "COUNTERSIGN", 1.0, TWO, "end", null),
                end("end"));
    }

    // ---------- C 组：回签/跳转/撤回/自连 ----------

    /** C-01/C-02：两段审批链（回签目标=ap1，跳转目标=end）。 */
    public static String twoApprovals() {
        return definition("start",
                start("start", "ap1"),
                approval("ap1", "COUNTERSIGN", 1.0, TWO, "ap2", null),
                approval("ap2", "COUNTERSIGN", 1.0, TWO, "end", "end"),
                end("end"));
    }

    /** C-03/C-06：单审批节点（撤回场景）。 */
    public static String singleApproval() {
        return definition("start",
                start("start", "ap1"),
                approval("ap1", "COUNTERSIGN", 1.0, TWO, "end", "end"),
                end("end"));
    }

    /** C-04：自连审批（OR_SIGN，条件线回自身，loopGuard=5）。 */
    public static String selfLoopApproval() {
        return definition("start",
                start("start", "self"),
                approval("self", "OR_SIGN", 1.0, TWO, "end", null,
                        List.of(branch("count < 3", "self")), 5),
                end("end"));
    }

    // ---------- S 组：子流程与多实例 ----------

    /** S-01：子流程（父=start→sub；子流程=spStart→spA→spB→spEnd）。 */
    public static String subProcessFlow() {
        return definition("start",
                start("start", "sub"),
                subProcess("sub", "spStart"),
                start("spStart", "spA"),
                approval("spA", "COUNTERSIGN", 1.0, TWO, "spB", null),
                approval("spB", "COUNTERSIGN", 1.0, TWO, "spEnd", null),
                end("spEnd"));
    }

    /** S-02/S-04：多实例两目标（各自审批 → 子 END），父完成后实例完成。 */
    public static String multiInstanceFlow() {
        return definition("start",
                start("start", "mi"),
                multiInstance("mi", List.of("miA", "miB")),
                approval("miA", "COUNTERSIGN", 1.0, TWO, "miEndA", null),
                approval("miB", "COUNTERSIGN", 1.0, TWO, "miEndB", null),
                end("miEndA"), end("miEndB"));
    }

    /** S-03：嵌套子流程（父→sub1→spA1→sub2→spB1→spEnd2→spEnd1）。 */
    public static String nestedSubProcessFlow() {
        return definition("start",
                start("start", "sub1"),
                subProcess("sub1", "spStart1"),
                start("spStart1", "spA1"),
                approval("spA1", "COUNTERSIGN", 1.0, TWO, "sub2", null),
                subProcess("sub2", "spStart2"),
                start("spStart2", "spB1"),
                approval("spB1", "COUNTERSIGN", 1.0, TWO, "spEnd2", null),
                end("spEnd2"), end("spEnd1"));
    }

    /** S-05：子流程 × 并行（分支A=子流程，分支B=审批；全子完成父走无条件线到 end）。 */
    public static String subProcessParallel() {
        return definition("start",
                start("start", "pg"),
                gateway("pg", "PARALLEL_GATEWAY",
                        List.of(branch("1 == 1", "sub"), branch("1 == 1", "bB"))),
                subProcess("sub", "spStart"),
                start("spStart", "spA"),
                approval("spA", "COUNTERSIGN", 1.0, TWO, "spEnd", null),
                end("spEnd"),
                approval("bB", "COUNTERSIGN", 1.0, TWO, "end", null),
                end("end"));
    }

    // ---------- X 组：组合场景 ----------

    /** X-01：并行 × 会签（两分支各 3 人会签 → JOIN → END）。 */
    public static String parallelCountersign() {
        return definition("start",
                start("start", "pg"),
                gateway("pg", "PARALLEL_GATEWAY",
                        List.of(branch("1 == 1", "csA"), branch("1 == 1", "csB"))),
                approval("csA", "COUNTERSIGN", 1.0, THREE, "join", null),
                approval("csB", "COUNTERSIGN", 1.0, THREE, "join", null),
                gateway("join", "JOIN_GATEWAY", List.of(edge("end"))),
                end("end"));
    }

    /** X-02：并行 × 或签（两分支各 2 人或签 → JOIN → END）。 */
    public static String parallelOrSign() {
        return definition("start",
                start("start", "pg"),
                gateway("pg", "PARALLEL_GATEWAY",
                        List.of(branch("1 == 1", "osA"), branch("1 == 1", "osB"))),
                approval("osA", "OR_SIGN", 1.0, TWO, "join", null),
                approval("osB", "OR_SIGN", 1.0, TWO, "join", null),
                gateway("join", "JOIN_GATEWAY", List.of(edge("end"))),
                end("end"));
    }

    /** X-03：回签 × 并行（ap0 → 并行 → 分支；回签目标=ap0 整段重走）。 */
    public static String rejectBackParallel() {
        return definition("start",
                start("start", "ap0"),
                approval("ap0", "COUNTERSIGN", 1.0, TWO, "pg", null),
                gateway("pg", "PARALLEL_GATEWAY",
                        List.of(branch("1 == 1", "bA"), branch("1 == 1", "bB"))),
                approval("bA", "COUNTERSIGN", 1.0, TWO, "join", null),
                approval("bB", "COUNTERSIGN", 1.0, TWO, "join", null),
                gateway("join", "JOIN_GATEWAY", List.of(edge("end"))),
                end("end"));
    }

    /** X-04：排他分支内嵌子流程（amount>100→子流程分支；否则→bB）。 */
    public static String exclusiveSubProcess() {
        return definition("start",
                start("start", "exg"),
                gateway("exg", "EXCLUSIVE_GATEWAY",
                        List.of(branch("amount > 100", "sub"), branch("amount <= 100", "bB"))),
                subProcess("sub", "spStart"),
                start("spStart", "spA"),
                approval("spA", "COUNTERSIGN", 1.0, TWO, "spEnd", null),
                end("spEnd"),
                approval("bB", "COUNTERSIGN", 1.0, TWO, "end", null),
                end("end"));
    }

    /** X-05：包容多分支各自会签后 JOIN。 */
    public static String inclusiveCountersignJoin() {
        return definition("start",
                start("start", "ing"),
                gateway("ing", "INCLUSIVE_GATEWAY",
                        List.of(branch("amount > 10", "csA"), branch("amount < 90", "csB"))),
                approval("csA", "COUNTERSIGN", 1.0, TWO, "join", null),
                approval("csB", "COUNTERSIGN", 1.0, TWO, "join", null),
                gateway("join", "JOIN_GATEWAY", List.of(edge("end"))),
                end("end"));
    }

    /** X-06：长链路混合（会签→排他→并行→回签→并行重走→JOIN→END）。 */
    public static String longMixedChain() {
        return definition("start",
                start("start", "cs"),
                approval("cs", "COUNTERSIGN", 1.0, THREE, "exg", null),
                gateway("exg", "EXCLUSIVE_GATEWAY",
                        List.of(branch("amount > 100", "pg"), branch("amount <= 100", "bAlt"))),
                gateway("pg", "PARALLEL_GATEWAY",
                        List.of(branch("1 == 1", "bA"), branch("1 == 1", "bB"))),
                approval("bA", "COUNTERSIGN", 1.0, TWO, "join", null),
                approval("bB", "COUNTERSIGN", 1.0, TWO, "join", null),
                approval("bAlt", "COUNTERSIGN", 1.0, TWO, "end", null),
                gateway("join", "JOIN_GATEWAY", List.of(edge("end"))),
                end("end"));
    }

    // ---------- 新增：操作边界与超时/自动节点 ----------

    /** A-19/A-20：两段审批链（转办延续与源任务失效）。 */
    public static String transferChain() {
        return definition("start",
                start("start", "t1"),
                approval("t1", "COUNTERSIGN", 1.0, TWO, "end", "end"),
                end("end"));
    }

    /** A-21/A-22：两人会签（加签任务驳回/再转办）。 */
    public static String addSignRejectChain() {
        return countersignTwo();
    }

    /** T-01：节点超时自动审批（1 秒后 AUTO_APPROVE）。 */
    public static String timeoutAutoApprove() {
        String node = "{\"key\":\"ta\",\"type\":\"APPROVAL\",\"strategy\":\"COUNTERSIGN\","
                + "\"assignees\":[0,88],\"edges\":[{\"target\":\"end\"}],"
                + "\"timeout\":{\"afterSeconds\":1,\"action\":\"AUTO_APPROVE\",\"notify\":false}}";
        return definition("start",
                start("start", "ta"),
                node,
                end("end"));
    }

    /** T-02：节点超时自动驳回（1 秒后 AUTO_REJECT）。 */
    public static String timeoutAutoReject() {
        String node = "{\"key\":\"tr\",\"type\":\"APPROVAL\",\"strategy\":\"COUNTERSIGN\","
                + "\"assignees\":[0,88],\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}],"
                + "\"timeout\":{\"afterSeconds\":1,\"action\":\"AUTO_REJECT\",\"notify\":false}}";
        return definition("start",
                start("start", "tr"),
                node,
                end("end"));
    }

    /** T-03：节点超时仅通知（1 秒后 NOTIFY，任务保持待办）。 */
    public static String timeoutNotify() {
        String node = "{\"key\":\"tn\",\"type\":\"APPROVAL\",\"strategy\":\"COUNTERSIGN\","
                + "\"assignees\":[0,88],\"edges\":[{\"target\":\"end\"}],"
                + "\"timeout\":{\"afterSeconds\":1,\"action\":\"NOTIFY\",\"notify\":true}}";
        return definition("start",
                start("start", "tn"),
                node,
                end("end"));
    }

    /** T-04：自动节点 SERVICE_TASK（生产无处理器，fail-closed）。 */
    public static String serviceTaskNode() {
        return definition("start",
                start("start", "svc"),
                nodeJson("svc", "SERVICE_TASK", null, 1.0, List.of(),
                        List.of(edge("end")), null, List.of(), 0),
                end("end"));
    }
}
