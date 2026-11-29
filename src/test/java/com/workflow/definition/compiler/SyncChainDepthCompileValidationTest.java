/** 模块说明：验证同步模式连续自动节点链深校验（画图/发布期拦截，而非运行期卡死）。 */
package com.workflow.definition.compiler;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SyncChainDepthCompileValidationTest {

    /** 方法说明：构建 start → N 个连续网关 → end 的 JSON 定义（全自动段，无审批打断）。 */
    private static String gatewayChainJson(int gatewayCount, String transitionMode) {
        StringBuilder nodes = new StringBuilder();
        nodes.append("{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"gw0\"}]},");
        for (int i = 0; i < gatewayCount; i++) {
            String target = i == gatewayCount - 1 ? "end" : "gw" + (i + 1);
            nodes.append("{\"key\":\"gw").append(i).append("\",\"type\":\"EXCLUSIVE_GATEWAY\",")
                    .append("\"edges\":[{\"target\":\"").append(target).append("\"}]},");
        }
        nodes.append("{\"key\":\"end\",\"type\":\"END\",\"edges\":[]}");
        String modeField = transitionMode == null
                ? "" : ",\"transitionMode\":\"" + transitionMode + "\"";
        return "{\"processDefId\":100,\"version\":1,\"startNodeKey\":\"start\""
                + modeField + ",\"nodes\":[" + nodes + "]}";
    }

    @Test
    /** 方法说明：SYNC 模式恰好 15 个连续网关——合法（15 跳跟随 ≤ 16 跳预算，END 可被最终一跳激活）。 */
    void syncModeAllowsFifteenConsecutiveGateways() {
        assertDoesNotThrow(() -> new JsonDefinitionCompiler().compileArtifacts(gatewayChainJson(15, "SYNC")));
    }

    @Test
    /** 方法说明：SYNC 模式 16 个连续网关——拒绝发布（第 16 个网关的 MOVE 已无预算可跟，
     * 其目标节点会被静默搁置，同步模式运行时卡死）。 */
    void syncModeRejectsSixteenConsecutiveGateways() {
        DefinitionCompileException error = assertThrows(DefinitionCompileException.class,
                () -> new JsonDefinitionCompiler().compileArtifacts(gatewayChainJson(16, "SYNC")));
        assertTrue(error.getMessage().contains("consecutive auto-flow nodes exceed limit"),
                "错误信息应说明连续自动节点超限，实际=" + error.getMessage());
    }

    @Test
    /** 方法说明：缺省模式（SYNC 默认）同样拦截超长自动段——向后兼容且默认保护。 */
    void defaultSyncModeRejectsOversizedAutoSegment() {
        assertThrows(DefinitionCompileException.class,
                () -> new JsonDefinitionCompiler().compileArtifacts(gatewayChainJson(20, null)));
    }

    @Test
    /** 方法说明：ASYNC 模式 20 个连续网关——允许发布（下游自动链由异步驱动分段后台续跑，
     * 不受单请求链深预算约束；结构性检查仍全量执行）。 */
    void asyncModeAllowsLongConsecutiveGatewayChain() {
        assertDoesNotThrow(() -> new JsonDefinitionCompiler().compileArtifacts(gatewayChainJson(20, "ASYNC")));
    }

    @Test
    /** 方法说明：审批节点打断游程——两个长网关段之间夹审批，SYNC 模式合法。
     * 前段 15 个网关（≤15），后段 4 个网关，各自独立计程。 */
    void syncModeAllowsAutoSegmentsSeparatedByApproval() {
        StringBuilder nodes = new StringBuilder();
        nodes.append("{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"gw0\"}]},");
        for (int i = 0; i < 15; i++) {
            String target = i == 14 ? "approve" : "gw" + (i + 1);
            nodes.append("{\"key\":\"gw").append(i).append("\",\"type\":\"EXCLUSIVE_GATEWAY\",")
                    .append("\"edges\":[{\"target\":\"").append(target).append("\"}]},");
        }
        nodes.append("{\"key\":\"approve\",\"type\":\"APPROVAL\",\"strategy\":\"COUNTERSIGN\",")
                .append("\"edges\":[{\"target\":\"gw15\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},");
        nodes.append("{\"key\":\"gw15\",\"type\":\"EXCLUSIVE_GATEWAY\",\"edges\":[{\"target\":\"gw16\"}]},");
        nodes.append("{\"key\":\"gw16\",\"type\":\"EXCLUSIVE_GATEWAY\",\"edges\":[{\"target\":\"gw17\"}]},");
        nodes.append("{\"key\":\"gw17\",\"type\":\"EXCLUSIVE_GATEWAY\",\"edges\":[{\"target\":\"gw18\"}]},");
        nodes.append("{\"key\":\"gw18\",\"type\":\"EXCLUSIVE_GATEWAY\",\"edges\":[{\"target\":\"end\"}]},");
        nodes.append("{\"key\":\"end\",\"type\":\"END\",\"edges\":[]}");
        String json = "{\"processDefId\":100,\"version\":1,\"startNodeKey\":\"start\",\"nodes\":[" + nodes + "]}";
        assertDoesNotThrow(() -> new JsonDefinitionCompiler().compileArtifacts(json));
    }
}