/** 模块说明：校验退回策略与动态指派规则的 JSON 编译、默认值与语义错误拦截。 */
package com.workflow.definition.compiler;

import com.workflow.common.enums.DesignationTriggerMode;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReturnAndDesignationCompilerTest {
    private final JsonDefinitionCompiler compiler = new JsonDefinitionCompiler(
            JsonMapper.builder().findAndAddModules().build());

    /** 方法说明：验证退回策略与动态指派规则各类型、触发模式及候选处理人配置正确编译。 */
    @Test
    void compilesReturnPolicyAndDesignationsCorrectly() {
        String json = """
                {
                  "processDefId": 1001,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    {
                      "key": "a", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [101, 102],
                      "designationTriggerMode": "EVERY_APPROVER",
                      "designations": [
                        { "targetNodeKey": "b", "type": "ASSIGNEE", "required": true, "multiple": true, "candidateAssigneeIds": [201, 202, 203], "useTargetNodeAssignees": true },
                        { "targetNodeKey": "gw1", "type": "GATEWAY_BRANCH", "required": true, "multiple": false }
                      ],
                      "edges": [{ "target": "gw1" }]
                    },
                    {
                      "key": "gw1", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "b", "condition": "amount > 100" },
                        { "target": "c" }
                      ]
                    },
                    {
                      "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [],
                      "returnPolicy": {
                        "mode": "DIRECT_RETURN",
                        "fixedTargetNodeKey": "a",
                        "assigneeMode": "HISTORICAL_APPROVERS"
                      },
                      "edges": [{ "target": "end" }]
                    },
                    {
                      "key": "c", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [301],
                      "returnPolicy": {
                        "mode": "USER_SELECT",
                        "allowedTargetNodeKeys": ["start", "a"],
                        "assigneeMode": "CONFIGURED_ASSIGNEES"
                      },
                      "edges": [{ "target": "end" }]
                    },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        CompiledDefinition def = compiler.compileArtifacts(json);
        ExecutionGraphNode nodeA = def.graph().node("a").orElseThrow();
        assertEquals(DesignationTriggerMode.EVERY_APPROVER, nodeA.designationTriggerMode());
        assertEquals(2, nodeA.designations().size());
        assertEquals(DesignationType.ASSIGNEE, nodeA.designations().get(0).type());
        assertTrue(nodeA.designations().get(0).required());
        assertTrue(nodeA.designations().get(0).multiple());
        assertEquals(List.of(201L, 202L, 203L), nodeA.designations().get(0).candidateAssigneeIds());
        assertTrue(nodeA.designations().get(0).useTargetNodeAssignees());
        assertEquals(DesignationType.GATEWAY_BRANCH, nodeA.designations().get(1).type());

        ExecutionGraphNode nodeB = def.graph().node("b").orElseThrow();
        assertNotNull(nodeB.returnPolicy());
        assertEquals(ReturnMode.DIRECT_RETURN, nodeB.returnPolicy().mode());
        assertEquals("a", nodeB.returnPolicy().fixedTargetNodeKey());
        assertEquals(ReturnAssigneeMode.HISTORICAL_APPROVERS, nodeB.returnPolicy().assigneeMode());

        ExecutionGraphNode nodeC = def.graph().node("c").orElseThrow();
        assertEquals(ReturnMode.USER_SELECT, nodeC.returnPolicy().mode());
        assertEquals(List.of("start", "a"), nodeC.returnPolicy().allowedTargetNodeKeys());
        assertEquals(ReturnAssigneeMode.CONFIGURED_ASSIGNEES, nodeC.returnPolicy().assigneeMode());
    }

    /** 方法说明：验证退回策略与动态指派的多类非法配置在编译期被拒绝。 */
    @Test
    void rejectsInvalidReturnPolicyAndDesignationConfigs() {
        // 1. 固定退回目标指向自身
        assertThrows(DefinitionCompileException.class, () -> compiler.compile("""
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [1],
                      "returnPolicy": { "fixedTargetNodeKey": "a" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """));

        // 2. 固定退回目标指向 END 节点
        assertThrows(DefinitionCompileException.class, () -> compiler.compile("""
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [1],
                      "returnPolicy": { "fixedTargetNodeKey": "end" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """));

        // 3. 排他网关分支指派不允许 multiple=true
        assertThrows(DefinitionCompileException.class, () -> compiler.compile("""
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [1],
                      "designations": [{ "targetNodeKey": "gw", "type": "GATEWAY_BRANCH", "multiple": true }],
                      "edges": [{ "target": "gw" }] },
                    { "key": "gw", "type": "EXCLUSIVE_GATEWAY", "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """));

        // 4. 重复指派同一目标节点
        assertThrows(DefinitionCompileException.class, () -> compiler.compile("""
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [1],
                      "designations": [
                        { "targetNodeKey": "b", "type": "ASSIGNEE" },
                        { "targetNodeKey": "b", "type": "ASSIGNEE" }
                      ],
                      "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [2], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """));

        // 5. ASSIGNEE 指派目标指向网关
        assertThrows(DefinitionCompileException.class, () -> compiler.compile("""
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [1],
                      "designations": [{ "targetNodeKey": "gw", "type": "ASSIGNEE" }],
                      "edges": [{ "target": "gw" }] },
                    { "key": "gw", "type": "EXCLUSIVE_GATEWAY", "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """));
    }
}
