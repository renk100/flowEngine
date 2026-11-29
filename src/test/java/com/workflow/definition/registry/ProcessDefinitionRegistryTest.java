/** 模块说明：验证流程定义注册中心的功能。 */
package com.workflow.definition.registry;

import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.runtime.node.NodeDefinitionProvider;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessDefinitionRegistryTest {

    private static final String JSON_DSL = """
            {
              "processDefId": 200,
              "version": 1,
              "startNodeKey": "leaderApprove",
              "nodes": [
                {
                  "key": "leaderApprove",
                  "type": "APPROVAL",
                  "strategy": "COUNTERSIGN",
                  "edges":[{"target":"financeApprove"},{"target":"end","trigger":"REJECT"}]
                },
                {
                  "key": "financeApprove",
                  "type": "APPROVAL",
                  "strategy": "PERCENTAGE",
                  "percentageThreshold": 0.66,
                  "edges":[{"target":"end"}]
                },
                {
                  "key": "end",
                  "type": "END",
                  "edges":[]
                }
              ]
            }
            """;

    @Test
    /** 方法说明：验证注册中心注册 JSON 定义并解析起始节点 key。 */
    void registersJsonDefinitionAndResolvesStartNodeKey() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        CompiledDefinition compiled = registry.registerJson(JSON_DSL);

        assertEquals(200L, compiled.graph().processDefId());
        assertEquals("leaderApprove", registry.getStartNodeKey(200L, 1));
    }

    @Test
    /** 方法说明：验证注册中心为已注册定义提供 NodeDefinitionProvider。 */
    void providesNodeDefinitionProviderForRegisteredDefinition() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson(JSON_DSL);

        NodeDefinitionProvider provider = registry.getNodeDefinitionProvider(200L, 1);
        assertNotNull(provider.resolve("leaderApprove"));
        assertEquals("leaderApprove", provider.resolve("leaderApprove").nodeDefKey());
        assertEquals(NodeType.APPROVAL, provider.resolve("leaderApprove").nodeType());
    }

    @Test
    /** 方法说明：请求不存在的定义版本时必须返回空，不能回退到其他版本。 */
    void doesNotFallbackToAnotherDefinitionVersion() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson(JSON_DSL);

        assertTrue(registry.find(200L, 99).isEmpty());
    }
}
