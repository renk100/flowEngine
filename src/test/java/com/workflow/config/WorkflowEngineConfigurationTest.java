/** 模块说明：验证 WorkflowEngineConfiguration 暴露下一代 Workflow Kernel 默认装配。 */
package com.workflow.config;

import com.workflow.TestDoubles;
import com.workflow.infra.id.SnowflakeGenerator;
import com.workflow.runtime.cache.ExecutionTokenCache;
import com.workflow.runtime.token.ExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.applier.PlannedActionApplier;
import com.workflow.runtime.kernel.WorkflowKernel;
import com.workflow.runtime.node.NodeDefinitionProvider;
import com.workflow.runtime.node.NodeExecutor;
import com.workflow.runtime.planner.Planner;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorkflowEngineConfigurationTest {

    @Test
    /** 方法说明：验证配置类能装配 Workflow Kernel、Node Executor、Token Manager 和 L1 Cache。 */
    void createsWorkflowKernelArchitectureBeans() {
        WorkflowEngineConfiguration configuration = new WorkflowEngineConfiguration();

        SnowflakeGenerator snowflakeGenerator = configuration.snowflakeGenerator();
        Planner planner = configuration.approvalPlanner();
        PlannedActionApplier applier = configuration.defaultPlannedActionApplier();
        NodeDefinitionProvider provider = configuration.nodeDefinitionProvider(
                configuration.processDefinitionRegistry(
                        TestDoubles.processDefinitionRepository(), configuration.jsonDefinitionCompiler()));
        NodeExecutor approvalNodeExecutor = configuration.approvalNodeExecutor(planner, applier, provider, snowflakeGenerator);
        NodeExecutor startNodeExecutor = configuration.startNodeExecutor(provider);
        NodeExecutor endNodeExecutor = configuration.endNodeExecutor();
        NodeExecutor nodeExecutor = configuration.definitionScopedNodeExecutorRouter(
                (com.workflow.runtime.node.ApprovalNodeExecutor) approvalNodeExecutor,
                (com.workflow.runtime.node.StartNodeExecutor) startNodeExecutor,
                (com.workflow.runtime.node.EndNodeExecutor) endNodeExecutor);
        ExecutionTokenManager executionTokenManager = configuration.executionTokenManager(snowflakeGenerator, 0);
        WorkflowKernel kernel = configuration.workflowKernel(
                (com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter) nodeExecutor,
                executionTokenManager);
        ExecutionTokenRepository repository = TestDoubles.executionTokenRepository();
        ExecutionTokenCache cache = configuration.executionTokenCache();

        assertNotNull(kernel);
        assertNotNull(nodeExecutor);
        assertNotNull(executionTokenManager.startRoot("start"));
        assertNotNull(repository);
        assertNotNull(cache);
        assertThrows(IllegalArgumentException.class, () -> provider.resolve("missing"));
    }
}
