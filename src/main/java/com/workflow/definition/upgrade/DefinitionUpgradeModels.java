/** 模块说明：流程定义版本差异报告与在途实例升级任务 DTO。 */
package com.workflow.definition.upgrade;

import java.time.LocalDateTime;
import java.util.List;

/** 集中定义 B5 版本对比、dry-run 预检与在途实例升级任务契约。 */
public final class DefinitionUpgradeModels {
    private DefinitionUpgradeModels() {
    }

    /** 版本差异报告：供设计器/管理台评估影响面与自动回填来源。 */
    public record DefinitionDiffReport(
            String keyName,
            Long sourceDefId,
            int sourceVersion,
            Long targetDefId,
            int targetVersion,
            List<String> addedVariablePaths,
            List<String> removedVariablePaths,
            List<String> addedRootVariables,
            List<String> addedNodes,
            List<String> removedNodes,
            List<String> typeChangedNodes,
            List<String> strategyChangedNodes,
            List<String> joinChangedNodes,
            boolean formBindingChanged,
            String sourceFormKey,
            Integer sourceFormVersion,
            String targetFormKey,
            Integer targetFormVersion,
            List<String> breakingWarnings) {
    }

    /** 批量升级请求。 */
    public record UpgradeInstancesRequest(
            Long sourceDefId,
            List<Long> instanceIds,
            boolean dryRun,
            String jobKey) {
    }

    /** 单个实例的预检或迁移结果。 */
    public record InstanceUpgradeItemResult(
            Long instanceId,
            String status,
            String reason,
            List<String> backfilledVariables,
            List<String> pendingBackfillVariables) {
    }

    /** 升级任务持久化视图。 */
    public record UpgradeJobView(
            Long jobId,
            String jobKey,
            Long sourceDefId,
            int sourceVersion,
            Long targetDefId,
            int targetVersion,
            boolean dryRun,
            String status,
            int totalCount,
            int succeededCount,
            int failedCount,
            int incompatibleCount,
            List<InstanceUpgradeItemResult> results,
            LocalDateTime createdAt,
            LocalDateTime finishedAt) {
    }
}
