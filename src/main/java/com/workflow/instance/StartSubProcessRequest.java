/** 模块说明：定义子流程实例发起的服务层请求，携带父流程回调定位信息。 */
package com.workflow.instance;

import java.util.Map;

/**
 * 子流程实例发起请求：在普通发起参数之外，携带父流程实例 ID、父流程子流程节点聚合 ID
 * （parentActivityId）与嵌套深度，用于完成后回调定位和深度限制。
 *
 * 概念说明：instanceId 由 SubProcessCoordinator 预先生成（写入父流程等待关系后原子启动），
 * 保证"父流程挂起 + 子流程关系"与"子流程实例创建"之间无孤儿窗口。
 */
public record StartSubProcessRequest(
        Long instanceId,
        Long processDefId,
        int definitionVersion,
        Long startedBy,
        Map<String, Object> variables,
        Long parentInstanceId,
        Long parentTokenId,
        Long parentActivityId,
        String parentNodeDefKey,
        int subProcessDepth) {

    /** 方法说明：校验子流程发起参数，变量帧复制为不可变 Map。 */
    public StartSubProcessRequest {
        if (instanceId == null || instanceId <= 0) {
            throw new IllegalArgumentException("sub process instanceId must be positive");
        }
        if (parentInstanceId == null || parentInstanceId <= 0) {
            throw new IllegalArgumentException("parentInstanceId is required");
        }
        if (parentActivityId == null || parentActivityId <= 0) {
            throw new IllegalArgumentException("parentActivityId is required");
        }
        variables = Map.copyOf(variables == null ? Map.of() : variables);
    }
}