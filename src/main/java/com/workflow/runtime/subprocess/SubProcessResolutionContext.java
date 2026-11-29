/** 模块说明：定义子流程目标解析 SPI 的调用上下文。 */
package com.workflow.runtime.subprocess;

import java.util.Map;
import java.util.List;


/**
 * 子流程目标解析上下文：父流程到达子流程节点时，按当前变量帧与节点配置解析目标流程 key。
 *
 * 概念说明：SubProcessNodeExecutor 保持纯净（不访问 Bean / 数据库），解析动作由
 * SubProcessCoordinator 在父流程 ChangeSet 持久化之前执行，保证解析结果与
 * 父流程等待状态同批落库。
 */
public record SubProcessResolutionContext(
        Long parentInstanceId,
        String parentNodeDefKey,
        Map<String, Object> variables,
        List<String> configuredKeys,
        Long parentProcessDefId,
        int parentDefinitionVersion) {

    /** 方法说明：返回当前变量帧中指定变量的值，不存在时返回 null。 */
    public Object variable(String name) {
        return variables == null ? null : variables.get(name);
    }
}