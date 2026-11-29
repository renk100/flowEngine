/** 模块说明：运行控台使用的任务查询视图。 */
package com.workflow.api.dto;

import java.time.LocalDateTime;

/** 对外隐藏 MyBatis Entity，只暴露任务操作所需字段。 */
public record TaskView(
        Long id,
        Long instanceId,
        Long nodeId,
        String nodeDefKey,
        /** 流程设计图中配置的节点名称（定义 JSON 的 nodes[].name）；定义不可用时为 null，前端退化显示 key。 */
        String nodeName,
        Long assigneeId,
        Integer status,
        Long version,
        LocalDateTime createdAt,
        LocalDateTime finishedAt,
        /** 任务所属流程定义 ID。 */
        Long processDefId,
        /** 任务所属流程定义 Key。 */
        String processDefKey,
        /** 任务所属流程定义名称。 */
        String processDefName,
        /** 任务所属实例绑定的流程定义版本号。 */
        Integer definitionVersion) {

    /** 兼容旧构造函数（无节点名称与流程定义元数据）。 */
    public TaskView(Long id, Long instanceId, Long nodeId, String nodeDefKey, Long assigneeId,
                    Integer status, Long version, LocalDateTime createdAt, LocalDateTime finishedAt) {
        this(id, instanceId, nodeId, nodeDefKey, null, assigneeId, status, version, createdAt, finishedAt,
                null, null, null, null);
    }

    /** 兼容旧构造函数（有节点名称、无流程定义元数据）。 */
    public TaskView(Long id, Long instanceId, Long nodeId, String nodeDefKey, String nodeName, Long assigneeId,
                    Integer status, Long version, LocalDateTime createdAt, LocalDateTime finishedAt) {
        this(id, instanceId, nodeId, nodeDefKey, nodeName, assigneeId, status, version, createdAt, finishedAt,
                null, null, null, null);
    }
}
