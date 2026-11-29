/** 模块说明：流程引擎源码文件 TaskRouteRepository.java。 */
package com.workflow.resolver;

import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.TaskInstanceMapper;

import java.util.List;

/**
 * Durable fallback lookup for taskId route resolution.
 */
public interface TaskRouteRepository {
    /** 方法说明：查询 `selectRouteInfoById` 所需的运行时数据，并返回调用方继续处理。 */
    TaskInstanceEntity selectRouteInfoById(Long taskId);

    /** 方法说明：查询实例仍活跃的 Token（Token 所在节点），供实例级命令（如撤回）路由。 */
    List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId);
}
