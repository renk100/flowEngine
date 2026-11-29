/** 模块说明：流程引擎源码文件 MyBatisTaskRouteRepository.java。 */
package com.workflow.resolver;

import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.TaskInstanceMapper;

import java.util.List;

/**
 * MyBatis-backed route lookup adapter.
 */
public class MyBatisTaskRouteRepository implements TaskRouteRepository {
    private final TaskInstanceMapper mapper;

/** 方法说明：初始化 `MyBatisTaskRouteRepository`，保存组件运行所需的依赖和初始状态。 */
    public MyBatisTaskRouteRepository(TaskInstanceMapper mapper) {
        this.mapper = mapper;
    }

    @Override
/** 方法说明：查询 `selectRouteInfoById` 所需的运行时数据，并返回调用方继续处理。 */
public TaskInstanceEntity selectRouteInfoById(Long taskId) {
        return mapper.selectRouteInfoById(taskId);
    }

    @Override
    /** 方法说明：查询实例仍活跃的 Token（Token 所在节点）。 */
    public List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) {
        return mapper.selectActiveNodeRows(instanceId);
    }
}
