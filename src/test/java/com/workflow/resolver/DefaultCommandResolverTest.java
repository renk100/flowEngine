/** 模块说明：流程引擎源码文件 DefaultCommandResolverTest.java。 */
package com.workflow.resolver;

import com.workflow.TestDoubles;
import com.workflow.api.dto.Command;
import com.workflow.persistence.entity.TaskInstanceEntity;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DefaultCommandResolverTest {

    @Test
    /** 方法说明：验证 `resolvesTaskRouteFromIndexWithoutDatabaseLookup` 场景下的业务结果和边界行为。 */
    void resolvesTaskRouteFromIndexWithoutDatabaseLookup() {
        var index = TestDoubles.routeIndex();
        index.putTaskRoute(101L, new RouteInfo(1L, 10L));
        CountingTaskRouteRepository repository = new CountingTaskRouteRepository(null);
        DefaultCommandResolver resolver = new DefaultCommandResolver(index, repository, command -> true);

        Command command = new Command();
        command.setTaskId(101L);
        ResolveResult result = resolver.resolve(command);

        assertEquals(1L, result.instanceId());
        assertEquals(10L, result.nodeId());
        assertEquals(0, repository.lookups);
    }

    @Test
    /** 方法说明：验证 `fallsBackToDatabaseAndBackfillsIndex` 场景下的业务结果和边界行为。 */
    void fallsBackToDatabaseAndBackfillsIndex() {
        var index = TestDoubles.routeIndex();
        CountingTaskRouteRepository repository = new CountingTaskRouteRepository(entity(1L, 10L));
        DefaultCommandResolver resolver = new DefaultCommandResolver(index, repository, command -> true);

        Command command = new Command();
        command.setTaskId(101L);
        resolver.resolve(command);

        assertEquals(Optional.of(new RouteInfo(1L, 10L)), index.getTaskRoute(101L));
    }

    @Test
    /** 方法说明：验证 `rejectsAmbiguousActiveNodes` 场景下的业务结果和边界行为。 */
    void rejectsAmbiguousActiveNodes() {
        var index = TestDoubles.routeIndex();
        index.putActiveNode(1L, 10L);
        index.putActiveNode(1L, 20L);
        DefaultCommandResolver resolver = new DefaultCommandResolver(index, new CountingTaskRouteRepository(null), command -> true);

        Command command = new Command();
        command.setInstanceId(1L);

        assertThrows(AmbiguousTargetException.class, () -> resolver.resolve(command));
    }

/** 方法说明：验证 `entity` 场景下的业务结果和边界行为。 */
    private static TaskInstanceEntity entity(Long instanceId, Long nodeId) {
        TaskInstanceEntity entity = new TaskInstanceEntity();
        entity.setInstanceId(instanceId);
        entity.setNodeId(nodeId);
        return entity;
    }

    private static class CountingTaskRouteRepository implements TaskRouteRepository {
        private final TaskInstanceEntity route;
        private int lookups;

/** 方法说明：初始化 `CountingTaskRouteRepository`，保存组件运行所需的依赖和初始状态。 */
        private CountingTaskRouteRepository(TaskInstanceEntity route) {
            this.route = route;
        }

        @Override
        /** 方法说明：计数型任务路由仓库桩：查询活动节点行返回空列表。 */
        public java.util.List<com.workflow.persistence.mapper.TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) {
            return java.util.List.of();
        }

        @Override
/** 方法说明：验证 `selectRouteInfoById` 场景下的业务结果和边界行为。 */
public TaskInstanceEntity selectRouteInfoById(Long taskId) {
            lookups++;
            return route;
        }
    }
}
