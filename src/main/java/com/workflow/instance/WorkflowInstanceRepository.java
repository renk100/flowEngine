/** 模块说明：定义流程实例控制面的仓库边界。 */
package com.workflow.instance;

import java.util.List;
import java.util.Optional;

/**
 * Repository boundary for workflow instance read/write models.
 *
 * 依赖说明：
 * - Service 依赖该接口，不直接依赖 MyBatis Mapper。
 * - 当前覆盖发起、详情、状态、当前节点和流转记录查询。
 */
public interface WorkflowInstanceRepository {

    /** 方法说明：保存流程实例详情。 */
    void saveInstance(WorkflowInstanceView instance);

    /** 方法说明：保存当前活动节点。 */
    void saveCurrentNode(CurrentNodeView currentNode);

    /** 方法说明：追加流程流转记录。 */
    void appendRecord(WorkflowRecordView record);

    /** 方法说明：按实例 ID 查询实例详情。 */
    Optional<WorkflowInstanceView> findById(Long instanceId);

    /** 方法说明：按业务幂等键查询已创建的流程实例，用于防重复发起。 */
    default Optional<WorkflowInstanceView> findByBusinessKey(String businessKey) {
        return Optional.empty();
    }

    /** 方法说明：按流程定义 ID 查询已启动实例，供运行控台按定义筛选流程。 */
    default List<WorkflowInstanceView> findByProcessDefId(Long processDefId) {
        return List.of();
    }

    /** 方法说明：按父流程实例 ID 查询全部子流程实例，供父子关联查询与执行轨迹追踪。 */
    default List<WorkflowInstanceView> findChildrenByParent(Long parentInstanceId) {
        return List.of();
    }

    /** 方法说明：按实例 ID 查询当前活动节点列表。 */
    List<CurrentNodeView> findCurrentNodes(Long instanceId);

    /** 方法说明：按实例 ID 查询流程流转记录。 */
    List<WorkflowRecordView> findRecords(Long instanceId);

    /** 方法说明：按流程定义聚合最近实例的边流转次数；默认实现供测试替身降级。 */
    default List<DefinitionTrajectoryView.EdgeVisit> findTrajectoryEdges(Long processDefId, int instanceLimit) {
        return List.of();
    }

    /** 方法说明：按流程定义聚合最近实例的轨迹摘要；默认实现供测试替身降级。 */
    default DefinitionTrajectoryView.Summary findTrajectorySummary(Long processDefId, int instanceLimit) {
        return DefinitionTrajectoryView.Summary.empty();
    }
}
