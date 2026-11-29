/** 模块说明：定义节点聚合状态从持久化层恢复到 Kernel 的边界。 */
package com.workflow.runtime.state;

import java.util.Optional;

/**
 * NodeState 持久化恢复接口。
 *
 * 生产命令不能每次从空状态开始，否则会丢失会签、或签和百分比签核的历史任务。
 * 实现负责读取 node_aggregate 与 task_instance，Kernel 只消费恢复后的内存对象。
 */
public interface NodeStateRepository {

    /** 方法说明：按实例、节点和节点定义 key 恢复完整节点聚合。 */
    Optional<NodeState> find(Long instanceId, Long nodeId, String nodeDefKey);
}
