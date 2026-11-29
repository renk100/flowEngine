/** 模块说明：定义流程定义轨迹聚合的节点间流转计数行。 */
package com.workflow.persistence.entity;

/**
 * node_transition_log 按流程定义聚合后的一行边统计。
 */
public class TrajectoryEdgeCountEntity {
    private String fromNodeDefKey;
    private String toNodeDefKey;
    private long traversalCount;

    /** 方法说明：创建空的轨迹边统计行。 */
    public TrajectoryEdgeCountEntity() {
    }

    /** 方法说明：读取来源节点 key；启动记录可能为空。 */
    public String getFromNodeDefKey() { return fromNodeDefKey; }
    /** 方法说明：写入来源节点 key。 */
    public void setFromNodeDefKey(String fromNodeDefKey) { this.fromNodeDefKey = fromNodeDefKey; }
    /** 方法说明：读取目标节点 key。 */
    public String getToNodeDefKey() { return toNodeDefKey; }
    /** 方法说明：写入目标节点 key。 */
    public void setToNodeDefKey(String toNodeDefKey) { this.toNodeDefKey = toNodeDefKey; }
    /** 方法说明：读取该路径累计流转次数。 */
    public long getTraversalCount() { return traversalCount; }
    /** 方法说明：写入该路径累计流转次数。 */
    public void setTraversalCount(long traversalCount) { this.traversalCount = traversalCount; }
}
