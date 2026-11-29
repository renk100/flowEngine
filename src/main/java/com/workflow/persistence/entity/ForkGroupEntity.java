/** 模块说明：定义网关 fork 组汇聚配额的持久化实体。 */
package com.workflow.persistence.entity;

import com.workflow.changeset.ForkGroupChange;

/**
 * MyBatis entity mapped to fork_group_state.
 *
 * <p>只映射恢复和落库必需的四个字段；created_at/updated_at 由数据库维护，
 * 避免热路径多写两列，也避免实体承担时间语义。</p>
 */
public class ForkGroupEntity {
    private Long forkTokenId;
    private Long instanceId;
    private Integer expectedCount;
    private Integer droppedCount;

    /** 方法说明：从 ChangeSet 变更构造实体，字段一一对应。 */
    public static ForkGroupEntity from(ForkGroupChange change) {
        ForkGroupEntity entity = new ForkGroupEntity();
        entity.setForkTokenId(change.forkTokenId());
        entity.setInstanceId(change.instanceId());
        entity.setExpectedCount(change.expectedCount());
        entity.setDroppedCount(change.droppedCount());
        return entity;
    }

    /** 方法说明：读取 fork 父 Token ID。 */
    public Long getForkTokenId() { return forkTokenId; }
    /** 方法说明：设置 fork 父 Token ID。 */
    public void setForkTokenId(Long forkTokenId) { this.forkTokenId = forkTokenId; }
    /** 方法说明：读取所属实例 ID。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：设置所属实例 ID。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    /** 方法说明：读取 fork 时实际分支数。 */
    public Integer getExpectedCount() { return expectedCount; }
    /** 方法说明：设置 fork 时实际分支数。 */
    public void setExpectedCount(Integer expectedCount) { this.expectedCount = expectedCount; }
    /** 方法说明：读取已剔除分支数。 */
    public Integer getDroppedCount() { return droppedCount; }
    /** 方法说明：设置已剔除分支数。 */
    public void setDroppedCount(Integer droppedCount) { this.droppedCount = droppedCount; }
}
