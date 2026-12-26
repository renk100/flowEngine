/** 模块说明：用户端任务已读/未读状态 Mapper（直接写库不进 WAL，按租户+用户+任务隔离）。 */
package com.workflow.persistence.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 任务已读状态表 {@code task_read_state} 的 MyBatis Mapper。
 *
 * <p>委托双发时原审批人与代理人的任务 ID 或用户 ID 各自独立记录，互不覆盖。
 * 所有 SQL 均显式携带 {@code tenant_id} 隔离条件。</p>
 */
@Mapper
public interface TaskReadStateMapper {

    /** 单条任务已读状态行。 */
    record TaskReadRow(Long taskId, LocalDateTime readAt) {
    }

    /** 方法说明：幂等标记单条任务为已读，已读时保持首次 read_at 不变。 */
    @Insert("INSERT INTO task_read_state(tenant_id, user_id, task_id, read_at) "
            + "VALUES(#{tenantId}, #{userId}, #{taskId}, NOW(3)) "
            + "ON DUPLICATE KEY UPDATE read_at = read_at")
    int markRead(@Param("tenantId") String tenantId,
                 @Param("userId") Long userId,
                 @Param("taskId") Long taskId);

    /** 方法说明：批量幂等标记多条任务为已读（单条多值 INSERT）。 */
    @Insert("<script>"
            + "INSERT INTO task_read_state(tenant_id, user_id, task_id, read_at) VALUES "
            + "<foreach collection='taskIds' item='tid' separator=','>"
            + "(#{tenantId}, #{userId}, #{tid}, NOW(3))"
            + "</foreach> "
            + "ON DUPLICATE KEY UPDATE read_at = read_at"
            + "</script>")
    int batchMarkRead(@Param("tenantId") String tenantId,
                      @Param("userId") Long userId,
                      @Param("taskIds") List<Long> taskIds);

    /** 方法说明：批量查询当前用户在指定任务集合中的已读记录。 */
    @Select("<script>"
            + "SELECT task_id AS taskId, read_at AS readAt "
            + "FROM task_read_state "
            + "WHERE tenant_id = #{tenantId} AND user_id = #{userId} AND task_id IN "
            + "<foreach collection='taskIds' item='tid' open='(' separator=',' close=')'>#{tid}</foreach>"
            + "</script>")
    List<TaskReadRow> selectReadStates(@Param("tenantId") String tenantId,
                                       @Param("userId") Long userId,
                                       @Param("taskIds") List<Long> taskIds);

    /** 方法说明：按租户与用户精确统计当前已读的本人待办任务数（STRAIGHT_JOIN 固定以小表 task_read_state 驱动主键点查 task_instance）。 */
    @Select("SELECT COUNT(*) FROM task_read_state r "
            + "STRAIGHT_JOIN task_instance t ON t.id = r.task_id "
            + "WHERE r.tenant_id = #{tenantId} AND r.user_id = #{userId} "
            + "AND t.tenant_id = #{tenantId} AND t.assignee_id = #{userId} AND t.status = 0")
    long countReadPendingByUser(@Param("tenantId") String tenantId,
                                @Param("userId") Long userId);
}
