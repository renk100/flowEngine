/** 模块说明：定义退回路由状态表（return_route_state）的 MyBatis Mapper 契约。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.ReturnRouteStateEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/** 退回路由状态表 Mapper：维护直送栈与退回开始节点等待态。 */
@Mapper
public interface ReturnRouteStateMapper {

    /** 方法说明：跨 ChangeSet 批量幂等插入退回路由记录。 */
    @Insert("<script>"
            + "INSERT INTO return_route_state(id, instance_id, token_id, return_from_node_key, return_to_node_key, "
            + "return_mode, assignee_mode, status, trigger_lsn, created_at, consumed_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.tokenId}, #{item.returnFromNodeKey}, #{item.returnToNodeKey}, "
            + "#{item.returnMode}, #{item.assigneeMode}, #{item.status}, #{item.triggerLsn}, #{item.createdAt}, #{item.consumedAt})"
            + "</foreach> ON DUPLICATE KEY UPDATE id = id"
            + "</script>")
    int batchInsert(@Param("list") List<ReturnRouteStateEntity> list);

    /** 方法说明：更新指定退回记录的状态（CONSUMED / CANCELED）。 */
    @Update("UPDATE return_route_state SET status=#{status}, consumed_at=#{consumedAt} WHERE id=#{id}")
    int updateStatus(@Param("id") Long id,
                     @Param("status") String status,
                     @Param("consumedAt") LocalDateTime consumedAt);

    /** 方法说明：取消指定实例与 Token 上全部仍处于 ACTIVE 状态的退回路由记录（顺序退回或终止时调用）。 */
    @Update("UPDATE return_route_state SET status='CANCELED', consumed_at=#{consumedAt} "
            + "WHERE instance_id=#{instanceId} AND token_id=#{tokenId} AND status='ACTIVE'")
    int cancelActiveByToken(@Param("instanceId") Long instanceId,
                            @Param("tokenId") Long tokenId,
                            @Param("consumedAt") LocalDateTime consumedAt);

    /** 方法说明：查询指定实例所有 ACTIVE 退回路由记录（按 LSN/ID 升序，末尾为栈顶最新）。 */
    @Select("SELECT id, instance_id AS instanceId, token_id AS tokenId, "
            + "return_from_node_key AS returnFromNodeKey, return_to_node_key AS returnToNodeKey, "
            + "return_mode AS returnMode, assignee_mode AS assigneeMode, status, "
            + "trigger_lsn AS triggerLsn, created_at AS createdAt, consumed_at AS consumedAt "
            + "FROM return_route_state WHERE instance_id=#{instanceId} AND status='ACTIVE' "
            + "ORDER BY trigger_lsn ASC, id ASC")
    List<ReturnRouteStateEntity> selectActiveByInstanceId(@Param("instanceId") Long instanceId);
}
