/** 模块说明：定义 Join 半汇聚状态表的 MyBatis Mapper 契约。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.JoinArrivalEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/**
 * Join 半汇聚状态表 Mapper。
 *
 * 依赖说明：
 * - batchInsertIgnore 批量写入到达事件，重复回放幂等。
 * - batchDeleteByInstanceAndJoin 批量清理已汇聚的 Join。
 * - selectAll 供启动恢复编排重建 Kernel 半汇聚状态。
 */
@Mapper
public interface JoinArrivalMapper {

    /** 方法说明：批量插入 Join 到达记录，重复到达忽略（恢复回放幂等）。 */
    @Insert("<script>"
            + "INSERT IGNORE INTO join_arrival(instance_id, join_node_key, token_id, arrived_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.instanceId}, #{item.joinNodeKey}, #{item.tokenId}, NOW())"
            + "</foreach>"
            + "</script>")
    int batchInsertIgnore(@Param("list") List<JoinArrivalEntity> entities);

    /** 方法说明：批量删除指定实例和 Join 节点的半汇聚记录。 */
    @Delete("<script>DELETE FROM join_arrival WHERE instance_id=#{instanceId} AND join_node_key=#{joinNodeKey} "
            + "AND token_id IN "
            + "<foreach collection='tokenIds' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + "</script>")
    int batchDeleteByInstanceAndJoin(@Param("instanceId") Long instanceId,
                                     @Param("joinNodeKey") String joinNodeKey,
                                     @Param("tokenIds") List<Long> tokenIds);

    /** 方法说明：按主键点查单条未收敛 Join 到达记录是否存在（用于撤回校验在内存缺失时的持久化兜底）。 */
    @Select("SELECT COUNT(1) FROM join_arrival WHERE instance_id=#{instanceId} AND join_node_key=#{joinNodeKey} AND token_id=#{tokenId}")
    int countArrival(@Param("instanceId") Long instanceId,
                     @Param("joinNodeKey") String joinNodeKey,
                     @Param("tokenId") Long tokenId);

    /** 方法说明：查询全部 Join 半汇聚记录，供恢复编排重建 Kernel 状态。 */
    @Select("SELECT instance_id, join_node_key, token_id, arrived_at FROM join_arrival ORDER BY instance_id ASC")
    List<JoinArrivalEntity> selectAll();
}