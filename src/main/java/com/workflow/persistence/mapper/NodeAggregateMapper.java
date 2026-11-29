/** 模块说明：流程引擎源码文件 NodeAggregateMapper.java。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.NodeAggregateEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * High-frequency node aggregate mapper.
 */
@Mapper
public interface NodeAggregateMapper {
    @Select("SELECT * FROM node_aggregate WHERE id=#{nodeId}")
    /** 方法说明：定义 `selectById` 的数据库访问契约，供运行时读写流程数据。 */
    NodeAggregateEntity selectById(@Param("nodeId") Long nodeId);

    @Select("SELECT * FROM node_aggregate WHERE instance_id=#{instanceId} AND node_def_key=#{nodeDefKey} ORDER BY created_at DESC LIMIT 1")
    /** 方法说明：定义 `selectLatestByKey` 的数据库访问契约，供运行时读写流程数据。 */
    NodeAggregateEntity selectLatestByKey(@Param("instanceId") Long instanceId, @Param("nodeDefKey") String nodeDefKey);

    @Update("UPDATE node_aggregate SET status=#{status}, version=version+1, last_applied_lsn=#{lsn}, terminated_at=#{terminatedAt} WHERE id=#{id} AND version=#{expectedVersion}")
    /** 方法说明：定义 `updateStatusIfVersionMatch` 的数据库访问契约，供运行时读写流程数据。 */
    int updateStatusIfVersionMatch(@Param("id") Long id, @Param("status") Integer status,
                                   @Param("lsn") Long lsn, @Param("terminatedAt") LocalDateTime terminatedAt,
                                   @Param("expectedVersion") Long expectedVersion);

    @Insert("INSERT INTO node_aggregate(id, instance_id, node_def_key, sign_strategy, expected_count, status, version, last_applied_lsn, terminated_at, created_at) "
            + "VALUES(#{id}, #{instanceId}, #{nodeDefKey}, 'UNKNOWN', 1, #{status}, #{expectedVersion}+1, #{lsn}, #{terminatedAt}, NOW())")
    /** 方法说明：定义 `insertStatus` 的数据库访问契约，节点聚合行不存在时首次插入。版本取预期版本+1，与乐观锁更新语义一致。 */
    int insertStatus(@Param("id") Long id, @Param("instanceId") Long instanceId,
                     @Param("nodeDefKey") String nodeDefKey, @Param("status") Integer status,
                     @Param("lsn") Long lsn, @Param("terminatedAt") LocalDateTime terminatedAt,
                     @Param("expectedVersion") Long expectedVersion);

    @Insert("<script>INSERT IGNORE INTO node_aggregate(id, instance_id, node_def_key, sign_strategy, expected_count, status, version, last_applied_lsn, terminated_at, created_at) VALUES "
            + "<foreach collection='items' item='it' separator=','>"
            + "(#{it.nodeId}, #{it.instanceId}, #{it.nodeDefKey}, 'UNKNOWN', 1, #{it.status}, #{it.expectedVersion}, #{it.lsn}, #{it.terminatedAt}, NOW())"
            + "</foreach></script>")
    /** 方法说明：批量 INSERT IGNORE 节点终态行（版本取预期版本，随后的批量乐观锁 UPDATE 命中后 +1，
     * 最终版本与逐条路径一致：insertStatus 以 expectedVersion+1 插入即终态）。已存在行忽略（幂等，重放安全）。 */
    int batchInsertStatusIgnore(@Param("items") List<?> items);

    @Update("<script>UPDATE node_aggregate SET "
            + "status = CASE id "
            + "<foreach collection='items' item='it'>WHEN #{it.nodeId} THEN #{it.status}</foreach>"
            + " ELSE status END, "
            + "version = version + 1, "
            + "last_applied_lsn = CASE id "
            + "<foreach collection='items' item='it'>WHEN #{it.nodeId} THEN #{it.lsn}</foreach>"
            + " ELSE last_applied_lsn END, "
            + "terminated_at = CASE id "
            + "<foreach collection='items' item='it'>WHEN #{it.nodeId} THEN #{it.terminatedAt}</foreach>"
            + " ELSE terminated_at END "
            + "WHERE id IN "
            + "<foreach collection='items' item='it' open='(' separator=',' close=')'>#{it.nodeId}</foreach>"
            + " AND ("
            + "<foreach collection='items' item='it' separator=' OR '>"
            + "(id = #{it.nodeId} AND version = #{it.expectedVersion})"
            + "</foreach>"
            + ")</script>")
    /** 方法说明：批量 CASE WHEN 乐观锁更新节点终态，返回命中行数；版本不匹配行不计入。 */
    int batchUpdateStatusesIfVersionMatch(@Param("items") List<?> items);
}
