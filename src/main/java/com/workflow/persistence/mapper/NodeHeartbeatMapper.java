/** 模块说明：定义节点心跳 Mapper（启动抢占 + 周期续约 + 冲突检测）。 */
package com.workflow.persistence.mapper;

import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;

/**
 * node_heartbeat 表访问层。
 *
 * <p>启动抢占语义：CAS 更新"租约已过期"的心跳行；更新不到再尝试 INSERT。
 * 两者都失败说明同 nodeId 的节点仍存活（30 秒内有心跳）——启动方必须失败退出，
 * 避免两进程同时消费同一分片（重复建任务、WAL 双写）。</p>
 */
@Mapper
public interface NodeHeartbeatMapper {
    /** 方法说明：CAS 抢占：仅当既有心跳已超过租约时才更新（返回 1 表示抢到）。 */
    @Update("UPDATE node_heartbeat SET last_seen=NOW(), node_info=#{nodeInfo} "
            + "WHERE node_id=#{nodeId} AND last_seen < #{staleBefore}")
    int tryAcquire(@Param("nodeId") int nodeId, @Param("nodeInfo") String nodeInfo,
                   @Param("staleBefore") LocalDateTime staleBefore);

    /** 方法说明：首次注册（无既有行时插入；并发下唯一键冲突返回 0）。 */
    @Insert("INSERT IGNORE INTO node_heartbeat(node_id, last_seen, node_info) "
            + "VALUES(#{nodeId}, NOW(), #{nodeInfo})")
    int tryInsert(@Param("nodeId") int nodeId, @Param("nodeInfo") String nodeInfo);

    /** 方法说明：读取节点最近心跳时间（冲突判定/运维观测）。 */
    @Select("SELECT last_seen FROM node_heartbeat WHERE node_id=#{nodeId}")
    LocalDateTime lastSeen(@Param("nodeId") int nodeId);

    /** 方法说明：周期续约（只续自己的节点行）。 */
    @Update("UPDATE node_heartbeat SET last_seen=NOW() WHERE node_id=#{nodeId}")
    int renew(@Param("nodeId") int nodeId);

    /** 方法说明：优雅停机释放心跳——正常关闭后重启无需等待租约过期；
     * 崩溃（未走 close）仍依赖 30 秒租约过期后接管。 */
    @Delete("DELETE FROM node_heartbeat WHERE node_id=#{nodeId}")
    int release(@Param("nodeId") int nodeId);
}