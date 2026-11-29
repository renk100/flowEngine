/** 模块说明：流程引擎源码文件 ShardFlushOffsetMapper.java。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.ShardFlushOffsetEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/** Per-shard final-consistency checkpoint contract. */
@Mapper
public interface ShardFlushOffsetMapper {
    @Insert("INSERT INTO shard_flush_offset(shard_key, last_flushed_lsn, updated_at) VALUES(#{shardKey}, #{lsn}, NOW()) "
            + "ON DUPLICATE KEY UPDATE last_flushed_lsn=GREATEST(last_flushed_lsn, VALUES(last_flushed_lsn)), updated_at=NOW()")
    /** 方法说明：推进分片最后连续刷盘 LSN，使用 GREATEST 防止旧批次回退检查点。 */
    int advance(@Param("shardKey") int shardKey, @Param("lsn") long lsn);

    /** 方法说明：跨分片 Group Commit 一条 SQL 推进所有已提交分片检查点。 */
    @Insert("<script>INSERT INTO shard_flush_offset(shard_key, last_flushed_lsn, updated_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.shardKey}, #{item.lastFlushedLsn}, NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE "
            + "last_flushed_lsn=GREATEST(last_flushed_lsn, VALUES(last_flushed_lsn)), updated_at=NOW()"
            + "</script>")
    int advanceBatch(@Param("list") List<ShardFlushOffsetEntity> offsets);

    @Select("SELECT last_flushed_lsn FROM shard_flush_offset WHERE shard_key=#{shardKey}")
    /** 方法说明：读取分片最后连续刷盘 LSN，供启动恢复确定 WAL 起点。 */
    Long selectLastFlushedLsn(@Param("shardKey") int shardKey);
}
