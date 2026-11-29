/** 模块说明：流程引擎源码文件 DeadLetterMapper.java。 */
package com.workflow.persistence.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/** Dead-letter persistence contract. */
@Mapper
public interface DeadLetterMapper {
    /** 方法说明：记录无法落库的 WAL 变更，供人工处理和实例告警。
     * id 使用 pending_change_id（WAL LSN）作为确定性主键（幂等，重放不重复产生死信），
     * 避免 AUTO_INCREMENT 自增锁；重复写同一 LSN 时覆盖为最新错误详情。 */
    @Insert("INSERT INTO dead_letter(id, pending_change_id, instance_id, error_detail, status, created_at) "
            + "VALUES(#{pendingChangeId}, #{pendingChangeId}, #{instanceId}, #{errorDetail}, 0, NOW()) "
            + "ON DUPLICATE KEY UPDATE error_detail=VALUES(error_detail), status=0")
    int insert(@Param("pendingChangeId") Long pendingChangeId,
               @Param("instanceId") Long instanceId,
               @Param("errorDetail") String errorDetail);
}
