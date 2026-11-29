/** 模块说明：流程引擎源码文件 InstanceFlagMapper.java。 */
package com.workflow.persistence.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/** Instance incident flag contract used by dead-letter handling. */
@Mapper
public interface InstanceFlagMapper {
    @Insert("INSERT INTO instance_flag(instance_id, has_pending_error, error_summary, updated_at) "
            + "VALUES(#{instanceId}, 1, #{summary}, NOW()) "
            + "ON DUPLICATE KEY UPDATE has_pending_error=1, error_summary=#{summary}, updated_at=NOW()")
    /** 方法说明：标记实例存在待处理持久化错误，阻止业务侧误判流程状态。 */
    int markPendingError(@Param("instanceId") Long instanceId, @Param("summary") String summary);
}
