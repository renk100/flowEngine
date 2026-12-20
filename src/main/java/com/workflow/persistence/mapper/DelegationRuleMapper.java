/** 模块说明：委托规则的受租户约束 MyBatis SQL。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.DelegationRuleEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

/** 每条读取与写入均带 tenant_id，禁止调用方执行跨租户更新。 */
@Mapper
public interface DelegationRuleMapper {
    @Select("SELECT id, tenant_id AS tenantId, principal_user_id AS principalUserId, delegate_user_id AS delegateUserId, "
            + "process_def_id AS processDefId, actions, enabled, valid_from AS validFrom, valid_to AS validTo "
            + "FROM delegation_rule WHERE tenant_id=#{tenantId} AND delegate_user_id=#{delegateUserId} "
            + "AND enabled=1 AND valid_from<=#{now} AND (valid_to IS NULL OR valid_to>=#{now})")
    List<DelegationRuleEntity> selectActiveByDelegate(@Param("tenantId") String tenantId,
                                                       @Param("delegateUserId") long delegateUserId,
                                                       @Param("now") LocalDateTime now);

    @Select("SELECT id, tenant_id AS tenantId, principal_user_id AS principalUserId, delegate_user_id AS delegateUserId, "
            + "process_def_id AS processDefId, actions, enabled, valid_from AS validFrom, valid_to AS validTo "
            + "FROM delegation_rule WHERE tenant_id=#{tenantId} AND id=#{id}")
    Optional<DelegationRuleEntity> selectById(@Param("tenantId") String tenantId, @Param("id") long id);

    @Insert("INSERT INTO delegation_rule(id, tenant_id, principal_user_id, delegate_user_id, process_def_id, actions, "
            + "enabled, valid_from, valid_to) VALUES(#{id}, #{tenantId}, #{principalUserId}, #{delegateUserId}, "
            + "#{processDefId}, #{actions}, #{enabled}, #{validFrom}, #{validTo})")
    int insert(DelegationRuleEntity entity);

    @Update("UPDATE delegation_rule SET enabled=0 WHERE tenant_id=#{tenantId} AND id=#{id} AND enabled=1")
    int disable(@Param("tenantId") String tenantId, @Param("id") long id);
}
