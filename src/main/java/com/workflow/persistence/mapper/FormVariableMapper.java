/** 模块说明：定义流程变量表的 MyBatis Mapper 契约，支持批量 upsert。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.FormVariableEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/**
 * 流程变量 Mapper，支持单条 upsert、批量 upsert 和撤回回滚删除。
 */
@Mapper
public interface FormVariableMapper {

    /** 方法说明：撤回回滚新增变量（原值为空）时删除对应变量键。 */
    @Delete("DELETE FROM form_variable WHERE instance_id=#{instanceId} AND var_key=#{varKey}")
    int deleteByInstanceAndKey(@Param("instanceId") Long instanceId, @Param("varKey") String varKey);

    /** 方法说明：单条 upsert 流程变量，仅当版本匹配时覆盖（expectedVersion 为空表示无条件覆盖）。 */
    @Insert("INSERT INTO form_variable(instance_id, var_key, var_value, version, updated_at) "
            + "VALUES(#{instanceId}, #{varKey}, #{varValue}, #{version}, NOW()) "
            + "ON DUPLICATE KEY UPDATE "
            + "var_value=IF(#{expectedVersion} IS NULL OR version=#{expectedVersion}, VALUES(var_value), var_value), "
            + "version=IF(#{expectedVersion} IS NULL OR version=#{expectedVersion}, version+1, version), updated_at=NOW()")
    int upsert(FormVariableEntity entity);

    /** 方法说明：批量 upsert 流程变量，一条 SQL 写入多条；同一实例命令按分片串行，直接覆盖旧值并递增版本。 */
    @Insert("<script>"
            + "INSERT INTO form_variable(instance_id, var_key, var_value, version, updated_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.instanceId}, #{item.varKey}, #{item.varValue}, #{item.version}, NOW())"
            + "</foreach>"
            + " ON DUPLICATE KEY UPDATE "
            + "var_value=VALUES(var_value), version=version+1, updated_at=NOW()"
            + "</script>")
    int batchUpsert(@Param("list") List<FormVariableEntity> entities);

    /** 方法说明：读取实例全部持久化表单变量；审批改量落库后条件路由据此构建变量帧基线。 */
    @Select("SELECT instance_id, var_key, var_value, version, updated_at "
            + "FROM form_variable WHERE instance_id=#{instanceId}")
    List<FormVariableEntity> selectByInstanceId(@Param("instanceId") Long instanceId);
}
