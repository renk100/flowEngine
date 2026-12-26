/** 模块说明：表单定义 MyBatis Mapper（显式 @Mapper + 租户隔离）。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.FormDefinitionEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/** 表单定义表 {@code form_definition} 的持久化 Mapper。 */
@Mapper
public interface FormDefinitionMapper {

    /** 方法说明：插入新表单定义版本（草稿或发布）。 */
    @Insert("INSERT INTO form_definition(id, tenant_id, form_key, name, version, status, schema_json, description, created_by, created_at, updated_at) "
            + "VALUES(#{id}, #{tenantId}, #{formKey}, #{name}, #{version}, #{status}, #{schemaJson}, #{description}, #{createdBy}, NOW(3), NOW(3))")
    int insert(FormDefinitionEntity entity);

    /** 方法说明：仅允许更新草稿态（status=0）表单，防止篡改已发布版本。 */
    @Update("UPDATE form_definition SET name = #{name}, schema_json = #{schemaJson}, description = #{description}, updated_at = NOW(3) "
            + "WHERE id = #{id} AND tenant_id = #{tenantId} AND status = 0")
    int updateDraft(FormDefinitionEntity entity);

    /** 方法说明：更新表单定义状态（0=草稿, 1=已发布, 2=归档）。 */
    @Update("UPDATE form_definition SET status = #{status}, updated_at = NOW(3) "
            + "WHERE id = #{id} AND tenant_id = #{tenantId} AND status != 2")
    int updateStatus(@Param("tenantId") String tenantId, @Param("id") Long id, @Param("status") int status);

    /** 方法说明：按主键与租户查询表单定义。 */
    @Select("SELECT id, tenant_id AS tenantId, form_key AS formKey, name, version, status, schema_json AS schemaJson, "
            + "description, created_by AS createdBy, created_at AS createdAt, updated_at AS updatedAt "
            + "FROM form_definition WHERE id = #{id} AND tenant_id = #{tenantId}")
    FormDefinitionEntity selectById(@Param("tenantId") String tenantId, @Param("id") Long id);

    /** 方法说明：按表单 key 与版本号精确查询。 */
    @Select("SELECT id, tenant_id AS tenantId, form_key AS formKey, name, version, status, schema_json AS schemaJson, "
            + "description, created_by AS createdBy, created_at AS createdAt, updated_at AS updatedAt "
            + "FROM form_definition WHERE tenant_id = #{tenantId} AND form_key = #{formKey} AND version = #{version}")
    FormDefinitionEntity selectByKeyAndVersion(@Param("tenantId") String tenantId,
                                               @Param("formKey") String formKey,
                                               @Param("version") int version);

    /** 方法说明：按表单 key 查询最新已发布版本。 */
    @Select("SELECT id, tenant_id AS tenantId, form_key AS formKey, name, version, status, schema_json AS schemaJson, "
            + "description, created_by AS createdBy, created_at AS createdAt, updated_at AS updatedAt "
            + "FROM form_definition WHERE tenant_id = #{tenantId} AND form_key = #{formKey} AND status = 1 "
            + "ORDER BY version DESC LIMIT 1")
    FormDefinitionEntity selectLatestPublishedByKey(@Param("tenantId") String tenantId,
                                                    @Param("formKey") String formKey);

    /** 方法说明：查询当前租户下全部未归档表单定义（按更新时间与版本倒序）。 */
    @Select("SELECT id, tenant_id AS tenantId, form_key AS formKey, name, version, status, schema_json AS schemaJson, "
            + "description, created_by AS createdBy, created_at AS createdAt, updated_at AS updatedAt "
            + "FROM form_definition WHERE tenant_id = #{tenantId} AND status != 2 "
            + "ORDER BY form_key ASC, version DESC")
    List<FormDefinitionEntity> selectAll(@Param("tenantId") String tenantId);

    /** 方法说明：查询指定表单 key 当前最大版本号（无记录时返回 0）。 */
    @Select("SELECT COALESCE(MAX(version), 0) FROM form_definition WHERE tenant_id = #{tenantId} AND form_key = #{formKey}")
    int selectMaxVersionByKey(@Param("tenantId") String tenantId, @Param("formKey") String formKey);
}
