/** 模块说明：表单数据不可变修订与当前指针 MyBatis Mapper（含租约式孤儿 STAGED 回收）。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.FormDataEntity;
import com.workflow.persistence.entity.FormDataHeadEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/** 映射 {@code form_data} 与 {@code form_data_head} 两张温层表，全部查询携带租户隔离。 */
@Mapper
public interface FormDataMapper {

    /** 方法说明：同步写入一条不可变表单修订（通常初始状态为 STAGED）。 */
    @Insert("INSERT INTO form_data(revision_id, tenant_id, instance_id, form_key, form_version, base_revision_id, "
            + "status, data_json, changed_fields_json, task_id, node_def_key, created_by, created_at) "
            + "VALUES(#{revisionId}, #{tenantId}, #{instanceId}, #{formKey}, #{formVersion}, #{baseRevisionId}, "
            + "#{status}, #{dataJson}, #{changedFieldsJson}, #{taskId}, #{nodeDefKey}, #{createdBy}, NOW(3)) "
            + "ON DUPLICATE KEY UPDATE revision_id = revision_id")
    int insertRevision(FormDataEntity entity);

    /** 方法说明：按修订号与租户查询表单数据修订。 */
    @Select("SELECT revision_id AS revisionId, tenant_id AS tenantId, instance_id AS instanceId, form_key AS formKey, "
            + "form_version AS formVersion, base_revision_id AS baseRevisionId, status, data_json AS dataJson, "
            + "changed_fields_json AS changedFieldsJson, task_id AS taskId, node_def_key AS nodeDefKey, "
            + "created_by AS createdBy, claimed_at AS claimedAt, created_at AS createdAt, committed_at AS committedAt "
            + "FROM form_data WHERE tenant_id = #{tenantId} AND revision_id = #{revisionId}")
    FormDataEntity selectRevisionById(@Param("tenantId") String tenantId, @Param("revisionId") Long revisionId);

    /** 方法说明：查询实例当前的表单修订指针。 */
    @Select("SELECT instance_id AS instanceId, tenant_id AS tenantId, form_key AS formKey, form_version AS formVersion, "
            + "current_revision_id AS currentRevisionId, updated_lsn AS updatedLsn, updated_at AS updatedAt "
            + "FROM form_data_head WHERE tenant_id = #{tenantId} AND instance_id = #{instanceId}")
    FormDataHeadEntity selectHead(@Param("tenantId") String tenantId, @Param("instanceId") Long instanceId);

    /** 方法说明：查询某个已办任务最近一次提交的表单修订快照。 */
    @Select("SELECT revision_id AS revisionId, tenant_id AS tenantId, instance_id AS instanceId, form_key AS formKey, "
            + "form_version AS formVersion, base_revision_id AS baseRevisionId, status, data_json AS dataJson, "
            + "changed_fields_json AS changedFieldsJson, task_id AS taskId, node_def_key AS nodeDefKey, "
            + "created_by AS createdBy, claimed_at AS claimedAt, created_at AS createdAt, committed_at AS committedAt "
            + "FROM form_data WHERE tenant_id = #{tenantId} AND instance_id = #{instanceId} "
            + "AND task_id = #{taskId} AND status = 'COMMITTED' "
            + "ORDER BY revision_id DESC LIMIT 1")
    FormDataEntity selectLatestCommittedForTask(@Param("tenantId") String tenantId,
                                                @Param("instanceId") Long instanceId,
                                                @Param("taskId") Long taskId);

    /** 方法说明：查询指定修订区间内（baseExclusive, headInclusive] 的所有已修改字段记录，用于并发字段级三方合并。 */
    @Select("SELECT revision_id AS revisionId, tenant_id AS tenantId, instance_id AS instanceId, form_key AS formKey, "
            + "form_version AS formVersion, base_revision_id AS baseRevisionId, status, changed_fields_json AS changedFieldsJson "
            + "FROM form_data WHERE tenant_id = #{tenantId} AND instance_id = #{instanceId} "
            + "AND status = 'COMMITTED' AND revision_id > #{baseRevisionId} AND revision_id <= #{headRevisionId} "
            + "ORDER BY revision_id ASC")
    List<FormDataEntity> selectCommittedRange(@Param("tenantId") String tenantId,
                                              @Param("instanceId") Long instanceId,
                                              @Param("baseRevisionId") Long baseRevisionId,
                                              @Param("headRevisionId") Long headRevisionId);

    /** 方法说明：批量将 WAL 已确认的表单修订从 STAGED 提升为 COMMITTED。 */
    @Update("<script>"
            + "UPDATE form_data SET status = 'COMMITTED', committed_at = NOW(3) "
            + "WHERE revision_id IN "
            + "<foreach collection='revisionIds' item='rid' open='(' separator=',' close=')'>#{rid}</foreach>"
            + "</script>")
    int batchCommitRevisions(@Param("revisionIds") List<Long> revisionIds);

    /** 方法说明：批量按单调 LSN 推进实例当前表单修订指针（幂等且防旧 LSN 回退）。 */
    @Insert("<script>"
            + "INSERT INTO form_data_head(instance_id, tenant_id, form_key, form_version, current_revision_id, updated_lsn, updated_at) VALUES "
            + "<foreach collection='heads' item='h' separator=','>"
            + "(#{h.instanceId}, #{h.tenantId}, #{h.formKey}, #{h.formVersion}, #{h.currentRevisionId}, #{h.updatedLsn}, NOW(3))"
            + "</foreach> "
            + "ON DUPLICATE KEY UPDATE "
            + "form_key = IF(VALUES(updated_lsn) &gt;= updated_lsn, VALUES(form_key), form_key), "
            + "form_version = IF(VALUES(updated_lsn) &gt;= updated_lsn, VALUES(form_version), form_version), "
            + "current_revision_id = IF(VALUES(updated_lsn) &gt;= updated_lsn, VALUES(current_revision_id), current_revision_id), "
            + "updated_lsn = GREATEST(updated_lsn, VALUES(updated_lsn)), "
            + "updated_at = NOW(3)"
            + "</script>")
    int batchUpsertHeads(@Param("heads") List<FormDataHeadEntity> heads);

    /** 方法说明：按租约领取超时未提交的孤儿 STAGED 修订（支持崩溃回收）。 */
    @Update("UPDATE form_data SET claimed_at = #{claimNow} "
            + "WHERE status = 'STAGED' AND created_at < #{createdBefore} "
            + "AND (claimed_at IS NULL OR claimed_at < #{leaseExpiredBefore}) "
            + "LIMIT #{limit}")
    int claimStaleStagedRevisions(@Param("createdBefore") LocalDateTime createdBefore,
                                  @Param("leaseExpiredBefore") LocalDateTime leaseExpiredBefore,
                                  @Param("claimNow") LocalDateTime claimNow,
                                  @Param("limit") int limit);

    /** 方法说明：查询本轮租约领取的孤儿 STAGED 修订 ID。 */
    @Select("SELECT revision_id FROM form_data WHERE status = 'STAGED' AND claimed_at = #{claimNow}")
    List<Long> selectClaimedStagedRevisions(@Param("claimNow") LocalDateTime claimNow);

    /** 方法说明：安全删除孤儿 STAGED 修订（显式排除仍被 head 指针引用的行）。 */
    @Delete("<script>"
            + "DELETE FROM form_data WHERE status = 'STAGED' AND revision_id IN "
            + "<foreach collection='revisionIds' item='rid' open='(' separator=',' close=')'>#{rid}</foreach> "
            + "AND NOT EXISTS (SELECT 1 FROM form_data_head h WHERE h.current_revision_id = form_data.revision_id)"
            + "</script>")
    int deleteOrphanStagedRevisions(@Param("revisionIds") List<Long> revisionIds);
}
