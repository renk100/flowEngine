/** 模块说明：流程定义版本升级任务 MyBatis Mapper（支持租户隔离、job_key 幂等与 claimed_at 租约回收）。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.DefinitionUpgradeJobEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/** 映射 {@code definition_upgrade_job} 表；全部查询与更新严格携带 {@code tenant_id}。 */
@Mapper
public interface DefinitionUpgradeJobMapper {

    /** 方法说明：插入新的升级任务记录（按 (tenant_id, job_key) 唯一键幂等）。 */
    @Insert("INSERT INTO definition_upgrade_job(id, tenant_id, job_key, source_def_id, source_version, "
            + "target_def_id, target_version, dry_run, status, total_count, succeeded_count, failed_count, "
            + "incompatible_count, results_json, operator_id, claimed_at, created_at, finished_at) "
            + "VALUES(#{id}, #{tenantId}, #{jobKey}, #{sourceDefId}, #{sourceVersion}, "
            + "#{targetDefId}, #{targetVersion}, #{dryRun}, #{status}, #{totalCount}, #{succeededCount}, "
            + "#{failedCount}, #{incompatibleCount}, #{resultsJson}, #{operatorId}, #{claimedAt}, NOW(3), #{finishedAt}) "
            + "ON DUPLICATE KEY UPDATE id = id")
    int insertJob(DefinitionUpgradeJobEntity entity);

    /** 方法说明：领取新任务或回收已过期租约的任务（status='RUNNING' 且 claimed_at 早于 expiredBefore）。 */
    @Update("UPDATE definition_upgrade_job SET status = 'RUNNING', claimed_at = #{claimNow} "
            + "WHERE tenant_id = #{tenantId} AND id = #{id} "
            + "AND (claimed_at IS NULL OR (status = 'RUNNING' AND claimed_at < #{expiredBefore}))")
    int claimOrReclaimExpiredLease(@Param("tenantId") String tenantId,
                                   @Param("id") Long id,
                                   @Param("claimNow") LocalDateTime claimNow,
                                   @Param("expiredBefore") LocalDateTime expiredBefore);

    /** 方法说明：更新升级任务终态统计与逐实例结果 JSON。 */
    @Update("UPDATE definition_upgrade_job SET status = #{status}, total_count = #{totalCount}, "
            + "succeeded_count = #{succeededCount}, failed_count = #{failedCount}, "
            + "incompatible_count = #{incompatibleCount}, results_json = #{resultsJson}, "
            + "claimed_at = NULL, finished_at = NOW(3) "
            + "WHERE tenant_id = #{tenantId} AND id = #{id}")
    int updateJobResult(@Param("tenantId") String tenantId,
                        @Param("id") Long id,
                        @Param("status") String status,
                        @Param("totalCount") int totalCount,
                        @Param("succeededCount") int succeededCount,
                        @Param("failedCount") int failedCount,
                        @Param("incompatibleCount") int incompatibleCount,
                        @Param("resultsJson") String resultsJson);

    /** 方法说明：按任务 ID 与租户查询升级任务。 */
    @Select("SELECT id, tenant_id AS tenantId, job_key AS jobKey, source_def_id AS sourceDefId, "
            + "source_version AS sourceVersion, target_def_id AS targetDefId, target_version AS targetVersion, "
            + "dry_run AS dryRun, status, total_count AS totalCount, succeeded_count AS succeededCount, "
            + "failed_count AS failedCount, incompatible_count AS incompatibleCount, results_json AS resultsJson, "
            + "operator_id AS operatorId, claimed_at AS claimedAt, created_at AS createdAt, finished_at AS finishedAt "
            + "FROM definition_upgrade_job WHERE tenant_id = #{tenantId} AND id = #{id}")
    DefinitionUpgradeJobEntity findById(@Param("tenantId") String tenantId, @Param("id") Long id);

    /** 方法说明：按 (tenant_id, job_key) 幂等键查询升级任务。 */
    @Select("SELECT id, tenant_id AS tenantId, job_key AS jobKey, source_def_id AS sourceDefId, "
            + "source_version AS sourceVersion, target_def_id AS targetDefId, target_version AS targetVersion, "
            + "dry_run AS dryRun, status, total_count AS totalCount, succeeded_count AS succeededCount, "
            + "failed_count AS failedCount, incompatible_count AS incompatibleCount, results_json AS resultsJson, "
            + "operator_id AS operatorId, claimed_at AS claimedAt, created_at AS createdAt, finished_at AS finishedAt "
            + "FROM definition_upgrade_job WHERE tenant_id = #{tenantId} AND job_key = #{jobKey}")
    DefinitionUpgradeJobEntity findByJobKey(@Param("tenantId") String tenantId, @Param("jobKey") String jobKey);

    /** 方法说明：查询目标定义最近的升级任务列表。 */
    @Select("SELECT id, tenant_id AS tenantId, job_key AS jobKey, source_def_id AS sourceDefId, "
            + "source_version AS sourceVersion, target_def_id AS targetDefId, target_version AS targetVersion, "
            + "dry_run AS dryRun, status, total_count AS totalCount, succeeded_count AS succeededCount, "
            + "failed_count AS failedCount, incompatible_count AS incompatibleCount, results_json AS resultsJson, "
            + "operator_id AS operatorId, claimed_at AS claimedAt, created_at AS createdAt, finished_at AS finishedAt "
            + "FROM definition_upgrade_job WHERE tenant_id = #{tenantId} AND target_def_id = #{targetDefId} "
            + "ORDER BY created_at DESC, id DESC LIMIT #{limit}")
    List<DefinitionUpgradeJobEntity> listByTargetDefId(@Param("tenantId") String tenantId,
                                                       @Param("targetDefId") Long targetDefId,
                                                       @Param("limit") int limit);
}
