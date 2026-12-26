/** 模块说明：表单数据温层修订存储服务（Stage-then-WAL、PendingChangeStore 覆盖与孤儿 STAGED 租约回收）。 */
package com.workflow.form;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.FormRevisionChange;
import com.workflow.persistence.entity.FormDataEntity;
import com.workflow.persistence.entity.FormDataHeadEntity;
import com.workflow.persistence.mapper.FormDataMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * 温层表单数据服务：
 * <ul>
 *   <li>写入时同步落 {@code form_data(status='STAGED')}，仅把 {@code revisionId} 交给 WAL；</li>
 *   <li>读取 head 时按「读库前快照 + DB 基线 + 读库后快照」叠加 {@link PendingChangeStore} 中的 {@link FormRevisionChange}；</li>
 *   <li>定时按租约回收超时孤儿 {@code STAGED} 行，防止异常中断遗留脏数据。</li>
 * </ul>
 */
public class FormDataService {
    private final FormDataMapper mapper;
    private final PendingChangeStore pendingChangeStore;
    private final LongSupplier revisionIdGenerator;
    private final ObjectMapper objectMapper;

    /** 合并后的当前表单头快照。 */
    public record HeadSnapshot(
            Long instanceId,
            String tenantId,
            String formKey,
            Integer formVersion,
            Long currentRevisionId) {
    }

    public FormDataService(FormDataMapper mapper,
                           PendingChangeStore pendingChangeStore,
                           LongSupplier revisionIdGenerator,
                           ObjectMapper objectMapper) {
        this.mapper = mapper;
        this.pendingChangeStore = pendingChangeStore;
        this.revisionIdGenerator = revisionIdGenerator;
        this.objectMapper = objectMapper;
    }

    /** 方法说明：在进入 WAL 之前同步暂存一条不可变表单修订（状态为 STAGED）。 */
    public long stageRevision(String tenantId,
                              Long instanceId,
                              String formKey,
                              int formVersion,
                              Long baseRevisionId,
                              Map<String, Object> fullData,
                              Set<String> changedFields,
                              Long taskId,
                              String nodeDefKey,
                              Long createdBy) {
        long revisionId = revisionIdGenerator.getAsLong();
        FormDataEntity entity = new FormDataEntity();
        entity.setRevisionId(revisionId);
        entity.setTenantId(tenantId);
        entity.setInstanceId(instanceId);
        entity.setFormKey(formKey);
        entity.setFormVersion(formVersion);
        entity.setBaseRevisionId(baseRevisionId);
        entity.setStatus("STAGED");
        entity.setDataJson(FormPayloadEvaluator.serializeJson(fullData));
        entity.setChangedFieldsJson(serializeChangedFields(changedFields));
        entity.setTaskId(taskId);
        entity.setNodeDefKey(nodeDefKey);
        entity.setCreatedBy(createdBy);
        mapper.insertRevision(entity);
        return revisionId;
    }

    /** 方法说明：强一致解析实例当前表单头修订（DB 基线 ⊕ PendingChangeStore 未刷盘 FormRevisionChange）。 */
    public HeadSnapshot resolveCurrentHead(String tenantId, Long instanceId) {
        if (instanceId == null) {
            return null;
        }
        List<ChangeSet> prePending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        FormDataHeadEntity dbHead = mapper.selectHead(tenantId, instanceId);
        List<ChangeSet> postPending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);

        HeadSnapshot result = dbHead == null ? null
                : new HeadSnapshot(dbHead.getInstanceId(), dbHead.getTenantId(), dbHead.getFormKey(),
                dbHead.getFormVersion(), dbHead.getCurrentRevisionId());
        long baseLsn = dbHead == null || dbHead.getUpdatedLsn() == null ? -1L : dbHead.getUpdatedLsn();

        // 按 pre/post 叠加最新且不旧于 dbHead 的 FormRevisionChange
        FormRevisionChange latestPending = findLatestRevisionChange(postPending, baseLsn);
        if (latestPending == null && dbHead == null) {
            latestPending = findLatestRevisionChange(prePending, -1L);
        } else if (latestPending == null) {
            latestPending = findLatestRevisionChange(prePending, baseLsn);
        }
        if (latestPending != null) {
            result = new HeadSnapshot(instanceId,
                    latestPending.tenantId() == null ? tenantId : latestPending.tenantId(),
                    latestPending.formKey(), latestPending.formVersion(), latestPending.revisionId());
        }
        return result;
    }

    /** 方法说明：读取指定修订号的表单正文 Map。 */
    public Map<String, Object> loadRevisionData(String tenantId, Long revisionId) {
        if (revisionId == null) {
            return Map.of();
        }
        FormDataEntity entity = mapper.selectRevisionById(tenantId, revisionId);
        if (entity == null || entity.getDataJson() == null || entity.getDataJson().isBlank()) {
            return Map.of();
        }
        return parseJsonMap(entity.getDataJson());
    }

    /** 方法说明：查询已办任务当时提交的表单修订快照；若该任务未提交过修订则返回当前头修订。 */
    public FormDataEntity loadRevisionForDoneTask(String tenantId, Long instanceId, Long taskId) {
        if (taskId != null) {
            FormDataEntity taskRev = mapper.selectLatestCommittedForTask(tenantId, instanceId, taskId);
            if (taskRev != null) {
                return taskRev;
            }
        }
        HeadSnapshot head = resolveCurrentHead(tenantId, instanceId);
        return head == null ? null : mapper.selectRevisionById(tenantId, head.currentRevisionId());
    }

    /** 方法说明：收集 (baseRevisionId, headRevisionId] 区间内所有已修改字段键集合，用于字段级三方合并冲突检测。 */
    public Set<String> collectChangedFieldsBetween(String tenantId, Long instanceId, Long baseRevisionId, Long headRevisionId) {
        if (baseRevisionId == null || headRevisionId == null || headRevisionId <= baseRevisionId) {
            return Set.of();
        }
        List<FormDataEntity> revs = mapper.selectCommittedRange(tenantId, instanceId, baseRevisionId, headRevisionId);
        if (revs == null || revs.isEmpty()) {
            return Set.of();
        }
        Set<String> fields = new LinkedHashSet<>();
        for (FormDataEntity rev : revs) {
            if (rev.getChangedFieldsJson() == null || rev.getChangedFieldsJson().isBlank()) {
                continue;
            }
            try {
                List<String> list = objectMapper.readValue(rev.getChangedFieldsJson(), new TypeReference<List<String>>() {
                });
                fields.addAll(list);
            } catch (JacksonException ignored) {
                // 无法解析时保守视为全部字段可能冲突交由上层处理
            }
        }
        return Collections.unmodifiableSet(fields);
    }

    /** 方法说明：基于 created_at + claimed_at 租约回收超时孤儿 STAGED 修订，安全跳过已被 head 引用的行。 */
    public int cleanupOrphanStagedRevisions(Duration maxAge, Duration leaseDuration, int batchSize) {
        LocalDateTime now = LocalDateTime.now();
        int claimed = mapper.claimStaleStagedRevisions(
                now.minus(maxAge), now.minus(leaseDuration), now, Math.max(1, batchSize));
        if (claimed == 0) {
            return 0;
        }
        List<Long> ids = mapper.selectClaimedStagedRevisions(now);
        if (ids == null || ids.isEmpty()) {
            return 0;
        }
        return mapper.deleteOrphanStagedRevisions(ids);
    }

    private static FormRevisionChange findLatestRevisionChange(List<ChangeSet> changes, long minExclusiveLsn) {
        FormRevisionChange latest = null;
        long bestLsn = minExclusiveLsn;
        for (ChangeSet cs : changes) {
            FormRevisionChange rev = cs.getFormRevisionChange();
            if (rev == null || rev.revisionId() == null) {
                continue;
            }
            long lsn = cs.getLsn() == null ? Long.MAX_VALUE : cs.getLsn();
            if (lsn >= bestLsn) {
                bestLsn = lsn;
                latest = rev;
            }
        }
        return latest;
    }

    private String serializeChangedFields(Set<String> changedFields) {
        if (changedFields == null || changedFields.isEmpty()) {
            return "[]";
        }
        try {
            return objectMapper.writeValueAsString(List.copyOf(changedFields));
        } catch (JacksonException e) {
            return "[]";
        }
    }

    private Map<String, Object> parseJsonMap(String json) {
        try {
            return objectMapper.readValue(json, new TypeReference<Map<String, Object>>() {
            });
        } catch (JacksonException e) {
            throw new IllegalStateException("表单数据 JSON 解析失败", e);
        }
    }
}
