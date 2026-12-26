/** 模块说明：验证 B3 表单建模 Schema 校验、发布不可变、计算字段防篡改、温层修订 WAL 覆盖与孤儿回收。 */
package com.workflow.form;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.FormRevisionChange;
import com.workflow.persistence.entity.FormDataEntity;
import com.workflow.persistence.entity.FormDataHeadEntity;
import com.workflow.persistence.entity.FormDefinitionEntity;
import com.workflow.persistence.mapper.FormDataMapper;
import com.workflow.persistence.mapper.FormDefinitionMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.tenant.TenantContext;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FormModelingAndRevisionTest {
    private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

    /** 方法说明：拒绝循环计算字段、子表 >20 行、附件 >5MB 或缺少 url/path。 */
    @Test
    void rejectsCyclicComputedFieldsExcessSubTableRowsAndInvalidAttachments() {
        // 循环依赖计算字段
        FormModels.FormSchema cyclic = new FormModels.FormSchema(List.of(
                new FormModels.FormFieldDef("a", "A", FormFieldType.COMPUTED, false, null, null, 2,
                        List.of(), List.of(), null, null, null, "b + 1", null, null, false),
                new FormModels.FormFieldDef("b", "B", FormFieldType.COMPUTED, false, null, null, 2,
                        List.of(), List.of(), null, null, null, "a + 1", null, null, false)));
        assertThrows(IllegalArgumentException.class, () -> FormSchemaValidator.validate(cyclic));

        // 子表超过硬上限 20
        FormModels.FormSchema tooManyRows = new FormModels.FormSchema(List.of(
                new FormModels.FormFieldDef("items", "明细", FormFieldType.SUB_TABLE, false, null, null, null,
                        List.of(),
                        List.of(new FormModels.FormSubColumnDef("name", "名称", FormFieldType.TEXT, true, null, List.of(), null)),
                        21, null, null, null, null, null, true)));
        assertThrows(IllegalArgumentException.class, () -> FormSchemaValidator.validate(tooManyRows));

        // 附件上限超过 5MB
        FormModels.FormSchema tooBigAttach = new FormModels.FormSchema(List.of(
                new FormModels.FormFieldDef("files", "附件", FormFieldType.ATTACHMENT, false, null, null, null,
                        List.of(), List.of(), null, 5, 6L * 1024 * 1024, null, null, null, true)));
        assertThrows(IllegalArgumentException.class, () -> FormSchemaValidator.validate(tooBigAttach));

        // 运行时校验：缺失 url/path 或超过 5MB 或 >512KB
        FormModels.FormSchema valid = expenseSchema();
        FormSchemaValidator.ValidatedFormSchema compiled = FormSchemaValidator.validate(valid);
        assertThrows(IllegalArgumentException.class, () -> FormPayloadEvaluator.normalizeAndCompute(compiled, Map.of(
                "files", List.of(Map.of("name", "a.pdf", "sizeBytes", 1024)))));
        assertThrows(IllegalArgumentException.class, () -> FormPayloadEvaluator.normalizeAndCompute(compiled, Map.of(
                "files", List.of(Map.of("name", "big.pdf", "url", "https://files/big.pdf", "sizeBytes", 6L * 1024 * 1024)))));
        assertThrows(IllegalArgumentException.class, () -> FormPayloadEvaluator.normalizeAndCompute(compiled, Map.of(
                "remark", "x".repeat(520 * 1024))));
    }

    /** 方法说明：服务端强制重算计算字段覆盖前端篡改值，并校验 visibleWhen 控制下的必填。 */
    @Test
    void recomputesComputedFieldsServerSideAndChecksVisibleRequired() {
        FormSchemaValidator.ValidatedFormSchema compiled = FormSchemaValidator.validate(expenseSchema());
        Map<String, Object> computed = FormPayloadEvaluator.normalizeAndCompute(compiled, Map.of(
                "amountType", "TRAVEL",
                "items", List.of(
                        Map.of("price", "100.5", "qty", 2),
                        Map.of("price", 50, "qty", 3)),
                "total", 1, // 客户端故意篡改
                "files", List.of(Map.of("name", "invoice.pdf", "path", "/fc/invoice.pdf", "sizeBytes", 2048))));
        assertEquals(0, new BigDecimal("351.00").compareTo((BigDecimal) computed.get("total")));

        // remark 仅在 total > 500 时必填；当前 351 应放行
        FormPayloadEvaluator.validateRequired(compiled, computed, Set.of("remark"));
    }

    /** 方法说明：表单草稿发布后不可修改，派生新版本后可继续编辑；WAL 覆盖层与孤儿 STAGED 回收正确。 */
    @Test
    void enforcesPublishedImmutabilityWalOverlayAndOrphanCleanup() {
        StubFormDefMapper defMapper = new StubFormDefMapper();
        StubFormDataMapper dataMapper = new StubFormDataMapper();
        PendingChangeStore pending = new PendingChangeStore();
        AtomicLong ids = new AtomicLong(1000L);
        FormDefinitionService defService = new FormDefinitionService(defMapper, ids::incrementAndGet, mapper);
        FormDataService dataService = new FormDataService(dataMapper, pending, ids::incrementAndGet, mapper);

        try (TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            var draft = defService.createDraft(new FormDefinitionService.UpsertFormRequest(
                    "expense", "报销单", expenseSchema(), "v1"), 88L);
            assertEquals(1, draft.version());
            assertEquals(0, draft.status());

            var published = defService.publish(draft.id());
            assertEquals(1, published.status());
            assertThrows(IllegalStateException.class, () -> defService.updateDraft(draft.id(),
                    new FormDefinitionService.UpsertFormRequest("expense", "篡改", expenseSchema(), "bad")));

            var v2 = defService.createNextDraftVersion("expense", 88L);
            assertEquals(2, v2.version());
            assertEquals(0, v2.status());

            // 暂存 revisions：rev1 被 WAL ChangeSet 引用（未刷盘），rev2 为超时孤儿 STAGED
            long rev1 = dataService.stageRevision("tenant-a", 5001L, "expense", 1, null,
                    Map.of("total", 351), Set.of("total"), null, "start", 88L);
            ChangeSet cs = new ChangeSet();
            cs.setInstanceId(5001L);
            cs.setLsn(10L);
            cs.setFormRevisionChange(new FormRevisionChange(5001L, "tenant-a", "expense", 1, rev1, null));
            pending.update(5001L, cs);

            // DB head 尚为空，但 resolveCurrentHead 通过 PendingChangeStore 立即可见 rev1
            var head = dataService.resolveCurrentHead("tenant-a", 5001L);
            assertEquals(rev1, head.currentRevisionId());

            // 模拟刷盘提交 rev1 + head，并制造一条超时孤儿 revOrphan
            dataMapper.batchCommitRevisions(List.of(rev1));
            dataMapper.batchUpsertHeads(List.of(new FormDataHeadEntity(5001L, "tenant-a", "expense", 1, rev1, 10L)));
            long revOrphan = dataService.stageRevision("tenant-a", 5001L, "expense", 1, rev1,
                    Map.of("total", 999), Set.of("total"), null, "ap1", 99L);
            dataMapper.revs.get(revOrphan).setCreatedAt(LocalDateTime.now().minusHours(2));

            int cleaned = dataService.cleanupOrphanStagedRevisions(Duration.ofMinutes(30), Duration.ofMinutes(5), 50);
            assertEquals(1, cleaned);
            assertTrue(dataMapper.revs.containsKey(rev1));
            assertTrue(!dataMapper.revs.containsKey(revOrphan));
        }
    }

    private static FormModels.FormSchema expenseSchema() {
        return new FormModels.FormSchema(List.of(
                new FormModels.FormFieldDef("amountType", "类型", FormFieldType.TEXT, true, "TRAVEL", null, null,
                        List.of(), List.of(), null, null, null, null, null, null, false),
                new FormModels.FormFieldDef("items", "费用明细", FormFieldType.SUB_TABLE, true, null, null, null,
                        List.of(),
                        List.of(
                                new FormModels.FormSubColumnDef("price", "单价", FormFieldType.CURRENCY, true, 2, List.of(), null),
                                new FormModels.FormSubColumnDef("qty", "数量", FormFieldType.NUMBER, true, 0, List.of(), null)),
                        20, null, null, null, null, null, true),
                new FormModels.FormFieldDef("total", "合计金额", FormFieldType.COMPUTED, false, null, null, 2,
                        List.of(), List.of(), null, null, null, "sum(items.price * items.qty)", null, null, false),
                new FormModels.FormFieldDef("remark", "大额说明", FormFieldType.TEXTAREA, true, null, null, null,
                        List.of(), List.of(), null, null, null, null, "total > 500", null, true),
                new FormModels.FormFieldDef("files", "发票链接", FormFieldType.ATTACHMENT, false, null, null, null,
                        List.of(), List.of(), null, 5, 5L * 1024 * 1024, null, null, null, true)));
    }

    private static final class StubFormDefMapper implements FormDefinitionMapper {
        final Map<Long, FormDefinitionEntity> rows = new ConcurrentHashMap<>();
        @Override public int insert(FormDefinitionEntity entity) { rows.put(entity.getId(), entity); return 1; }
        @Override public int updateDraft(FormDefinitionEntity entity) {
            FormDefinitionEntity cur = rows.get(entity.getId());
            if (cur == null || !Objects.equals(0, cur.getStatus())) return 0;
            cur.setName(entity.getName());
            cur.setSchemaJson(entity.getSchemaJson());
            cur.setDescription(entity.getDescription());
            return 1;
        }
        @Override public int updateStatus(String tenantId, Long id, int status) {
            FormDefinitionEntity cur = rows.get(id);
            if (cur == null || !Objects.equals(tenantId, cur.getTenantId())) return 0;
            cur.setStatus(status);
            return 1;
        }
        @Override public FormDefinitionEntity selectById(String tenantId, Long id) {
            FormDefinitionEntity cur = rows.get(id);
            return cur != null && Objects.equals(tenantId, cur.getTenantId()) ? cur : null;
        }
        @Override public FormDefinitionEntity selectByKeyAndVersion(String tenantId, String formKey, int version) {
            return rows.values().stream()
                    .filter(e -> Objects.equals(tenantId, e.getTenantId()) && formKey.equals(e.getFormKey()) && e.getVersion() == version)
                    .findFirst().orElse(null);
        }
        @Override public FormDefinitionEntity selectLatestPublishedByKey(String tenantId, String formKey) {
            return rows.values().stream()
                    .filter(e -> Objects.equals(tenantId, e.getTenantId()) && formKey.equals(e.getFormKey()) && Objects.equals(1, e.getStatus()))
                    .max(Comparator.comparingInt(FormDefinitionEntity::getVersion)).orElse(null);
        }
        @Override public List<FormDefinitionEntity> selectAll(String tenantId) {
            return rows.values().stream()
                    .filter(e -> Objects.equals(tenantId, e.getTenantId()) && !Objects.equals(2, e.getStatus()))
                    .sorted(Comparator.comparing(FormDefinitionEntity::getFormKey)
                            .thenComparing(FormDefinitionEntity::getVersion, Comparator.reverseOrder()))
                    .toList();
        }
        @Override public int selectMaxVersionByKey(String tenantId, String formKey) {
            return rows.values().stream()
                    .filter(e -> Objects.equals(tenantId, e.getTenantId()) && formKey.equals(e.getFormKey()))
                    .mapToInt(FormDefinitionEntity::getVersion).max().orElse(0);
        }
    }

    private static final class StubFormDataMapper implements FormDataMapper {
        final Map<Long, FormDataEntity> revs = new ConcurrentHashMap<>();
        final Map<Long, FormDataHeadEntity> heads = new ConcurrentHashMap<>();
        @Override public int insertRevision(FormDataEntity entity) {
            if (entity.getCreatedAt() == null) entity.setCreatedAt(LocalDateTime.now());
            revs.putIfAbsent(entity.getRevisionId(), entity);
            return 1;
        }
        @Override public FormDataEntity selectRevisionById(String tenantId, Long revisionId) {
            FormDataEntity e = revs.get(revisionId);
            return e != null && Objects.equals(tenantId, e.getTenantId()) ? e : null;
        }
        @Override public FormDataHeadEntity selectHead(String tenantId, Long instanceId) {
            FormDataHeadEntity h = heads.get(instanceId);
            return h != null && Objects.equals(tenantId, h.getTenantId()) ? h : null;
        }
        @Override public FormDataEntity selectLatestCommittedForTask(String tenantId, Long instanceId, Long taskId) {
            return revs.values().stream()
                    .filter(e -> Objects.equals(tenantId, e.getTenantId()) && Objects.equals(instanceId, e.getInstanceId())
                            && Objects.equals(taskId, e.getTaskId()) && "COMMITTED".equals(e.getStatus()))
                    .max(Comparator.comparingLong(FormDataEntity::getRevisionId)).orElse(null);
        }
        @Override public List<FormDataEntity> selectCommittedRange(String tenantId, Long instanceId, Long baseRevisionId, Long headRevisionId) {
            return revs.values().stream()
                    .filter(e -> Objects.equals(tenantId, e.getTenantId()) && Objects.equals(instanceId, e.getInstanceId())
                            && "COMMITTED".equals(e.getStatus())
                            && e.getRevisionId() > baseRevisionId && e.getRevisionId() <= headRevisionId)
                    .sorted(Comparator.comparingLong(FormDataEntity::getRevisionId)).toList();
        }
        @Override public int batchCommitRevisions(List<Long> revisionIds) {
            int n = 0;
            for (Long id : revisionIds) {
                FormDataEntity e = revs.get(id);
                if (e != null) { e.setStatus("COMMITTED"); n++; }
            }
            return n;
        }
        @Override public int batchUpsertHeads(List<FormDataHeadEntity> list) {
            for (FormDataHeadEntity h : list) {
                heads.merge(h.getInstanceId(), h, (oldH, newH) -> newH.getUpdatedLsn() >= oldH.getUpdatedLsn() ? newH : oldH);
            }
            return list.size();
        }
        @Override public int claimStaleStagedRevisions(LocalDateTime createdBefore, LocalDateTime leaseExpiredBefore, LocalDateTime claimNow, int limit) {
            int n = 0;
            for (FormDataEntity e : revs.values()) {
                if ("STAGED".equals(e.getStatus()) && e.getCreatedAt().isBefore(createdBefore)
                        && (e.getClaimedAt() == null || e.getClaimedAt().isBefore(leaseExpiredBefore))) {
                    e.setClaimedAt(claimNow);
                    if (++n >= limit) break;
                }
            }
            return n;
        }
        @Override public List<Long> selectClaimedStagedRevisions(LocalDateTime claimNow) {
            return revs.values().stream()
                    .filter(e -> "STAGED".equals(e.getStatus()) && Objects.equals(claimNow, e.getClaimedAt()))
                    .map(FormDataEntity::getRevisionId).toList();
        }
        @Override public int deleteOrphanStagedRevisions(List<Long> revisionIds) {
            int n = 0;
            for (Long id : new ArrayList<>(revisionIds)) {
                boolean referenced = heads.values().stream().anyMatch(h -> Objects.equals(id, h.getCurrentRevisionId()));
                FormDataEntity e = revs.get(id);
                if (!referenced && e != null && "STAGED".equals(e.getStatus())) {
                    revs.remove(id);
                    n++;
                }
            }
            return n;
        }
    }
}
