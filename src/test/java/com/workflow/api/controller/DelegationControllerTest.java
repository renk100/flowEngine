/** 模块说明：验证 DelegationController 的规则创建、参数校验、启停与代理审计记录查询契约。 */
package com.workflow.api.controller;

import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRule;
import com.workflow.delegation.DelegationRuleRepository;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.tenant.TenantContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class DelegationControllerTest {
    private MockMvc mvc;
    private JsonMapper mapper;
    private PendingChangeStore pendingChangeStore;
    private InMemoryRepo repo;

    @BeforeEach
    void setUp() {
        mapper = JsonMapper.builder().build();
        repo = new InMemoryRepo();
        DelegationResolver resolver = new DelegationResolver(repo);
        AtomicLong ids = new AtomicLong(5000L);
        pendingChangeStore = new PendingChangeStore();
        DelegationController controller = new DelegationController(repo, resolver, ids::incrementAndGet);
        controller.setPendingChangeStore(pendingChangeStore);
        mvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new WorkflowExceptionHandler())
                .setMessageConverters(new JacksonJsonHttpMessageConverter(mapper))
                .build();
    }

    @Test
    /** 方法说明：支持创建、查询、停用、启用规则，以及拒绝自代理与非法时间窗。 */
    void crudLifecycleAndValidation() throws Exception {
        // 自代理必须拒绝
        mvc.perform(post("/api/v1/delegations")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "principalUserId", 100L,
                                "delegateUserId", 100L))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("WF-1001"));

        // 结束时间早于开始时间必须拒绝
        mvc.perform(post("/api/v1/delegations")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "principalUserId", 100L,
                                "delegateUserId", 200L,
                                "validFrom", "2026-12-21T10:00:00",
                                "validTo", "2026-12-20T10:00:00"))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("WF-1001"));

        // 正常创建独占委托规则
        mvc.perform(post("/api/v1/delegations")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "principalUserId", 100L,
                                "delegateUserId", 200L,
                                "actions", List.of("APPROVE"),
                                "principalCanAct", false))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.id").value(5001L))
                .andExpect(jsonPath("$.data.principalCanAct").value(false))
                .andExpect(jsonPath("$.data.status").value("ACTIVE"));

        // 停用再启用
        mvc.perform(post("/api/v1/delegations/5001/disable"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.enabled").value(false))
                .andExpect(jsonPath("$.data.status").value("DISABLED"));

        mvc.perform(post("/api/v1/delegations/5001/enable"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.enabled").value(true))
                .andExpect(jsonPath("$.data.status").value("ACTIVE"));

        // 不存在规则返回 404
        mvc.perform(post("/api/v1/delegations/999999/disable"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode").value("WF-1404"));
    }

    @Test
    /** 方法说明：代理操作记录接口能叠加 PendingChangeStore 中尚未刷盘的委托审计项，并按租户隔离。 */
    void listsPendingDelegatedAuditRecords() throws Exception {
        repo.save(new DelegationRule(5001L, "legacy", 100L, 200L, null, List.of(), true,
                LocalDateTime.now().minusHours(1), null, true));

        ChangeSet cs = new ChangeSet();
        cs.setLsn(10L);
        cs.setInstanceId(8001L);
        cs.getAuditEntries().add(new AuditEntry(
                9001L, 7001L, 200L, "APPROVE", "代审批", true, 100L, 5001L));
        pendingChangeStore.update(8001L, cs);

        mvc.perform(get("/api/v1/delegations/records").param("delegatorId", "100"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.length()").value(1))
                .andExpect(jsonPath("$.data[0].operatorId").value(200))
                .andExpect(jsonPath("$.data[0].delegatorId").value(100))
                .andExpect(jsonPath("$.data[0].delegationRuleId").value(5001));

        // 跨租户不得看到 legacy 的未刷盘委托审计记录
        try (TenantContext.Scope ignored = TenantContext.open("tenant-other")) {
            mvc.perform(get("/api/v1/delegations/records").param("delegatorId", "100"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.success").value(true))
                    .andExpect(jsonPath("$.data.length()").value(0));
        }
    }

    @Test
    /** 方法说明：无 ruleId 的未刷盘委托撤回审计与全局 PendingTaskFeed 在途同步必须按租户隔离。 */
    void isolatesUnflushedNullRuleAuditAndPendingTaskFeedByTenant() throws Exception {
        com.workflow.runtime.cache.PendingTaskFeed feed = new com.workflow.runtime.cache.PendingTaskFeed();
        com.workflow.runtime.kernel.KernelCommandSubmitter submitter =
                org.mockito.Mockito.mock(com.workflow.runtime.kernel.KernelCommandSubmitter.class);
        org.mockito.Mockito.when(submitter.spawnDelegatedPeerTask(
                org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.anyLong()))
                .thenReturn(Optional.of(99999L));

        DelegationController controller = new DelegationController(repo, new DelegationResolver(repo), new AtomicLong(6000L)::incrementAndGet);
        controller.setPendingChangeStore(pendingChangeStore);
        controller.setInFlightSyncDependencies(null, submitter, feed);
        MockMvc localMvc = MockMvcBuilders.standaloneSetup(controller)
                .setControllerAdvice(new WorkflowExceptionHandler())
                .setMessageConverters(new JacksonJsonHttpMessageConverter(mapper))
                .build();

        // 租户 tenant-a 的实例（带无 ruleId 的撤回审计记录 + 内存待办 Feed）
        ChangeSet csA = new ChangeSet();
        csA.setLsn(21L);
        csA.setInstanceId(8101L);
        csA.setInstanceStartChange(new com.workflow.changeset.InstanceStartChange(
                8101L, 100L, 1, 100L, "RUNNING", Map.of(), LocalDateTime.now(), 7101L,
                null, null, 0, "bk-a", "tenant-a"));
        csA.getAuditEntries().add(new AuditEntry(
                9101L, 7101L, 100L, "RECALL", "撤回代理操作", true, 100L, null));
        pendingChangeStore.update(8101L, csA);
        feed.register(7101L, 8101L, 9101L, 100L);

        // tenant-a 能看到自身无 ruleId 的撤回委托审计
        try (TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            localMvc.perform(get("/api/v1/delegations/records").param("delegatorId", "100"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.length()").value(1));
        }

        // tenant-b 不得看到 tenant-a 的无 ruleId 撤回审计，也不得在建规则时误同步 tenant-a 的 PendingTaskFeed 任务
        try (TenantContext.Scope ignored = TenantContext.open("tenant-b")) {
            localMvc.perform(get("/api/v1/delegations/records").param("delegatorId", "100"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.length()").value(0));

            localMvc.perform(post("/api/v1/delegations")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(mapper.writeValueAsString(Map.of(
                                    "principalUserId", 100L,
                                    "delegateUserId", 200L,
                                    "principalCanAct", true,
                                    "includeInFlightTasks", true))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.inFlightSyncedCount").value(0));
        }
        org.mockito.Mockito.verifyNoInteractions(submitter);

        // tenant-a 本租户建规则时可以正常命中自身 PendingTaskFeed 在途任务
        try (TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            localMvc.perform(post("/api/v1/delegations")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(mapper.writeValueAsString(Map.of(
                                    "principalUserId", 100L,
                                    "delegateUserId", 200L,
                                    "principalCanAct", true,
                                    "includeInFlightTasks", true))))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.inFlightSyncedCount").value(1));
        }
        org.mockito.Mockito.verify(submitter, org.mockito.Mockito.times(1))
                .spawnDelegatedPeerTask(org.mockito.ArgumentMatchers.eq(8101L),
                        org.mockito.ArgumentMatchers.eq(9101L),
                        org.mockito.ArgumentMatchers.eq(7101L),
                        org.mockito.ArgumentMatchers.eq(100L),
                        org.mockito.ArgumentMatchers.eq(200L),
                        org.mockito.ArgumentMatchers.anyLong());
    }

    private static class InMemoryRepo implements DelegationRuleRepository {
        private final Map<Long, DelegationRule> store = new ConcurrentHashMap<>();

        @Override
        public List<DelegationRule> findActiveByDelegate(String tenantId, long delegateUserId, LocalDateTime now) {
            return store.values().stream()
                    .filter(r -> r.tenantId().equals(tenantId) && r.delegateUserId() == delegateUserId && r.isActiveAt(now))
                    .toList();
        }

        @Override
        public Optional<DelegationRule> findById(String tenantId, long ruleId) {
            DelegationRule r = store.get(ruleId);
            return (r != null && r.tenantId().equals(tenantId)) ? Optional.of(r) : Optional.empty();
        }

        @Override
        public void save(DelegationRule rule) {
            store.put(rule.id(), rule);
        }

        @Override
        public boolean disable(String tenantId, long ruleId) {
            DelegationRule r = store.get(ruleId);
            if (r == null || !r.tenantId().equals(tenantId) || !r.enabled()) return false;
            store.put(ruleId, new DelegationRule(r.id(), r.tenantId(), r.principalUserId(), r.delegateUserId(),
                    r.processDefinitionId(), r.actions(), false, r.validFrom(), r.validTo(), r.principalCanAct()));
            return true;
        }

        @Override
        public boolean enable(String tenantId, long ruleId) {
            DelegationRule r = store.get(ruleId);
            if (r == null || !r.tenantId().equals(tenantId) || r.enabled()) return false;
            store.put(ruleId, new DelegationRule(r.id(), r.tenantId(), r.principalUserId(), r.delegateUserId(),
                    r.processDefinitionId(), r.actions(), true, r.validFrom(), r.validTo(), r.principalCanAct()));
            return true;
        }

        @Override
        public List<DelegationRule> list(String tenantId, Long principalUserId, Long delegateUserId,
                                         Long processDefinitionId, Boolean enabled, int limit) {
            return store.values().stream()
                    .filter(r -> r.tenantId().equals(tenantId))
                    .filter(r -> principalUserId == null || r.principalUserId() == principalUserId)
                    .filter(r -> delegateUserId == null || r.delegateUserId() == delegateUserId)
                    .filter(r -> processDefinitionId == null || processDefinitionId.equals(r.processDefinitionId()))
                    .filter(r -> enabled == null || r.enabled() == enabled)
                    .limit(limit)
                    .toList();
        }
    }
}
