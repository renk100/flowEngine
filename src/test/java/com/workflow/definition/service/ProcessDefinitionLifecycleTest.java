/** 模块说明：验证流程定义启用/停用与删除保护（仅未创建过实例的版本可删除）。 */
package com.workflow.definition.service;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.runtime.cache.PendingChangeStore;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessDefinitionLifecycleTest {
    private static final String DEF_JSON = """
            {
              "processDefId": 0,
              "version": 1,
              "startNodeKey": "start",
              "nodes": [
                {"key":"start","type":"START","edges":[{"target":"end"}]},
                {"key":"end","type":"END","edges":[]}
              ]
            }
            """;

    @Test
    /** 方法说明：未创建过实例的定义版本可删除：归档为 status=2、从注册中心移除且不再出现在列表。 */
    void deleteUnusedDefinitionArchivesAndUnregisters() {
        StubDefinitionRepository repository = new StubDefinitionRepository();
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        ProcessDefinitionService service = newService(repository, registry);

        var view = service.deploy(new com.workflow.api.dto.DeployProcessDefinitionRequest(
                "unused-flow", "未使用流程", DEF_JSON));
        assertTrue(registry.find(view.id(), 1).isPresent());
        assertEquals(1, service.listAll().size());

        service.delete(view.id());

        assertEquals(2, repository.findById(view.id()).orElseThrow().getStatus());
        assertTrue(registry.find(view.id(), 1).isEmpty(), "删除后必须从内存注册中心移除");
        assertTrue(service.listAll().isEmpty(), "删除后列表不应再返回该版本");
        assertThrows(IllegalArgumentException.class, () -> service.delete(view.id()));
    }

    @Test
    /** 方法说明：已创建过流程实例的定义版本禁止删除，并保留启用状态与注册制品。 */
    void deleteDefinitionWithInstancesIsRejected() {
        StubDefinitionRepository repository = new StubDefinitionRepository();
        repository.instanceCount = 2L;
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        ProcessDefinitionService service = newService(repository, registry);
        var view = service.deploy(new com.workflow.api.dto.DeployProcessDefinitionRequest(
                "used-flow", "已使用流程", DEF_JSON));

        IllegalStateException error = assertThrows(IllegalStateException.class, () -> service.delete(view.id()));

        assertTrue(error.getMessage().contains("不能删除"), error.getMessage());
        assertEquals(1, repository.findById(view.id()).orElseThrow().getStatus());
        assertTrue(registry.find(view.id(), 1).isPresent(), "删除失败不得移除运行时注册制品");
    }

    @Test
    /** 方法说明：实例启动变更仍在 WAL 待刷盘窗口时，删除同样必须被拒绝（防止异步落库窗口误删）。 */
    void deleteDefinitionWithPendingInstanceStartIsRejected() {
        StubDefinitionRepository repository = new StubDefinitionRepository();
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        ProcessDefinitionService service = newService(repository, registry);
        var view = service.deploy(new com.workflow.api.dto.DeployProcessDefinitionRequest(
                "pending-flow", "启动中流程", DEF_JSON));
        PendingChangeStore pending = new PendingChangeStore();
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(9001L);
        changeSet.setInstanceStartChange(new InstanceStartChange(
                9001L, view.id(), 1, 88L, "RUNNING", Map.of(), LocalDateTime.now(), 9002L));
        pending.update(9001L, changeSet);
        service.setPendingChangeStore(pending);

        assertThrows(IllegalStateException.class, () -> service.delete(view.id()));
        assertEquals(1, repository.findById(view.id()).orElseThrow().getStatus());
    }

    @Test
    /** 方法说明：启用状态可切换；停用后仍在列表与注册中心中（历史实例可继续执行），删除后不可再改状态。 */
    void statusToggleControlsEnablementAndArchivedDefinitionIsImmutable() {
        StubDefinitionRepository repository = new StubDefinitionRepository();
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        ProcessDefinitionService service = newService(repository, registry);
        var view = service.deploy(new com.workflow.api.dto.DeployProcessDefinitionRequest(
                "toggle-flow", "启停流程", DEF_JSON));

        var disabled = service.updateStatus(view.id(), 0);
        assertEquals(0, disabled.status());
        assertEquals(0, service.listAll().getFirst().status(), "停用版本仍应显示在管理列表");
        assertTrue(registry.find(view.id(), 1).isPresent(), "停用不卸载注册制品，历史实例仍需继续执行");

        var enabled = service.updateStatus(view.id(), 1);
        assertEquals(1, enabled.status());

        service.delete(view.id());
        IllegalStateException archivedError = assertThrows(IllegalStateException.class,
                () -> service.updateStatus(view.id(), 0));
        assertTrue(archivedError.getMessage().contains("已删除"), archivedError.getMessage());
        assertThrows(IllegalArgumentException.class, () -> service.getById(view.id()));
    }

    /** 方法说明：构造使用 Stub 仓库、独立注册中心与递增 ID 的定义服务。 */
    private static ProcessDefinitionService newService(StubDefinitionRepository repository,
                                                       ProcessDefinitionRegistry registry) {
        return new ProcessDefinitionService(
                repository, registry, new JsonDefinitionCompiler(), new AtomicLong(5000L)::incrementAndGet);
    }

    /** 内存定义仓库替身：支持启用状态、归档删除、实例计数与版本推进。 */
    private static final class StubDefinitionRepository implements ProcessDefinitionRepository {
        private final Map<Long, ProcessDefinitionEntity> byId = new ConcurrentHashMap<>();
        private long instanceCount;

        /** 方法说明：保存定义实体。 */
        @Override
        public void save(ProcessDefinitionEntity entity) {
            byId.put(entity.getId(), entity);
        }

        /** 方法说明：按 ID 查询定义。 */
        @Override
        public Optional<ProcessDefinitionEntity> findById(Long id) {
            return Optional.ofNullable(byId.get(id));
        }

        /** 方法说明：按 key 与版本精确查询定义。 */
        @Override
        public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) {
            return byId.values().stream()
                    .filter(e -> keyName.equals(e.getKeyName()) && e.getVersion() == version)
                    .findFirst();
        }

        /** 方法说明：返回启用定义列表（启动引导口径）。 */
        @Override
        public List<ProcessDefinitionEntity> findAll() {
            return byId.values().stream().filter(e -> e.getStatus() == 1).toList();
        }

        /** 方法说明：返回未删除定义摘要列表（管理列表口径，含停用）。 */
        @Override
        public List<ProcessDefinitionEntity> findAllSummaries() {
            return byId.values().stream().filter(e -> e.getStatus() != 2).toList();
        }

        /** 方法说明：切换定义状态，已归档版本拒绝修改。 */
        @Override
        public boolean updateStatus(Long id, int status) {
            ProcessDefinitionEntity entity = byId.get(id);
            if (entity == null || entity.getStatus() == 2) {
                return false;
            }
            entity.setStatus(status);
            return true;
        }

        /** 方法说明：归档删除定义版本。 */
        @Override
        public boolean archive(Long id) {
            ProcessDefinitionEntity entity = byId.get(id);
            if (entity == null || entity.getStatus() == 2) {
                return false;
            }
            entity.setStatus(2);
            return true;
        }

        /** 方法说明：返回预置实例数量，用于模拟已创建过流程实例。 */
        @Override
        public long countInstances(Long processDefinitionId) {
            return instanceCount;
        }

        /** 方法说明：计算同 key 下一个版本号。 */
        @Override
        public int getNextVersion(String keyName) {
            return byId.values().stream()
                    .filter(e -> keyName.equals(e.getKeyName()))
                    .mapToInt(ProcessDefinitionEntity::getVersion)
                    .max().orElse(0) + 1;
        }
    }
}
