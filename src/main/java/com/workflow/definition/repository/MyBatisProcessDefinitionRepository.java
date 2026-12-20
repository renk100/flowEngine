/** 模块说明：基于 MyBatis Mapper 实现 DB 版 ProcessDefinition 仓库。 */
package com.workflow.definition.repository;

import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.mapper.ProcessDefinitionMapper;
import com.workflow.tenant.TenantContext;

import java.util.List;
import java.util.Optional;

/**
 * DB-backed repository for ProcessDefinition.
 */
public class MyBatisProcessDefinitionRepository implements ProcessDefinitionRepository {
    private final ProcessDefinitionMapper mapper;

    /** 方法说明：注入流程定义 Mapper，校验非空后保存依赖。 */
    public MyBatisProcessDefinitionRepository(ProcessDefinitionMapper mapper) {
        if (mapper == null) {
            throw new IllegalArgumentException("mapper is required");
        }
        this.mapper = mapper;
    }

    @Override
    /** 方法说明：委托 Mapper 幂等保存流程定义实体。 */
    public void save(ProcessDefinitionEntity entity) {
        mapper.insertOrUpdate(entity);
    }

    @Override
    /** 方法说明：按 ID 查询流程定义，不存在时返回 Optional.empty。 */
    public Optional<ProcessDefinitionEntity> findById(Long id) {
        return mapper.findById(id, TenantContext.currentOrLegacy());
    }

    @Override
    /** 方法说明：按 key/version 精确查询流程定义，避免使用错误版本执行。 */
    public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) {
        return mapper.findByKeyAndVersion(keyName, version, TenantContext.currentOrLegacy());
    }

    @Override
    /** 方法说明：按业务 key 查询最新已启用版本定义，供子流程静态 key 解析。 */
    public Optional<ProcessDefinitionEntity> findLatestActiveByKey(String keyName) {
        return mapper.findLatestActiveByKey(keyName, TenantContext.currentOrLegacy());
    }

    @Override
    /** 方法说明：委托 Mapper 切换流程定义启用状态。 */
    public boolean updateStatus(Long id, int status) {
        return mapper.updateStatus(id, status, TenantContext.currentOrLegacy()) > 0;
    }

    @Override
    /** 方法说明：委托 Mapper 归档删除流程定义版本。 */
    public boolean archive(Long id) {
        return mapper.archive(id, TenantContext.currentOrLegacy()) > 0;
    }

    @Override
    /** 方法说明：查询该流程定义版本创建过的实例数量。 */
    public long countInstances(Long processDefinitionId) {
        return mapper.countInstances(processDefinitionId, TenantContext.currentOrLegacy());
    }

    @Override
    /** 方法说明：读取全部流程定义，供启动阶段逐条编译和注册。 */
    public List<ProcessDefinitionEntity> findAll() {
        return mapper.findAll(TenantContext.currentOrLegacy());
    }

    @Override
    /** 方法说明：列表轻量查询——不读取 definition_json，直读冗余摘要列。 */
    public List<ProcessDefinitionEntity> findAllSummaries() {
        return mapper.findAllSummaries(TenantContext.currentOrLegacy());
    }

    @Override
    /** 方法说明：根据数据库最大版本计算下一发布版本。 */
    public int getNextVersion(String keyName) {
        Integer max = mapper.findMaxVersionByKey(keyName, TenantContext.currentOrLegacy());
        return (max == null ? 0 : max) + 1;
    }
}
