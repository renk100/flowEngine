/** 模块说明：定义流程定义存储边界接口。 */
package com.workflow.definition.repository;

import com.workflow.persistence.entity.ProcessDefinitionEntity;

import java.util.List;
import java.util.Optional;

/**
 * Repository boundary for ProcessDefinition storage.
 */
public interface ProcessDefinitionRepository {

    /** 方法说明：保存或更新流程定义版本，供发布服务写入不可变编译输入。 */
    void save(ProcessDefinitionEntity entity);

    /** 方法说明：按流程定义 ID 查询定义实体。 */
    Optional<ProcessDefinitionEntity> findById(Long id);

    /** 方法说明：按业务 key 和版本精确查询定义，禁止跨版本回退。 */
    Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version);

    /** 方法说明：按业务 key 查询最新已启用版本定义，供子流程静态 key 解析。 */
    default Optional<ProcessDefinitionEntity> findLatestActiveByKey(String keyName) {
        return Optional.empty();
    }

    /** 方法说明：更新流程定义启用状态（0=停用，1=启用），仅允许对未删除版本操作。 */
    default boolean updateStatus(Long id, int status) {
        return false;
    }

    /** 方法说明：归档删除流程定义版本（status=2），仅用于从未创建过流程实例的版本。 */
    default boolean archive(Long id) {
        return false;
    }

    /** 方法说明：统计指定流程定义版本创建过的流程实例数量，用于删除保护。 */
    default long countInstances(Long processDefinitionId) {
        return 0L;
    }

    /** 方法说明：查询全部已持久化流程定义，供启动引导加载注册表。 */
    List<ProcessDefinitionEntity> findAll();

    /** 方法说明：列表轻量查询（不拉取大字段 definitionJson，免除逐条 JSON 解析开销）。 */
    default List<ProcessDefinitionEntity> findAllSummaries() {
        return findAll();
    }

    /** 方法说明：读取业务 key 的最大版本并返回下一个可发布版本号。 */
    int getNextVersion(String keyName);
}
