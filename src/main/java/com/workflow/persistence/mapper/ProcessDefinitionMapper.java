/** 模块说明：定义 ProcessDefinition 数据库 Mapper。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.ProcessDefinitionEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;
import java.util.Optional;

/**
 * MyBatis mapper for process_definition table.
 */
@Mapper
public interface ProcessDefinitionMapper {

    @Insert("""
            INSERT INTO process_definition(id, tenant_id, key_name, name, version, start_node_key, node_count, definition_json, status, created_at, updated_at)
            VALUES(#{id}, #{tenantId}, #{keyName}, #{name}, #{version}, #{startNodeKey}, COALESCE(#{nodeCount}, 0), #{definitionJson}, #{status}, #{createdAt}, #{updatedAt})
            ON DUPLICATE KEY UPDATE name = VALUES(name), start_node_key = VALUES(start_node_key), node_count = VALUES(node_count), definition_json = VALUES(definition_json), status = VALUES(status), updated_at = VALUES(updated_at)
            """)
    /** 方法说明：按定义 ID 幂等写入流程定义及其版本制品。 */
    int insertOrUpdate(ProcessDefinitionEntity entity);

    @Select("""
            SELECT id, key_name AS keyName, name, version, start_node_key AS startNodeKey, node_count AS nodeCount,
                   definition_json AS definitionJson, status, created_at AS createdAt, updated_at AS updatedAt
            FROM process_definition
            WHERE id = #{id} AND tenant_id = #{tenantId}
            """)
    /** 方法说明：按流程定义 ID 查询单个定义。 */
    Optional<ProcessDefinitionEntity> findById(@Param("id") Long id, @Param("tenantId") String tenantId);

    @Select("""
            SELECT id, key_name AS keyName, name, version, start_node_key AS startNodeKey, node_count AS nodeCount,
                   definition_json AS definitionJson, status, created_at AS createdAt, updated_at AS updatedAt
            FROM process_definition
            WHERE tenant_id = #{tenantId} AND key_name = #{keyName} AND version = #{version}
            """)
    /** 方法说明：按业务 key 和版本精确查询，禁止回退到其他版本。 */
    Optional<ProcessDefinitionEntity> findByKeyAndVersion(@Param("keyName") String keyName, @Param("version") int version,
                                                           @Param("tenantId") String tenantId);

    @Select("""
            SELECT id, key_name AS keyName, name, version, start_node_key AS startNodeKey, node_count AS nodeCount,
                   definition_json AS definitionJson, status, created_at AS createdAt, updated_at AS updatedAt
            FROM process_definition
            WHERE tenant_id = #{tenantId} AND key_name = #{keyName} AND status = 1
            ORDER BY version DESC
            LIMIT 1
            """)
    /** 方法说明：按业务 key 查询最新已启用版本定义，供子流程静态 key 解析。 */
    Optional<ProcessDefinitionEntity> findLatestActiveByKey(@Param("keyName") String keyName, @Param("tenantId") String tenantId);

    @org.apache.ibatis.annotations.Update("UPDATE process_definition SET status = #{status}, updated_at = CURRENT_TIMESTAMP WHERE id = #{id} AND tenant_id=#{tenantId} AND status IN (0, 1)")
    /** 方法说明：切换流程定义启用状态（0=停用，1=启用），已删除/归档版本不可修改。 */
    int updateStatus(@Param("id") Long id, @Param("status") int status, @Param("tenantId") String tenantId);

    @org.apache.ibatis.annotations.Update("UPDATE process_definition SET status = 2, updated_at = CURRENT_TIMESTAMP WHERE id = #{id} AND tenant_id=#{tenantId} AND status IN (0, 1)")
    /** 方法说明：删除流程定义版本（归档为 status=2，保留版本号单调递增与审计追溯）。 */
    int archive(@Param("id") Long id, @Param("tenantId") String tenantId);

    @Select("SELECT COUNT(*) FROM process_instance WHERE process_def_id = #{id} AND tenant_id=#{tenantId}")
    /** 方法说明：统计指定流程定义版本是否创建过流程实例，用于删除保护。 */
    long countInstances(@Param("id") Long id, @Param("tenantId") String tenantId);

    @Select("""
            SELECT id, key_name AS keyName, name, version, start_node_key AS startNodeKey, node_count AS nodeCount,
                   definition_json AS definitionJson, status, created_at AS createdAt, updated_at AS updatedAt
            FROM process_definition
            WHERE tenant_id = #{tenantId} AND status = 1
            ORDER BY created_at DESC
            """)
    /** 方法说明：查询全部启用流程定义，供启动引导编译并注册；停用定义由注册中心缓存兜底加载器按需恢复。 */
    List<ProcessDefinitionEntity> findAll(@Param("tenantId") String tenantId);

    @Select("""
            SELECT id, key_name AS keyName, name, version, start_node_key AS startNodeKey, node_count AS nodeCount,
                   status, created_at AS createdAt, updated_at AS updatedAt
            FROM process_definition
            WHERE tenant_id = #{tenantId} AND status IN (0, 1)
            ORDER BY created_at DESC, id DESC
            """)
    /** 方法说明：列表轻量查询（含已停用版本，不读取大字段 definition_json）。 */
    List<ProcessDefinitionEntity> findAllSummaries(@Param("tenantId") String tenantId);

    @Select("""
            SELECT MAX(version) FROM process_definition WHERE key_name = #{keyName} AND tenant_id=#{tenantId}
            """)
    /** 方法说明：读取业务 key 的最大版本，用于部署时分配新版本号。 */
    Integer findMaxVersionByKey(@Param("keyName") String keyName, @Param("tenantId") String tenantId);
}
