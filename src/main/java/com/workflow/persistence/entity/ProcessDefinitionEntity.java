/** 模块说明：定义 DB 持久化 ProcessDefinition 实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * Entity mapped to process_definition database table.
 */
public class ProcessDefinitionEntity {
    private Long id;
    /** 所属租户；共享表模式下流程定义的一级隔离键。 */
    private String tenantId;
    private String keyName;
    private String name;
    private int version;
    /** 起始节点 Key（冗余自 definitionJson，供定义列表免解析直读）。 */
    private String startNodeKey;
    /** 节点数量（冗余自 definitionJson，供定义列表免解析直读）。 */
    private Integer nodeCount;
    private String definitionJson;
    private int status;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    /** 方法说明：创建空的流程定义实体，供 MyBatis 反射填充字段。 */
    public ProcessDefinitionEntity() {
    }

    /** 方法说明：以旧版字段创建流程定义实体（不含起始节点与节点数）。 */
    public ProcessDefinitionEntity(Long id, String keyName, String name, int version, String definitionJson, int status, LocalDateTime createdAt, LocalDateTime updatedAt) {
        this(id, keyName, name, version, null, null, definitionJson, status, createdAt, updatedAt);
    }

    /** 方法说明：以完整字段创建流程定义实体。 */
    public ProcessDefinitionEntity(Long id, String keyName, String name, int version, String startNodeKey,
                                   Integer nodeCount, String definitionJson, int status,
                                   LocalDateTime createdAt, LocalDateTime updatedAt) {
        this.id = id;
        this.keyName = keyName;
        this.name = name;
        this.version = version;
        this.startNodeKey = startNodeKey;
        this.nodeCount = nodeCount;
        this.definitionJson = definitionJson;
        this.status = status;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    /** 方法说明：获取流程定义主键。 */
    public Long getId() {
        return id;
    }

    /** 方法说明：设置流程定义主键。 */
    public void setId(Long id) {
        this.id = id;
    }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }

    /** 方法说明：获取流程定义 Key。 */
    public String getKeyName() {
        return keyName;
    }

    /** 方法说明：设置流程定义 Key。 */
    public void setKeyName(String keyName) {
        this.keyName = keyName;
    }

    /** 方法说明：获取流程定义名称。 */
    public String getName() {
        return name;
    }

    /** 方法说明：设置流程定义名称。 */
    public void setName(String name) {
        this.name = name;
    }

    /** 方法说明：获取版本号。 */
    public int getVersion() {
        return version;
    }

    /** 方法说明：设置版本号。 */
    public void setVersion(int version) {
        this.version = version;
    }

    /** 方法说明：获取起始节点 Key。 */
    public String getStartNodeKey() {
        return startNodeKey;
    }

    /** 方法说明：设置起始节点 Key。 */
    public void setStartNodeKey(String startNodeKey) {
        this.startNodeKey = startNodeKey;
    }

    /** 方法说明：获取节点数量。 */
    public Integer getNodeCount() {
        return nodeCount;
    }

    /** 方法说明：设置节点数量。 */
    public void setNodeCount(Integer nodeCount) {
        this.nodeCount = nodeCount;
    }

    /** 方法说明：获取流程定义 JSON。 */
    public String getDefinitionJson() {
        return definitionJson;
    }

    /** 方法说明：设置流程定义 JSON。 */
    public void setDefinitionJson(String definitionJson) {
        this.definitionJson = definitionJson;
    }

    /** 方法说明：获取状态码。 */
    public int getStatus() {
        return status;
    }

    /** 方法说明：设置状态码。 */
    public void setStatus(int status) {
        this.status = status;
    }

    /** 方法说明：获取创建时间。 */
    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    /** 方法说明：设置创建时间。 */
    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    /** 方法说明：获取更新时间。 */
    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }

    /** 方法说明：设置更新时间。 */
    public void setUpdatedAt(LocalDateTime updatedAt) {
        this.updatedAt = updatedAt;
    }
}
