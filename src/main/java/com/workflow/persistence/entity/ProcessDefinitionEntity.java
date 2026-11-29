/** 模块说明：定义 DB 持久化 ProcessDefinition 实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * Entity mapped to process_definition database table.
 */
public class ProcessDefinitionEntity {
    private Long id;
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

    public ProcessDefinitionEntity() {
    }

    public ProcessDefinitionEntity(Long id, String keyName, String name, int version, String definitionJson, int status, LocalDateTime createdAt, LocalDateTime updatedAt) {
        this(id, keyName, name, version, null, null, definitionJson, status, createdAt, updatedAt);
    }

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

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getKeyName() {
        return keyName;
    }

    public void setKeyName(String keyName) {
        this.keyName = keyName;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(int version) {
        this.version = version;
    }

    public String getStartNodeKey() {
        return startNodeKey;
    }

    public void setStartNodeKey(String startNodeKey) {
        this.startNodeKey = startNodeKey;
    }

    public Integer getNodeCount() {
        return nodeCount;
    }

    public void setNodeCount(Integer nodeCount) {
        this.nodeCount = nodeCount;
    }

    public String getDefinitionJson() {
        return definitionJson;
    }

    public void setDefinitionJson(String definitionJson) {
        this.definitionJson = definitionJson;
    }

    public int getStatus() {
        return status;
    }

    public void setStatus(int status) {
        this.status = status;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(LocalDateTime updatedAt) {
        this.updatedAt = updatedAt;
    }
}
