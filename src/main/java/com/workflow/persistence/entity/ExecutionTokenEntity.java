/** 模块说明：定义 Token 的持久化实体。 */
package com.workflow.persistence.entity;

import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.model.TokenState;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.List;

/**
 * MyBatis entity mapped to execution_token.
 *
 * 依赖说明：
 * - 使用 Jackson 序列化 childTokenIds 列表。
 * - 使用 token/model 包中的不可变 ExecutionToken 作为领域模型。
 */
public class ExecutionTokenEntity {
    private Long tokenId;
    private Long instanceId;
    private Long processDefId;
    private Integer definitionVersion;
    private Long parentTokenId;
    private String childTokenIdsJson;
    private String currentNodeKey;
    private String tokenState;
    private String scopeType;
    private Integer joinCounter;
    private Integer loopCounter;
    private Long lastAppliedLsn;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    /** 方法说明：把不可变 ExecutionToken 转换为数据库实体，保留实例和 LSN 元数据。 */
    public static ExecutionTokenEntity fromToken(
            Long instanceId,
            Long lastAppliedLsn,
            ExecutionToken token,
            ObjectMapper objectMapper) {
        if (token == null) {
            throw new IllegalArgumentException("token is required");
        }
        if (objectMapper == null) {
            throw new IllegalArgumentException("objectMapper is required");
        }
        ExecutionTokenEntity entity = new ExecutionTokenEntity();
        entity.setTokenId(token.tokenId());
        entity.setInstanceId(instanceId);
        entity.setProcessDefId(token.processDefId());
        entity.setDefinitionVersion(token.definitionVersion());
        entity.setParentTokenId(token.parentTokenId());
        entity.setChildTokenIdsJson(writeChildIds(token.childTokenIds(), objectMapper));
        entity.setCurrentNodeKey(token.currentNodeKey());
        entity.setTokenState(token.tokenState().name());
        entity.setScopeType(token.scopeType().name());
        entity.setJoinCounter(token.joinCounter());
        entity.setLoopCounter(token.loopCounter());
        entity.setLastAppliedLsn(lastAppliedLsn);
        return entity;
    }

    /** 方法说明：从数据库实体还原不可变 ExecutionToken 快照。 */
    public ExecutionToken toToken(ObjectMapper objectMapper) {
        if (objectMapper == null) {
            throw new IllegalArgumentException("objectMapper is required");
        }
        return new ExecutionToken(
                tokenId,
                parentTokenId,
                readChildIds(childTokenIdsJson, objectMapper),
                currentNodeKey,
                TokenState.valueOf(tokenState),
                ScopeType.valueOf(scopeType),
                joinCounter == null ? 0 : joinCounter,
                loopCounter == null ? 0 : loopCounter,
                processDefId,
                definitionVersion == null ? 0 : definitionVersion);
    }

    /** 方法说明：用结构化 JSON 库序列化子 Token 列表，避免手写拼接格式。 */
    private static String writeChildIds(List<Long> childTokenIds, ObjectMapper objectMapper) {
        try {
            return objectMapper.writeValueAsString(childTokenIds == null ? List.of() : childTokenIds);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Failed to serialize child token ids", error);
        }
    }

    /** 方法说明：用结构化 JSON 库解析子 Token 列表，坏快照直接拒绝恢复。 */
    private static List<Long> readChildIds(String raw, ObjectMapper objectMapper) {
        try {
            return objectMapper.readValue(raw == null || raw.isBlank() ? "[]" : raw, new TypeReference<>() {
            });
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Failed to deserialize child token ids", error);
        }
    }

    /** 方法说明：读取对象的 `tokenId` 属性，向调用方提供当前运行时数据。 */
    public Long getTokenId() { return tokenId; }
    /** 方法说明：更新对象的 `tokenId` 属性，保持后续处理使用最新运行时数据。 */
    public void setTokenId(Long tokenId) { this.tokenId = tokenId; }
    /** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时数据。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    /** 方法说明：读取对象的 `processDefId` 属性，向调用方提供当前运行时数据。 */
    public Long getProcessDefId() { return processDefId; }
    /** 方法说明：更新对象的 `processDefId` 属性，保持后续处理使用最新运行时数据。 */
    public void setProcessDefId(Long processDefId) { this.processDefId = processDefId; }
    /** 方法说明：读取对象的 `definitionVersion` 属性，向调用方提供当前运行时数据。 */
    public Integer getDefinitionVersion() { return definitionVersion; }
    /** 方法说明：更新对象的 `definitionVersion` 属性，保持后续处理使用最新运行时数据。 */
    public void setDefinitionVersion(Integer definitionVersion) { this.definitionVersion = definitionVersion; }
    /** 方法说明：读取对象的 `parentTokenId` 属性，向调用方提供当前运行时数据。 */
    public Long getParentTokenId() { return parentTokenId; }
    /** 方法说明：更新对象的 `parentTokenId` 属性，保持后续处理使用最新运行时状态。 */
    public void setParentTokenId(Long parentTokenId) { this.parentTokenId = parentTokenId; }
    /** 方法说明：读取对象的 `childTokenIdsJson` 属性，向调用方提供当前运行时数据。 */
    public String getChildTokenIdsJson() { return childTokenIdsJson; }
    /** 方法说明：更新对象的 `childTokenIdsJson` 属性，保持后续处理使用最新运行时状态。 */
    public void setChildTokenIdsJson(String childTokenIdsJson) { this.childTokenIdsJson = childTokenIdsJson; }
    /** 方法说明：读取对象的 `currentNodeKey` 属性，向调用方提供当前运行时数据。 */
    public String getCurrentNodeKey() { return currentNodeKey; }
    /** 方法说明：更新对象的 `currentNodeKey` 属性，保持后续处理使用最新运行时状态。 */
    public void setCurrentNodeKey(String currentNodeKey) { this.currentNodeKey = currentNodeKey; }
    /** 方法说明：读取对象的 `tokenState` 属性，向调用方提供当前运行时数据。 */
    public String getTokenState() { return tokenState; }
    /** 方法说明：更新对象的 `tokenState` 属性，保持后续处理使用最新运行时状态。 */
    public void setTokenState(String tokenState) { this.tokenState = tokenState; }
    /** 方法说明：读取对象的 `scopeType` 属性，向调用方提供当前运行时数据。 */
    public String getScopeType() { return scopeType; }
    /** 方法说明：更新对象的 `scopeType` 属性，保持后续处理使用最新运行时状态。 */
    public void setScopeType(String scopeType) { this.scopeType = scopeType; }
    /** 方法说明：读取对象的 `joinCounter` 属性，向调用方提供当前运行时数据。 */
    public Integer getJoinCounter() { return joinCounter; }
    /** 方法说明：更新对象的 `joinCounter` 属性，保持后续处理使用最新运行时状态。 */
    public void setJoinCounter(Integer joinCounter) { this.joinCounter = joinCounter; }
    /** 方法说明：读取对象的 `loopCounter` 属性，向调用方提供当前运行时数据。 */
    public Integer getLoopCounter() { return loopCounter; }
    /** 方法说明：更新对象的 `loopCounter` 属性，保持后续处理使用最新运行时状态。 */
    public void setLoopCounter(Integer loopCounter) { this.loopCounter = loopCounter; }
    /** 方法说明：读取对象的 `lastAppliedLsn` 属性，向调用方提供当前运行时数据。 */
    public Long getLastAppliedLsn() { return lastAppliedLsn; }
    /** 方法说明：更新对象的 `lastAppliedLsn` 属性，保持后续处理使用最新运行时状态。 */
    public void setLastAppliedLsn(Long lastAppliedLsn) { this.lastAppliedLsn = lastAppliedLsn; }
    /** 方法说明：读取对象的 `createdAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：更新对象的 `createdAt` 属性，保持后续处理使用最新运行时状态。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    /** 方法说明：读取对象的 `updatedAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    /** 方法说明：更新对象的 `updatedAt` 属性，保持后续处理使用最新运行时状态。 */
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
