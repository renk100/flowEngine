/** 模块说明：实现基于 MyBatis 的 Token 仓库适配。 */
package com.workflow.runtime.token;

import com.workflow.persistence.entity.ExecutionTokenEntity;
import com.workflow.persistence.mapper.ExecutionTokenMapper;
import com.workflow.runtime.model.ExecutionToken;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Optional;
import org.springframework.dao.DuplicateKeyException;

/**
 * MyBatis-backed Token repository.
 *
 * 依赖说明：
 * - 依赖 ExecutionTokenMapper 执行 SQL。
 * - 依赖 ObjectMapper 复用 Entity 内部的 childTokenIds JSON 转换。
 */
public class MyBatisExecutionTokenRepository implements ExecutionTokenRepository {
    private final ExecutionTokenMapper mapper;
    private final ObjectMapper objectMapper;

    /** 方法说明：注入 Mapper 和 JSON 映射器，创建数据库仓库适配。 */
    public MyBatisExecutionTokenRepository(ExecutionTokenMapper mapper, ObjectMapper objectMapper) {
        if (mapper == null) {
            throw new IllegalArgumentException("mapper is required");
        }
        if (objectMapper == null) {
            throw new IllegalArgumentException("objectMapper is required");
        }
        this.mapper = mapper;
        this.objectMapper = objectMapper;
    }

    /** 方法说明：保存 ExecutionToken 快照；存在则更新，不存在则插入。 */
    @Override
    public void save(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
        ExecutionTokenEntity entity = ExecutionTokenEntity.fromToken(instanceId, lastAppliedLsn, token, objectMapper);
        if (mapper.updateSnapshot(entity) == 0) {
            mapper.insert(entity);
        }
    }

    /** 方法说明：使用 LSN 乐观条件保存快照，拒绝旧命令覆盖新状态。 */
    @Override
    public boolean saveIfNewer(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
        ExecutionTokenEntity entity = ExecutionTokenEntity.fromToken(instanceId, lastAppliedLsn, token, objectMapper);
        if (mapper.updateSnapshotIfLsnIsNewer(entity) > 0) {
            return true;
        }
        if (mapper.selectById(token.tokenId()) != null) {
            return false;
        }
        try {
            mapper.insert(entity);
            return true;
        } catch (DuplicateKeyException duplicate) {
            return false;
        }
    }

    /** 方法说明：按 Token ID 查询数据库快照。 */
    @Override
    public Optional<StoredExecutionToken> findById(Long tokenId) {
        return Optional.ofNullable(mapper.selectById(tokenId))
                .map(this::toStored);
    }

    /** 方法说明：按流程实例查询数据库中的全部 ExecutionToken 快照。 */
    @Override
    public List<StoredExecutionToken> findByInstanceId(Long instanceId) {
        return mapper.selectByInstanceId(instanceId).stream()
                .map(this::toStored)
                .toList();
    }

    @Override
    /** 方法说明：批量按实例查询 ExecutionToken 快照——单条 IN 查询替代逐实例查询（消除 N+1）。 */
    public List<StoredExecutionToken> findByInstanceIds(List<Long> instanceIds) {
        if (instanceIds == null || instanceIds.isEmpty()) {
            return List.of();
        }
        return mapper.selectByInstanceIds(instanceIds).stream()
                .map(this::toStored)
                .toList();
    }

    /** 方法说明：将数据库实体转换为带 LSN 元数据的领域快照。 */
    private StoredExecutionToken toStored(ExecutionTokenEntity entity) {
        return new StoredExecutionToken(
                entity.getInstanceId(),
                entity.getLastAppliedLsn() == null ? 0L : entity.getLastAppliedLsn(),
                entity.toToken(objectMapper),
                entity.getUpdatedAt());
    }
}
