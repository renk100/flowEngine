/** 模块说明：实现默认 Token 管理器。 */
package com.workflow.runtime.token;

import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ScopeType;

import java.util.List;
import java.util.function.LongSupplier;

/**
 * Default in-memory ExecutionToken manager.
 *
 * 概念说明：ExecutionTokenManager 接口的默认内存实现——"Token 树的手术刀"：
 * - fork：为每个目标节点创建子 Token（继承父 scopeType），父 Token 快照追加 childTokenIds；
 * - merge：取第一个子 Token 的父 ID 和 scopeType，生成一个全新的目标 Token（Join 汇聚结果）；
 * - spawnScope：为 SubProcess / MultiInstance 创建 scopeType 绑定的子 Token；
 * - 所有操作基于不可变 ExecutionToken，生成新快照，原对象不变。
 */
public class DefaultExecutionTokenManager implements ExecutionTokenManager {
    private final LongSupplier idGenerator;

    /** 方法说明：初始化 ExecutionTokenManager 并注入 Token ID 生成器。 */
    public DefaultExecutionTokenManager(LongSupplier idGenerator) {
        if (idGenerator == null) {
            throw new IllegalArgumentException("idGenerator is required");
        }
        this.idGenerator = idGenerator;
    }

    /** 方法说明：创建根 Token。 */
    @Override
    public ExecutionToken startRoot(String startNodeKey) {
        return ExecutionToken.root(idGenerator.getAsLong(), startNodeKey);
    }

    /** 方法说明：为每个目标节点创建子 Token，并返回更新后的父 Token 快照。 */
    @Override
    public ForkResult fork(ExecutionToken parent, List<String> targetNodeKeys) {
        return fork(parent, targetNodeKeys, null);
    }

    /** 方法说明：按指定作用域派生并行子 Token，避免 MultiInstance 与普通网关分支混用。 */
    @Override
    public ForkResult fork(ExecutionToken parent, List<String> targetNodeKeys, ScopeType scopeType) {
        if (parent == null) {
            throw new IllegalArgumentException("parent is required");
        }
        ScopeType childScope = scopeType == null ? parent.scopeType() : scopeType;
        List<ExecutionToken> children = (targetNodeKeys == null ? List.<String>of() : targetNodeKeys).stream()
                .map(targetNodeKey -> ExecutionToken.child(idGenerator.getAsLong(), parent.tokenId(),
                        targetNodeKey, childScope, parent.processDefId(), parent.definitionVersion()))
                .toList();
        return new ForkResult(
                parent.withChildren(children.stream().map(ExecutionToken::tokenId).toList()),
                children);
    }

    /** 方法说明：移动 Token 到目标节点，保持原 ExecutionToken 不变。 */
    @Override
    public ExecutionToken move(ExecutionToken token, String targetNodeKey) {
        if (token == null) {
            throw new IllegalArgumentException("token is required");
        }
        return token.moveTo(targetNodeKey);
    }

    /** 方法说明：汇聚分支 Token，生成目标节点的新 Token。 */
    @Override
    public ExecutionToken merge(List<ExecutionToken> childTokens, String targetNodeKey) {
        if (childTokens == null || childTokens.isEmpty()) {
            throw new IllegalArgumentException("childTokens is required for merge");
        }
        Long parentId = childTokens.getFirst().parentTokenId();
        // 单分支直通 Join（排他分支汇聚）Token 无父 Token，回退为自身 tokenId 保持血缘连续
        if (parentId == null) {
            parentId = childTokens.getFirst().tokenId();
        }
        ScopeType scopeType = childTokens.getFirst().scopeType();
        return ExecutionToken.child(idGenerator.getAsLong(), parentId, targetNodeKey, scopeType,
                childTokens.getFirst().processDefId(), childTokens.getFirst().definitionVersion());
    }

    /** 方法说明：为特定作用域（如 SubProcess / MultiInstance）创建 Scope 绑定的 Token。 */
    @Override
    public ExecutionToken spawnScope(ExecutionToken parent, ScopeType scopeType, String startNodeKey) {
        if (parent == null) {
            throw new IllegalArgumentException("parent is required");
        }
        return ExecutionToken.child(idGenerator.getAsLong(), parent.tokenId(), startNodeKey, scopeType,
                parent.processDefId(), parent.definitionVersion());
    }
}
