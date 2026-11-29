/** 模块说明：定义 ExecutionToken 生命周期管理接口。 */
package com.workflow.runtime.token;

import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ScopeType;

import java.util.List;

/**
 * Manages the ExecutionToken tree lifecycle.
 *
 * 概念说明：ExecutionTokenManager 是"Token 树的手术刀"——Kernel 不亲自实现 Token 树操作，
 * 全部委托给它：
 * - startRoot：创建根 Token。
 * - fork：一父生多子（并行分支），返回更新后的父 Token（带 childTokenIds）+ 子 Token 列表。
 * - move：Token 单步移动。
 * - merge：多分支 Token 汇聚为一个全新的目标 Token（Join 完成时）。
 * - spawnScope：创建子作用域 Token（子流程 / 多实例）。
 */
public interface ExecutionTokenManager {

    /** 方法说明：创建流程实例根 Token。 */
    ExecutionToken startRoot(String startNodeKey);

    /** 方法说明：从父 Token 派生多个子 Token，并返回更新后的父 Token。 */
    ForkResult fork(ExecutionToken parent, List<String> targetNodeKeys);

    /** 方法说明：按指定作用域派生子 Token；默认保持旧分支作用域以兼容已有实现。 */
    default ForkResult fork(ExecutionToken parent, List<String> targetNodeKeys, ScopeType scopeType) {
        return fork(parent, targetNodeKeys);
    }

    /** 方法说明：将 Token 移动到执行图中的目标节点。 */
    ExecutionToken move(ExecutionToken token, String targetNodeKey);

    /** 方法说明：将多个分支 Token 汇聚为一个全新的目标 Token。 */
    ExecutionToken merge(List<ExecutionToken> childTokens, String targetNodeKey);

    /** 方法说明：为指定作用域类型创建子 Scope Token。 */
    ExecutionToken spawnScope(ExecutionToken parent, ScopeType scopeType, String startNodeKey);
}
