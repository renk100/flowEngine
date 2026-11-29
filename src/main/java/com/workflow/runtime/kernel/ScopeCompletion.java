/** 模块说明：描述已完成子 Scope 及其父 Token，供持久化层执行汇聚。 */
package com.workflow.runtime.kernel;

/**
 * 子 Scope 完成事件；父节点是否推进由提交器结合编译制品和剩余子 Token 判定。
 *
 * 概念说明：当 Token 在非 ROOT 作用域（SUB_PROCESS / MULTI_INSTANCE）走到 END 节点时，
 * Kernel 在 dispatch 末尾生成此事件：tokenId 是已完成的子 Token，
 * parentTokenId 是父作用域 Token。持久化层据此知道"哪个子流程/实例结束了"。
 */
public record ScopeCompletion(long tokenId, long parentTokenId) {
    /** 方法说明：校验 Scope 完成事件中的 Token 关系。 */
    public ScopeCompletion {
        if (tokenId <= 0 || parentTokenId <= 0) {
            throw new IllegalArgumentException("tokenId and parentTokenId must be positive");
        }
    }
}
