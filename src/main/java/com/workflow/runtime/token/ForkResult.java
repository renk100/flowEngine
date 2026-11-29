/** 模块说明：定义 Token Fork 操作的不可变结果。 */
package com.workflow.runtime.token;

import com.workflow.runtime.model.ExecutionToken;

import java.util.List;

/**
 * Result of forking an ExecutionToken.
 *
 * 依赖说明：
 * - parent 是写入 childTokenIds 后的新父 Token 快照。
 * - children 是新创建的分支 Token。
 */
public record ForkResult(ExecutionToken parent, List<ExecutionToken> children) {

    /** 方法说明：复制子 Token 列表，保证 Fork 结果不可变。 */
    public ForkResult {
        if (parent == null) {
            throw new IllegalArgumentException("parent is required");
        }
        children = List.copyOf(children == null ? List.of() : children);
    }
}
