/** 模块说明：定义 Token 缓存接口。 */
package com.workflow.runtime.cache;

import com.workflow.runtime.model.ExecutionToken;

import java.util.Optional;

/**
 * Cache boundary for Token state.
 *
 * 依赖说明：
 * - 当前面向 L1 Worker Heap。
 * - 后续 L2 Redis / MemoryDB 可实现同一接口或组合扩展。
 */
public interface ExecutionTokenCache {

    /** 方法说明：写入或覆盖一个 Token 快照。 */
    void put(ExecutionToken token);

    /** 方法说明：以显式键写入快照——实例级命令（withdraw 等无 taskId）以 instanceId 为键
     * 复用本实例的Token 快照，避免每次命令都落 DB 查询；键与 Token ID 同为雪花 ID，无冲突。 */
    void put(long key, ExecutionToken token);

    /** 方法说明：按 Token ID 读取快照，命中时应刷新最近使用顺序。 */
    Optional<ExecutionToken> get(long tokenId);

    /** 方法说明：移除指定 Token 快照。 */
    void remove(long tokenId);

    /** 方法说明：返回当前缓存对象数量。 */
    int size();
}
