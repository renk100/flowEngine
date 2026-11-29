/** 模块说明：定义 Token 的仓库边界。 */
package com.workflow.runtime.token;

import com.workflow.runtime.model.ExecutionToken;

import java.util.List;
import java.util.Optional;

/**
 * Repository boundary for ExecutionToken snapshots.
 *
 * 依赖说明：
 * - Workflow Kernel 依赖该接口，不直接依赖 MyBatis Mapper。
 * - LSN 随 Token 状态保存，供 WAL ChangeSet Replay 恢复路径使用；
 *   恢复时由 RecoveryOrchestrator 重放 WAL 中的 Token 快照，不依赖独立快照表。
 */
public interface ExecutionTokenRepository {

    /** 方法说明：保存或覆盖一个 Token 快照。 */
    void save(Long instanceId, long lastAppliedLsn, ExecutionToken token);

    /**
     * 仅当传入 LSN 比已保存快照更新时保存 Token。
     *
     * @return true 表示快照已写入，false 表示已存在更新版本或参数未推进状态
     */
    boolean saveIfNewer(Long instanceId, long lastAppliedLsn, ExecutionToken token);

    /** 方法说明：按 Token ID 查询存储快照。 */
    Optional<StoredExecutionToken> findById(Long tokenId);

    /** 方法说明：查询一个流程实例下的全部 Token 快照。 */
    List<StoredExecutionToken> findByInstanceId(Long instanceId);

    /** 方法说明：批量查询多个实例的 ExecutionToken 快照（任务列表批量反解节点 key 用）。
     * 默认返回空（内存/测试实现可不实现），生产 MyBatis 实现覆写为单条 IN 查询。 */
    default List<StoredExecutionToken> findByInstanceIds(List<Long> instanceIds) {
        return List.of();
    }
}
