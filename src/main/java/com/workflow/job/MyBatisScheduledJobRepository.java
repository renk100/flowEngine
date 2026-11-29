/** 模块说明：流程引擎源码文件 MyBatisScheduledJobRepository.java。 */
package com.workflow.job;

import com.workflow.persistence.entity.ScheduledJobEntity;
import com.workflow.persistence.mapper.ScheduledJobMapper;
import org.springframework.transaction.support.TransactionTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.List;

/**
 * Production scheduled job repository backed by MyBatis/MySQL.
 *
 * 依赖说明：
 * - selectDue 使用 CAS 两段式（无锁快照读 + status 条件抢占），多实例轮询不重复领取。
 * - 领取与置为运行中在同一事务内完成，避免领取后实例崩溃导致任务丢失。
 */
public class MyBatisScheduledJobRepository implements ScheduledJobRepository {
    private static final Logger log = LoggerFactory.getLogger(MyBatisScheduledJobRepository.class);
    private final ScheduledJobMapper mapper;
    private final TransactionTemplate transactionTemplate;

    /** 方法说明：初始化 `MyBatisScheduledJobRepository`，保存组件运行所需的依赖和初始状态。 */
    public MyBatisScheduledJobRepository(ScheduledJobMapper mapper, TransactionTemplate transactionTemplate) {
        this.mapper = mapper;
        this.transactionTemplate = transactionTemplate;
    }

    @Override
    /** 方法说明：事务内领取到期任务（CAS 两段式：无锁快照读 + status 条件抢占），返回实际领取的任务列表。
     * 多实例同时轮询同一到期窗口时，抢占失败（影响行数 < 候选数）则本轮放弃整批，
     * 下一轮重新快照读领取——被其他实例抢占的任务绝不会被本实例重复处理。 */
    public List<ScheduledJobEntity> selectDue(int limit, LocalDateTime now) {
        return transactionTemplate.execute(status -> {
            List<ScheduledJobEntity> due = mapper.selectDue(limit, now);
            if (due.isEmpty()) {
                return List.of();
            }
            List<Long> ids = due.stream().map(ScheduledJobEntity::getId).toList();
            int claimed = mapper.claimBatch(ids);
            if (claimed == ids.size()) {
                return due;
            }
            if (claimed == 0) {
                log.debug("调度任务到期候选已被其他实例抢占，本轮放弃 count={}", ids.size());
                return List.of();
            }
            log.warn("调度任务到期候选部分竞争 claimed={}/{}，本轮整批放弃，下一轮重新领取",
                    claimed, ids.size());
            return List.of();
        });
    }

    @Override
/** 方法说明：批量将后台任务标记为已完成，一条 SQL 更新多条。 */
public void markDoneBatch(List<Long> ids) {
        if (ids.isEmpty()) return;
        mapper.markDoneBatch(ids);
    }

    @Override
/** 方法说明：批量安排重试（共用一个下次执行时间），一条 SQL 更新多条。 */
    public void scheduleRetryBatch(List<Long> ids, LocalDateTime nextRetryAt) {
        if (ids.isEmpty()) return;
        mapper.scheduleRetryBatch(ids, nextRetryAt);
    }

    @Override
/** 方法说明：批量标记放弃，一条 SQL 更新多条。 */
    public void markAbandonedBatch(List<Long> ids) {
        if (ids.isEmpty()) return;
        mapper.markAbandonedBatch(ids);
    }

    @Override
    /** 方法说明：回收超时未完成的领取——节点在"领取后、执行完成前"崩溃的 RUNNING 任务
     * 重置为 PENDING，由后续轮询重新调度（attempt_count 回退，避免崩溃消耗重试次数）。 */
    public int reclaimStaleClaims(LocalDateTime staleBefore) {
        return mapper.reclaimStaleClaims(staleBefore);
    }

    @Override
/** 方法说明：将后台任务标记为已完成。 */
public void markDone(Long id) {
        mapper.markDone(id);
    }

    @Override
/** 方法说明：为可重试任务写入下一次执行时间和等待状态。 */
    public void scheduleRetry(Long id, LocalDateTime nextRetryAt) {
        mapper.scheduleRetry(id, nextRetryAt);
    }

    @Override
/** 方法说明：超过最大重试次数后，将后台任务标记为放弃。 */
public void markAbandoned(Long id) {
        mapper.markAbandoned(id);
    }
}