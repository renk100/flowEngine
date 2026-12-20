/** 模块说明：流程引擎源码文件 JobSchedulerTest.java。 */
package com.workflow.job;

import com.workflow.common.enums.JobStatus;
import com.workflow.persistence.entity.ScheduledJobEntity;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class JobSchedulerTest {

    @Test
    /** 方法说明：验证 `dueSuccessfulJobIsMarkedDone` 场景下的业务结果和边界行为。 */
    void dueSuccessfulJobIsMarkedDone() {
        InMemoryScheduledJobRepository repository = new InMemoryScheduledJobRepository(job(1L, "TIMEOUT", 0, 3));
        JobScheduler scheduler = new JobScheduler(repository, Map.of("TIMEOUT", ignored -> JobResult.success()));

        scheduler.pollOnce(10);

        assertEquals(JobStatus.DONE.code, repository.jobs.get(0).getStatus());
    }

    @Test
    /** 方法说明：验证 `failingJobRetriesBeforeMaxAttemptsAndThenAbandons` 场景下的业务结果和边界行为。 */
    void failingJobRetriesBeforeMaxAttemptsAndThenAbandons() {
        InMemoryScheduledJobRepository repository = new InMemoryScheduledJobRepository(job(1L, "TIMEOUT", 0, 1));
        JobScheduler scheduler = new JobScheduler(repository, Map.of("TIMEOUT", ignored -> JobResult.failure()));

        scheduler.pollOnce(10);
        assertEquals(JobStatus.RETRY_WAIT.code, repository.jobs.get(0).getStatus());

        repository.jobs.get(0).setStatus(JobStatus.PENDING.code);
        repository.jobs.get(0).setNextRetryAt(LocalDateTime.now().minusSeconds(1));
        scheduler.pollOnce(10);

        assertEquals(JobStatus.ABANDONED.code, repository.jobs.get(0).getStatus());
    }

    @Test
    /** 方法说明：领取后崩溃的 RUNNING 残留（超租约）必须被回收并重新调度——
     * 修复"任务永久卡 RUNNING"的缺陷（多节点/崩溃恢复维度）。 */
    void reclaimsStaleRunningJobAndReschedules() {
        InMemoryScheduledJobRepository repository = new InMemoryScheduledJobRepository(job(1L, "TIMEOUT", 0, 3));
        ScheduledJobEntity running = repository.jobs.get(0);
        // 模拟节点 A 领取后崩溃：RUNNING 且 claimed_at 已是 1 小时前
        running.setStatus(JobStatus.RUNNING.code);
        running.setClaimedAt(LocalDateTime.now().minusHours(1));
        JobScheduler scheduler = new JobScheduler(repository,
                Map.of("TIMEOUT", ignored -> JobResult.success()), 60L);

        scheduler.pollOnce(10);

        assertEquals(JobStatus.DONE.code, repository.jobs.get(0).getStatus(),
                "超时残留应被回收并在本轮重新调度执行完成");
    }

    /** 方法说明：验证 `job` 场景下的业务结果和边界行为。 */
    @Test
    /** 方法说明：多节点部署下非归属实例的超时任务必须跳过（不执行也不标终态），
     * 留给 owner 节点下一轮领取——否则命令被 WF-3102 拒绝后重试耗尽会丢失超时。 */
    void skipsJobsOwnedByOtherNodes() {
        var ownership = new com.workflow.runtime.ownership.ModuloShardOwnership(4096, 1, 2);
        long foreign = 1L;
        while (ownership.isLocalOwner(foreign)) foreign++;
        ScheduledJobEntity foreignJob = job(1L, "TIMEOUT", 0, 3);
        foreignJob.setPayloadJson("{\"instanceId\":" + foreign + "}");
        InMemoryScheduledJobRepository repository = new InMemoryScheduledJobRepository(foreignJob);
        JobScheduler scheduler = new JobScheduler(repository, Map.of("TIMEOUT", ignored -> JobResult.success()));
        scheduler.setOwnershipFilter(ownership, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());

        scheduler.pollOnce(10);

        assertEquals(JobStatus.PENDING.code, repository.jobs.get(0).getStatus(),
                "非归属超时任务不得被本节点执行或标记终态");
    }

    /** 方法说明：构造调度任务测试实体（指定主键、类型、已尝试次数与上限）。 */
    private static ScheduledJobEntity job(Long id, String type, int attempts, int maxAttempts) {
        ScheduledJobEntity job = new ScheduledJobEntity();
        job.setId(id);
        job.setJobType(type);
        job.setStatus(JobStatus.PENDING.code);
        job.setAttemptCount(attempts);
        job.setMaxAttempts(maxAttempts);
        job.setScheduledAt(LocalDateTime.now().minusSeconds(1));
        return job;
    }

    private static class InMemoryScheduledJobRepository implements ScheduledJobRepository {
        private final List<ScheduledJobEntity> jobs = new ArrayList<>();

/** 方法说明：初始化 `InMemoryScheduledJobRepository`，保存组件运行所需的依赖和初始状态。 */
        private InMemoryScheduledJobRepository(ScheduledJobEntity job) {
            jobs.add(job);
        }

        @Override
/** 方法说明：查询当前时间之前到期且可处理的后台任务。 */
public List<ScheduledJobEntity> selectDue(int limit, LocalDateTime now) {
            return jobs.stream()
                    .filter(job -> job.getStatus() == JobStatus.PENDING.code || job.getStatus() == JobStatus.RETRY_WAIT.code)
                    .filter(job -> !job.getScheduledAt().isAfter(now))
                    .filter(job -> job.getNextRetryAt() == null || !job.getNextRetryAt().isAfter(now))
                    .limit(limit)
                    .toList();
        }

        @Override
/** 方法说明：将后台任务标记为已完成。 */
public void markDone(Long id) {
            jobs.stream().filter(job -> job.getId().equals(id)).findFirst()
                    .ifPresent(job -> job.setStatus(JobStatus.DONE.code));
        }

        @Override
/** 方法说明：为可重试任务写入下一次执行时间和等待状态。 */
        public void scheduleRetry(Long id, LocalDateTime nextRetryAt) {
            jobs.stream().filter(job -> job.getId().equals(id)).findFirst().ifPresent(job -> {
                job.setStatus(JobStatus.RETRY_WAIT.code);
                job.setAttemptCount(job.getAttemptCount() + 1);
                job.setNextRetryAt(nextRetryAt);
            });
        }

        @Override
/** 方法说明：超过最大重试次数后，将后台任务标记为放弃。 */
public void markAbandoned(Long id) {
            jobs.stream().filter(job -> job.getId().equals(id)).findFirst()
                    .ifPresent(job -> job.setStatus(JobStatus.ABANDONED.code));
        }

        @Override
        /** 方法说明：回收超租约的 RUNNING 残留（内存替身按 claimedAt 判定）。 */
        public int reclaimStaleClaims(LocalDateTime staleBefore) {
            int reclaimed = 0;
            for (ScheduledJobEntity job : jobs) {
                if (job.getStatus() == JobStatus.RUNNING.code
                        && (job.getClaimedAt() == null || job.getClaimedAt().isBefore(staleBefore))) {
                    job.setStatus(JobStatus.PENDING.code);
                    job.setClaimedAt(null);
                    reclaimed++;
                }
            }
            return reclaimed;
        }
    }
}
