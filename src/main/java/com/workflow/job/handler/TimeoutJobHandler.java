/** 模块说明：流程引擎源码文件 TimeoutJobHandler.java。 */
package com.workflow.job.handler;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.job.JobHandler;
import com.workflow.job.JobResult;
import com.workflow.persistence.entity.ScheduledJobEntity;
import com.workflow.resolver.CommandResolver;
import com.workflow.runtime.kernel.WorkflowInstanceTerminalException;
import com.workflow.runtime.kernel.WorkflowNodeTerminalException;
import tools.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.List;

/**
 * Converts durable timeout jobs into normal workflow commands.
 */
public class TimeoutJobHandler implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(TimeoutJobHandler.class);
    private final CommandResolver resolver;
    private final ObjectMapper objectMapper;

/** 方法说明：初始化 `TimeoutJobHandler`，保存组件运行所需的依赖和初始状态。 */
    public TimeoutJobHandler(CommandResolver resolver, ObjectMapper objectMapper) {
        this.resolver = resolver;
        this.objectMapper = objectMapper;
    }

    @Override
/** 方法说明：把超时任务载荷转换为超时运行时命令并提交解析器。 */
    public JobResult execute(ScheduledJobEntity job) {
        try {
            // 解析载荷，兼容单任务 taskId 与批量 taskIds 两种超时任务格式
            TimeoutPayload payload = objectMapper.readValue(job.getPayloadJson(), TimeoutPayload.class);
            List<Long> taskIds = payload.taskIds == null || payload.taskIds.isEmpty()
                    ? (payload.taskId == null ? List.of() : List.of(payload.taskId)) : payload.taskIds;
            if (taskIds.isEmpty()) {
                throw new IllegalArgumentException("timeout payload has no taskIds");
            }
            Command command = new Command();
            command.setAction(ActionType.TIMEOUT_TRIGGER);
            command.setTaskId(payload.taskIds == null || payload.taskIds.isEmpty() ? payload.taskId : null);
            command.setInstanceId(payload.instanceId);
            command.setNodeId(payload.nodeId);
            command.setExpectedVersion(payload.expectedVersion);
            command.getExtra().put("timeoutStrategy", payload.strategy);
            command.getExtra().put("timeoutNotify", payload.notify);
            if (payload.taskIds != null && !payload.taskIds.isEmpty()) {
                command.getExtra().put("timeoutTaskIds", payload.taskIds);
            }
            resolver.resolve(command);
            log.debug("超时任务已转换为批量运行时命令 jobId={} taskCount={}", job.getId(), taskIds.size());
            return JobResult.success();
        } catch (WorkflowNodeTerminalException | WorkflowInstanceTerminalException error) {
            // 节点/实例已终态或已流转属于重复投递，按幂等成功跳过
            log.debug("超时任务对应节点或实例已终态/流转，幂等跳过 jobId={} message={}", job.getId(), error.getMessage());
            return JobResult.success();
        } catch (RuntimeException error) {
            // 其余异常返回失败，由调度器按退避策略重试
            log.warn("超时任务处理失败 jobId={} message={}", job.getId(), error.getMessage());
            return JobResult.failure();
        }
    }

    /**
     * JSON payload stored in scheduled_job.payload.
     */
    public static class TimeoutPayload {
        public Long taskId;
        public List<Long> taskIds;
        public Long instanceId;
        public Long nodeId;
        public Long expectedVersion;
        public String strategy;
        public boolean notify;
    }
}
