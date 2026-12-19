/** 模块说明：流程引擎源码文件 TimeoutJobHandlerTest.java。 */
package com.workflow.job.handler;

import com.workflow.common.enums.ActionType;
import com.workflow.job.JobResult;
import com.workflow.persistence.entity.ScheduledJobEntity;
import com.workflow.resolver.CommandResolver;
import com.workflow.resolver.ResolveResult;
import com.workflow.runtime.kernel.WorkflowInstanceTerminalException;
import com.workflow.runtime.kernel.WorkflowNodeTerminalException;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.util.List;

class TimeoutJobHandlerTest {

    @Test
    /** 方法说明：验证 `convertsTimeoutPayloadToCommand` 场景下的业务结果和边界行为。 */
    void convertsTimeoutPayloadToCommand() {
        CapturingResolver resolver = new CapturingResolver();
        TimeoutJobHandler handler = new TimeoutJobHandler(resolver, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        ScheduledJobEntity job = new ScheduledJobEntity();
        job.setPayloadJson("{\"taskId\":101,\"expectedVersion\":7,\"strategy\":\"AUTO_REJECT\"}");

        JobResult result = handler.execute(job);

        assertTrue(result.isSuccess());
        assertEquals(ActionType.TIMEOUT_TRIGGER, resolver.command.getAction());
        assertEquals(101L, resolver.command.getTaskId());
        assertEquals(7L, resolver.command.getExpectedVersion());
    }

    @Test
    /** 方法说明：验证同一节点多个超时任务只提交一次 Resolver，任务 ID 通过批量载荷传递。 */
    void keepsNodeTimeoutTasksInOneCommand() {
        CapturingResolver resolver = new CapturingResolver();
        TimeoutJobHandler handler = new TimeoutJobHandler(resolver, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        ScheduledJobEntity job = new ScheduledJobEntity();
        job.setPayloadJson("{\"instanceId\":1,\"nodeId\":10,\"taskIds\":[101,102],"
                + "\"strategy\":\"NOTIFY\",\"notify\":true}");

        JobResult result = handler.execute(job);

        assertTrue(result.isSuccess());
        assertEquals(null, resolver.command.getTaskId());
        assertEquals(List.of(101L, 102L), resolver.command.getExtra().get("timeoutTaskIds"));
    }

    @Test
    /** 方法说明：节点或实例已终态时超时任务应幂等跳过并返回 success，避免无意义重试直至 abandoned。 */
    void terminalNodeOrInstanceIsTreatedAsIdempotentSuccess() {
        for (RuntimeException terminalEx : List.of(
                new WorkflowNodeTerminalException(10L),
                new WorkflowInstanceTerminalException("instance already terminal, instanceId=1"))) {
            CommandResolver throwingResolver = cmd -> {
                throw terminalEx;
            };
            TimeoutJobHandler handler = new TimeoutJobHandler(throwingResolver, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
            ScheduledJobEntity job = new ScheduledJobEntity();
            job.setId(88L);
            job.setPayloadJson("{\"instanceId\":1,\"nodeId\":10,\"taskIds\":[101,102],"
                    + "\"strategy\":\"AUTO_APPROVE\",\"notify\":true}");

            assertTrue(handler.execute(job).isSuccess());
        }
    }

    private static class CapturingResolver implements CommandResolver {
        private com.workflow.api.dto.Command command;

        @Override
/** 方法说明：验证 `resolve` 场景下的业务结果和边界行为。 */
public ResolveResult resolve(com.workflow.api.dto.Command command) {
            this.command = command;
            return new ResolveResult(true, 1L, 10L);
        }
    }
}
