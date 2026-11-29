/** 模块说明：异步流转（ASYNC）激活意图的管理面 REST 控制器。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.persistence.entity.ActivationIntentEntity;
import com.workflow.persistence.mapper.ActivationIntentMapper;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * 激活意图管理接口——异步模式故障排查与人工介入的入口。
 *
 * <p>异步续跑失败的语义：意图处理失败先退避重试（默认 5 次），重试耗尽置 FAILED，
 * 等待管理员介入。管理员可查询实例/状态维度定位问题（查询结果包含最近错误信息），
 * 对 FAILED 意图执行重试（重置为 PENDING 并触发续跑）。</p>
 */
@RestController
@RequestMapping("/api/v1/admin")
public class ActivationIntentAdminController {
    private final ActivationIntentMapper mapper;
    private final KernelCommandSubmitter submitter;

    /** 方法说明：注入意图 Mapper 与提交器（续跑触发入口），创建管理控制器。 */
    public ActivationIntentAdminController(ActivationIntentMapper mapper, KernelCommandSubmitter submitter) {
        this.mapper = mapper;
        this.submitter = submitter;
    }

    /** 方法说明：查询激活意图（按实例/状态过滤），返回最近处理结果供管理员排查。
     * status 语义：0 PENDING，1 PROCESSING，2 DONE，3 ERROR，4 FAILED。 */
    @GetMapping("/activation-intents")
    public ApiResponse<List<ActivationIntentEntity>> query(
            @RequestParam(required = false) Long instanceId,
            @RequestParam(required = false) Integer status) {
        return ApiResponse.ok(mapper.selectByFilter(instanceId, status, 200));
    }

    /** 方法说明：重试 FAILED 激活意图——重置为 PENDING 并触发该实例的异步续跑。
     * 仅 FAILED（重试耗尽）状态可重置，由管理员人工确认问题已修复后调用。 */
    @PostMapping("/activation-intents/{id}/retry")
    public ApiResponse<Boolean> retry(@PathVariable Long id) {
        ActivationIntentEntity intent = mapper.selectById(id);
        if (intent == null || !Integer.valueOf(4).equals(intent.getStatus())) {
            throw new IllegalArgumentException("FAILED activation intent not found: " + id);
        }
        int affected = mapper.resetForRetry(id);
        if (affected > 0) {
            submitter.triggerAsyncContinuation(intent.getInstanceId());
            return ApiResponse.ok(true);
        }
        return ApiResponse.ok(false);
    }
}