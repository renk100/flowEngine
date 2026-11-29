/** 模块说明：实现审批动作、幂等校验和命令受理的 REST 控制器。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.ApproveRequest;
import com.workflow.api.dto.Command;
import com.workflow.api.dto.ConfirmResult;
import com.workflow.api.dto.RecallRequest;
import com.workflow.api.dto.TargetAssigneeRequest;
import com.workflow.api.dto.TargetNodeRequest;
import com.workflow.api.dto.WithdrawRequest;
import com.workflow.api.idempotent.IdempotentCommand;
import com.workflow.api.security.OperatorId;
import com.workflow.common.enums.ActionType;
import com.workflow.resolver.CommandResolver;
import com.workflow.resolver.ResolveResult;
import com.workflow.runtime.recall.RecallResult;
import com.workflow.runtime.recall.RecallService;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;


/**
 * Approval API returns after the control-plane command is accepted by resolver.
 */
@RestController
@RequestMapping("/api/v1")
public class ApprovalController {
    private final CommandResolver resolver;
    private final RecallService recallService;

    /**
     * 方法说明：兼容无撤回服务的单测/旧装配。
     */
    public ApprovalController(CommandResolver resolver) {
        this(resolver, null);
    }

    /**
     * 方法说明：初始化 `ApprovalController`，注入命令解析器和撤回服务。
     *
     * <p>操作人身份由统一请求体建议器校验，再通过 {@code @OperatorId} 参数注入；
     * 幂等边界由 {@link IdempotentCommand} 切面统一包裹。</p>
     */
    @Autowired
    public ApprovalController(CommandResolver resolver, RecallService recallService) {
        this.resolver = resolver;
        this.recallService = recallService;
    }

    /**
     * 方法说明：构造审批命令并提交执行，返回本次审批的受理结果。
     */
    public ApiResponse<ConfirmResult> approve(Long taskId, ApproveRequest request) {
        return approve(taskId, request, null);
    }

    @PostMapping("/tasks/{taskId}/approve")
    @IdempotentCommand("approve")
    public ApiResponse<ConfirmResult> approve(
            @PathVariable Long taskId,
            @Valid @RequestBody ApproveRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.APPROVE, operatorId);
        command.setOpinion(request.opinion());
        if (request.variables() != null && !request.variables().isEmpty()) {
            command.getExtra().put("variables", request.variables());
        }
        return confirm(resolver.resolve(command));
    }

    /**
     * 方法说明：构造驳回命令并提交执行，返回本次驳回的受理结果。
     */
    public ApiResponse<ConfirmResult> reject(Long taskId, ApproveRequest request) {
        return reject(taskId, request, null);
    }

    @PostMapping("/tasks/{taskId}/reject")
    @IdempotentCommand("reject")
    public ApiResponse<ConfirmResult> reject(
            @PathVariable Long taskId,
            @Valid @RequestBody ApproveRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.REJECT, operatorId);
        command.setOpinion(request.opinion());
        return confirm(resolver.resolve(command));
    }

    /**
     * 方法说明：构造转办命令并提交执行，返回本次转办的受理结果。
     */
    public ApiResponse<ConfirmResult> transfer(Long taskId, TargetAssigneeRequest request) {
        return transfer(taskId, request, null);
    }

    @PostMapping("/tasks/{taskId}/transfer")
    @IdempotentCommand("transfer")
    public ApiResponse<ConfirmResult> transfer(
            @PathVariable Long taskId,
            @Valid @RequestBody TargetAssigneeRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.TRANSFER, operatorId);
        command.setTargetAssigneeId(request.targetAssigneeId());
        return confirm(resolver.resolve(command));
    }

    /**
     * 方法说明：构造加签命令并提交执行，返回本次加签的受理结果。
     */
    public ApiResponse<ConfirmResult> addSign(Long instanceId, TargetAssigneeRequest request) {
        return addSign(instanceId, request, null);
    }

    @PostMapping("/instances/{instanceId}/add-sign")
    @IdempotentCommand("add-sign")
    public ApiResponse<ConfirmResult> addSign(
            @PathVariable Long instanceId,
            @Valid @RequestBody TargetAssigneeRequest request,
            @OperatorId Long operatorId) {
        if (request.taskId() == null) {
            return ApiResponse.error("WF-1001", "taskId is required for add-sign", false);
        }
        Command command = instanceCommand(instanceId, request.nodeId(), request.commandId(), ActionType.ADD_SIGN, operatorId);
        command.setTaskId(request.taskId());
        command.setTargetAssigneeId(request.targetAssigneeId());
        command.getExtra().put("position", request.position() == null ? "AFTER" : request.position());
        return confirm(resolver.resolve(command));
    }

    /**
     * 方法说明：构造退回指定节点的命令并提交执行。
     */
    public ApiResponse<ConfirmResult> rejectToNode(Long taskId, TargetNodeRequest request) {
        return rejectToNode(taskId, request, null);
    }

    @PostMapping("/tasks/{taskId}/reject-to-node")
    @IdempotentCommand("reject-to-node")
    public ApiResponse<ConfirmResult> rejectToNode(
            @PathVariable Long taskId,
            @Valid @RequestBody TargetNodeRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.REJECT_TO_NODE, operatorId);
        command.setTargetNodeDefKey(request.targetNodeDefKey());
        command.setOpinion(request.opinion());
        return confirm(resolver.resolve(command));
    }

    /**
     * 方法说明：构造跳转指定节点的命令并提交执行。
     */
    public ApiResponse<ConfirmResult> jumpToNode(Long taskId, TargetNodeRequest request) {
        return jumpToNode(taskId, request, null);
    }

    @PostMapping("/tasks/{taskId}/jump-to-node")
    @IdempotentCommand("jump-to-node")
    public ApiResponse<ConfirmResult> jumpToNode(
            @PathVariable Long taskId,
            @Valid @RequestBody TargetNodeRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.JUMP_TO_NODE, operatorId);
        command.setTargetNodeDefKey(request.targetNodeDefKey());
        command.setOpinion(request.opinion());
        return confirm(resolver.resolve(command));
    }

    /**
     * 方法说明：构造撤回命令并提交执行，返回撤回操作的受理结果。
     */
    public ApiResponse<ConfirmResult> withdraw(Long instanceId, WithdrawRequest request) {
        return withdraw(instanceId, request, null);
    }

    @PostMapping("/instances/{instanceId}/withdraw")
    @IdempotentCommand("withdraw")
    public ApiResponse<ConfirmResult> withdraw(
            @PathVariable Long instanceId,
            @Valid @RequestBody WithdrawRequest request,
            @OperatorId Long operatorId) {
        return confirm(resolver.resolve(
                instanceCommand(instanceId, null, request.commandId(), ActionType.WITHDRAW, operatorId)));
    }

    /**
     * 方法说明：任务/动作级可逆撤回（取回），保留既有实例级 withdraw 不变。
     * <p>操作人身份优先从认证网关头 {@code X-Operator-Id} 提取；若同时传入请求体 {@code operatorId} 且不一致，按越权拒绝（403 WF-3403）；
     * 默认禁止仅凭请求体自报非 0 operatorId；未提供有效非 0 操作人身份时拒绝撤回（409 WF-3204）。</p>
     */
    public ApiResponse<ConfirmResult> recall(Long taskId, RecallRequest request) {
        return recall(taskId, request, null);
    }

    @PostMapping("/tasks/{taskId}/recall")
    @IdempotentCommand("recall")
    public ApiResponse<ConfirmResult> recall(
            @PathVariable Long taskId,
            @Valid @RequestBody RecallRequest request,
            @OperatorId Long operatorId) {
        if (recallService == null) {
            throw new IllegalStateException("recallService is not configured");
        }
        RecallResult result = recallService.recall(taskId, request.commandId(), operatorId, request.reason());
        return ApiResponse.ok(new ConfirmResult(result.recalled(), result.instanceId(), result.nodeId()));
    }

    /**
     * 方法说明：将命令解析结果转换为统一的接口确认响应。
     */
    private ApiResponse<ConfirmResult> confirm(ResolveResult result) {
        if (!result.accepted()) {
            return ApiResponse.error("WF-3501", "worker queue is full", true);
        }
        return ApiResponse.ok(new ConfirmResult(true, result.instanceId(), result.nodeId()));
    }

    /**
     * 方法说明：创建带任务路由信息的运行时命令。
     */
    private Command taskCommand(Long taskId, String commandId, ActionType action, Long operatorId) {
        Command command = new Command();
        command.setCommandId(commandId);
        command.setTaskId(taskId);
        command.setAction(action);
        command.setOperatorId(operatorId == null ? 0L : operatorId);
        return command;
    }

    /**
     * 方法说明：创建带实例和可选节点路由信息的运行时命令。
     */
    private Command instanceCommand(Long instanceId, Long nodeId, String commandId, ActionType action, Long operatorId) {
        Command command = new Command();
        command.setCommandId(commandId);
        command.setInstanceId(instanceId);
        command.setNodeId(nodeId);
        command.setAction(action);
        command.setOperatorId(operatorId == null ? 0L : operatorId);
        return command;
    }
}
