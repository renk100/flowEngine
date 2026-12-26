/** 模块说明：实现审批动作、幂等校验和命令受理的 REST 控制器。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.ApproveRequest;
import com.workflow.api.dto.BatchApproveRequest;
import com.workflow.api.dto.BatchConfirmResult;
import com.workflow.api.dto.Command;
import com.workflow.api.dto.ConfirmResult;
import com.workflow.api.dto.RecallRequest;
import com.workflow.api.dto.TargetAssigneeRequest;
import com.workflow.api.dto.TargetNodeRequest;
import com.workflow.api.dto.WithdrawRequest;
import com.workflow.api.idempotent.IdempotentCommand;
import com.workflow.api.security.OperatorId;
import com.workflow.common.enums.ActionType;
import com.workflow.resolver.BatchTaskApprovalService;
import com.workflow.resolver.CommandResolver;
import com.workflow.resolver.ResolveResult;
import com.workflow.runtime.recall.RecallResult;
import com.workflow.runtime.recall.RecallService;
import java.util.List;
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
    private volatile BatchTaskApprovalService batchTaskApprovalService;

    /** 方法说明：注入批量审批服务（可选，兼容旧构造器与单测）。 */
    @Autowired(required = false)
    public void setBatchTaskApprovalService(BatchTaskApprovalService batchTaskApprovalService) {
        this.batchTaskApprovalService = batchTaskApprovalService;
    }

    /** 方法说明：获取批量审批服务；未注入时使用当前命令解析器延迟创建兜底实例。 */
    private BatchTaskApprovalService requireBatchService() {
        BatchTaskApprovalService service = this.batchTaskApprovalService;
        if (service == null) {
            service = new BatchTaskApprovalService(resolver, null, null);
            this.batchTaskApprovalService = service;
        }
        return service;
    }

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

    /** 方法说明：审批通过指定任务，支持附带流程变量与动态指派并返回受理结果。 */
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
        if (request.designations() != null && !request.designations().isEmpty()) {
            command.getExtra().put("designations", request.designations());
        }
        attachFormPatch(command, request);
        ResolveResult res = resolver.resolve(command);
        return confirm(res, command);
    }

    /**
     * 方法说明：退回至开始节点后，发起人重新提交（可更新流程变量与意见）。
     */
    public ApiResponse<ConfirmResult> resubmit(Long taskId, ApproveRequest request) {
        return resubmit(taskId, request, null);
    }

    /** 方法说明：开始节点退回后的任务重新提交，支持更新流程变量并返回受理结果。 */
    @PostMapping("/tasks/{taskId}/resubmit")
    @IdempotentCommand("resubmit")
    public ApiResponse<ConfirmResult> resubmit(
            @PathVariable Long taskId,
            @Valid @RequestBody ApproveRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.RESUBMIT, operatorId);
        command.setOpinion(request.opinion());
        if (request.variables() != null && !request.variables().isEmpty()) {
            command.getExtra().put("variables", request.variables());
        }
        attachFormPatch(command, request);
        ResolveResult res = resolver.resolve(command);
        return confirm(res, command);
    }

    /**
     * 方法说明：批量审批通过（同实例串行、跨实例有界并行，逐条返回结果与错误码）。
     */
    public ApiResponse<BatchConfirmResult> batchApprove(BatchApproveRequest request) {
        return batchApprove(request, null);
    }

    /** 方法说明：批量审批通过指定任务列表，按单条返回处理结果。 */
    @PostMapping("/tasks/batch-approve")
    @IdempotentCommand("batch-approve")
    public ApiResponse<BatchConfirmResult> batchApprove(
            @Valid @RequestBody BatchApproveRequest request,
            @OperatorId Long operatorId) {
        BatchConfirmResult result = requireBatchService().execute(
                ActionType.APPROVE,
                request.commandId(),
                request.taskIds(),
                operatorId,
                request.opinion(),
                request.variables());
        return ApiResponse.ok(result);
    }

    /**
     * 方法说明：批量审批驳回（同实例串行、跨实例有界并行，逐条返回结果与错误码）。
     */
    public ApiResponse<BatchConfirmResult> batchReject(BatchApproveRequest request) {
        return batchReject(request, null);
    }

    /** 方法说明：批量审批驳回指定任务列表，按单条返回处理结果。 */
    @PostMapping("/tasks/batch-reject")
    @IdempotentCommand("batch-reject")
    public ApiResponse<BatchConfirmResult> batchReject(
            @Valid @RequestBody BatchApproveRequest request,
            @OperatorId Long operatorId) {
        BatchConfirmResult result = requireBatchService().execute(
                ActionType.REJECT,
                request.commandId(),
                request.taskIds(),
                operatorId,
                request.opinion(),
                null);
        return ApiResponse.ok(result);
    }

    /**
     * 方法说明：构造驳回命令并提交执行，返回本次驳回的受理结果。
     */
    public ApiResponse<ConfirmResult> reject(Long taskId, ApproveRequest request) {
        return reject(taskId, request, null);
    }

    /** 方法说明：驳回指定任务并返回受理结果。 */
    @PostMapping("/tasks/{taskId}/reject")
    @IdempotentCommand("reject")
    public ApiResponse<ConfirmResult> reject(
            @PathVariable Long taskId,
            @Valid @RequestBody ApproveRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.REJECT, operatorId);
        command.setOpinion(request.opinion());
        attachFormPatch(command, request);
        ResolveResult res = resolver.resolve(command);
        return confirm(res, command);
    }

    /**
     * 方法说明：构造转办命令并提交执行，返回本次转办的受理结果。
     */
    public ApiResponse<ConfirmResult> transfer(Long taskId, TargetAssigneeRequest request) {
        return transfer(taskId, request, null);
    }

    /** 方法说明：将指定任务转办给目标处理人并返回受理结果。 */
    @PostMapping("/tasks/{taskId}/transfer")
    @IdempotentCommand("transfer")
    public ApiResponse<ConfirmResult> transfer(
            @PathVariable Long taskId,
            @Valid @RequestBody TargetAssigneeRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.TRANSFER, operatorId);
        command.setTargetAssigneeId(request.targetAssigneeId());
        ResolveResult res = resolver.resolve(command);
        return confirm(res, command);
    }

    /**
     * 方法说明：构造加签命令并提交执行，返回本次加签的受理结果。
     */
    public ApiResponse<ConfirmResult> addSign(Long instanceId, TargetAssigneeRequest request) {
        return addSign(instanceId, request, null);
    }

    /** 方法说明：为流程实例中的源任务加签目标处理人并返回受理结果。 */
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
        // position 仅保留给旧审计/客户端；实际顺序语义由新 strategy 字段决定。
        command.getExtra().put("position", request.position() == null ? "AFTER" : request.position());
        command.getExtra().put("addSignStrategy", request.strategy() == null ? "PARALLEL" : request.strategy());
        command.getExtra().put("addSignRejectPolicy",
                request.rejectPolicy() == null ? "TERMINATE" : request.rejectPolicy());
        ResolveResult res = resolver.resolve(command);
        return confirm(res, command);
    }

    /**
     * 方法说明：构造退回指定节点的命令并提交执行。
     */
    public ApiResponse<ConfirmResult> rejectToNode(Long taskId, TargetNodeRequest request) {
        return rejectToNode(taskId, request, null);
    }

    /** 方法说明：将指定任务退回至目标节点，可指定退回模式并返回受理结果。 */
    @PostMapping("/tasks/{taskId}/reject-to-node")
    @IdempotentCommand("reject-to-node")
    public ApiResponse<ConfirmResult> rejectToNode(
            @PathVariable Long taskId,
            @Valid @RequestBody TargetNodeRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.REJECT_TO_NODE, operatorId);
        command.setTargetNodeDefKey(request.targetNodeDefKey());
        command.setOpinion(request.opinion());
        if (request.returnMode() != null && !request.returnMode().isBlank()) {
            command.getExtra().put("returnMode", request.returnMode().trim());
        }
        ResolveResult res = resolver.resolve(command);
        return confirm(res, command);
    }

    /**
     * 方法说明：构造跳转指定节点的命令并提交执行。
     */
    public ApiResponse<ConfirmResult> jumpToNode(Long taskId, TargetNodeRequest request) {
        return jumpToNode(taskId, request, null);
    }

    /** 方法说明：将指定任务人工跳转至目标节点并返回受理结果。 */
    @PostMapping("/tasks/{taskId}/jump-to-node")
    @IdempotentCommand("jump-to-node")
    public ApiResponse<ConfirmResult> jumpToNode(
            @PathVariable Long taskId,
            @Valid @RequestBody TargetNodeRequest request,
            @OperatorId Long operatorId) {
        Command command = taskCommand(taskId, request.commandId(), ActionType.JUMP_TO_NODE, operatorId);
        command.setTargetNodeDefKey(request.targetNodeDefKey());
        command.setOpinion(request.opinion());
        ResolveResult res = resolver.resolve(command);
        return confirm(res, command);
    }

    /**
     * 方法说明：构造撤回命令并提交执行，返回撤回操作的受理结果。
     */
    public ApiResponse<ConfirmResult> withdraw(Long instanceId, WithdrawRequest request) {
        return withdraw(instanceId, request, null);
    }

    /** 方法说明：撤回流程实例中尚未完成的命令并返回受理结果。 */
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

    /** 方法说明：执行任务/动作级可逆撤回，校验撤回服务已配置后返回撤回结果。 */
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
        return confirm(result, null);
    }

    /** 方法说明：将命令解析结果转换为统一确认响应，并透传 USED_ONLY 模式下被忽略的变量键列表。 */
    @SuppressWarnings("unchecked")
    private ApiResponse<ConfirmResult> confirm(ResolveResult result, Command command) {
        if (!result.accepted()) {
            return ApiResponse.error("WF-3501", "worker queue is full", true);
        }
        List<String> ignored = List.of();
        if (command != null && command.getExtra().get("_ignoredVariableKeys") instanceof List<?> raw) {
            ignored = raw.stream().map(String::valueOf).toList();
        }
        return ApiResponse.ok(new ConfirmResult(true, result.instanceId(), result.nodeId(), ignored));
    }

    /** 方法说明：将可选 formPatch 与 baseRevisionId 透传进命令扩展字段，供分片内校验与三方合并。 */
    private static void attachFormPatch(Command command, ApproveRequest request) {
        if (request.formPatch() != null && !request.formPatch().isEmpty()) {
            command.getExtra().put("formPatch", request.formPatch());
        }
        if (request.baseRevisionId() != null) {
            command.getExtra().put("baseRevisionId", request.baseRevisionId());
        }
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
