/** 模块说明：流程引擎源码文件 WorkflowExceptionHandler.java。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.delegation.DelegationForbiddenException;
import com.workflow.instance.ProcessDefinitionDisabledException;
import com.workflow.instance.WorkflowInstanceNotFoundException;
import com.workflow.resolver.AmbiguousTargetException;
import com.workflow.resolver.SystemBusyException;
import com.workflow.runtime.token.ExecutionTokenConflictException;
import com.workflow.runtime.kernel.LoopGuardExceededException;
import com.workflow.runtime.kernel.WorkflowInstanceTerminalException;
import com.workflow.runtime.kernel.WorkflowNodeTerminalException;
import com.workflow.runtime.recall.RecallNotAllowedException;
import com.workflow.writebuffer.RetryableStorageException;
import com.workflow.wal.WalCapacityExceededException;
import java.util.concurrent.RejectedExecutionException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.NoHandlerFoundException;
import org.springframework.web.servlet.resource.NoResourceFoundException;
import com.workflow.runtime.ownership.InstanceNotLocalException;


/** 将已知命令异常映射为稳定 API 错误，不向调用方暴露堆栈和持久化细节。 */
@RestControllerAdvice
public class WorkflowExceptionHandler {
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(WorkflowExceptionHandler.class);

    @ExceptionHandler(AmbiguousTargetException.class)
/** 方法说明：将命令目标不明确异常转换为统一的 API 错误响应。 */
    public ResponseEntity<ApiResponse<Void>> ambiguousTarget(AmbiguousTargetException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ApiResponse.error("WF-3101", error.getMessage(), false));
    }

    @ExceptionHandler(InstanceNotLocalException.class)
    /** 方法说明：实例归属其他节点时返回明确的路由冲突（WF-3102，不可重试）——
     * 与 WF-3501（繁忙可重试）区分：调用方应按 instanceId 转发到 owner 节点，而不是盲目重试。 */
    public ResponseEntity<ApiResponse<Void>> instanceNotLocal(
            InstanceNotLocalException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ApiResponse.error("WF-3102", error.getMessage(), false));
    }

    @ExceptionHandler(ProcessDefinitionDisabledException.class)
    /** 方法说明：将流程定义停用/已删除后的发起请求映射为 409，提示不能创建新实例。 */
    public ResponseEntity<ApiResponse<Void>> definitionDisabled(ProcessDefinitionDisabledException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ApiResponse.error("WF-3205", error.getMessage(), false));
    }

    @ExceptionHandler(WorkflowInstanceNotFoundException.class)
    /** 方法说明：将实例不存在异常转换为 404 API 错误响应。 */
    public ResponseEntity<ApiResponse<Void>> instanceNotFound(WorkflowInstanceNotFoundException error) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(ApiResponse.error("WF-1404", error.getMessage(), false));
    }

    @ExceptionHandler({SystemBusyException.class, RejectedExecutionException.class, WalCapacityExceededException.class})
    /** 方法说明：将队列满、非本节点和 Worker 超时等暂时性资源异常映射为 503。 */
    public ResponseEntity<ApiResponse<Void>> systemBusy(RuntimeException error) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(ApiResponse.error("WF-3501", "workflow engine is busy, retry with the same commandId", true));
    }

    @ExceptionHandler(RetryableStorageException.class)
    /** 方法说明：将 MySQL 死锁、连接瞬断等事务已回滚的瞬时故障映射为 503，禁止伪装成 500。 */
    public ResponseEntity<ApiResponse<Void>> retryableStorage(RetryableStorageException error) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(ApiResponse.error("WF-3502", "workflow storage is temporarily unavailable, retry with the same commandId", true));
    }

    @ExceptionHandler(ExecutionTokenConflictException.class)
    /** 方法说明：将 Token CAS 冲突映射为可重试冲突，避免误报内部错误。 */
    public ResponseEntity<ApiResponse<Void>> tokenConflict(ExecutionTokenConflictException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ApiResponse.error("WF-3201", "workflow state changed, retry with the same commandId", true));
    }

    @ExceptionHandler(WorkflowInstanceTerminalException.class)
    /** 方法说明：将终态实例继续操作映射为不可重试的业务冲突。 */
    public ResponseEntity<ApiResponse<Void>> terminalInstance(WorkflowInstanceTerminalException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ApiResponse.error("WF-3202", error.getMessage(), false));
    }

    @ExceptionHandler(WorkflowNodeTerminalException.class)
    /** 方法说明：将节点终态后的重复操作映射为不可重试的业务冲突。 */
    public ResponseEntity<ApiResponse<Void>> terminalNode(WorkflowNodeTerminalException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ApiResponse.error("WF-3203", error.getMessage(), false));
    }

    @ExceptionHandler(RecallNotAllowedException.class)
    /** 方法说明：将任务级撤回条件不满足映射为不可重试的业务冲突（WF-3204）。 */
    public ResponseEntity<ApiResponse<Void>> recallNotAllowed(RecallNotAllowedException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(ApiResponse.error("WF-3204", error.getMessage(), false));
    }

    @ExceptionHandler(LoopGuardExceededException.class)
    /** 方法说明：将流程定义循环超限映射为不可重试的业务错误，保护 Worker 不被坏定义拖垮。 */
    public ResponseEntity<ApiResponse<Void>> loopGuardExceeded(LoopGuardExceededException error) {
        return ResponseEntity.status(HttpStatus.UNPROCESSABLE_ENTITY)
                .body(ApiResponse.error("WF-2201", "workflow loop guard exceeded", false));
    }

    @ExceptionHandler(SecurityException.class)
    /** 方法说明：将权限拒绝转换为 403，委托拒绝保留可读原因，其余统一脱敏。 */
    public ResponseEntity<ApiResponse<Void>> forbidden(SecurityException error) {
        String message = (error instanceof DelegationForbiddenException
                && error.getMessage() != null && !error.getMessage().isBlank())
                ? error.getMessage()
                : "operator is not authorized";
        return ResponseEntity.status(HttpStatus.FORBIDDEN)
                .body(ApiResponse.error("WF-3403", message, false));
    }

    @ExceptionHandler(IllegalArgumentException.class)
/** 方法说明：将非法请求参数异常转换为统一的 API 错误响应。 */
    public ResponseEntity<ApiResponse<Void>> invalidArgument(IllegalArgumentException error) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ApiResponse.error("WF-1001", error.getMessage(), false));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    /** 方法说明：将请求体字段校验失败映射为明确的 400 校验错误，避免误报内部错误。 */
    public ResponseEntity<ApiResponse<Void>> invalidRequest(MethodArgumentNotValidException error) {
        String message = error.getBindingResult().getFieldErrors().stream()
                .map(f -> f.getField() + " " + f.getDefaultMessage())
                .reduce((a, b) -> a + "; " + b)
                .orElse("request validation failed");
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ApiResponse.error("WF-1001", message, false));
    }

    @ExceptionHandler(NoResourceFoundException.class)
    /** 方法说明：静态资源不存在（如 Chrome DevTools 探测请求、favicon 等）直接返回 404 友好提示，仅记录 debug 日志，不打堆栈。 */
    public ResponseEntity<ApiResponse<Void>> resourceNotFound(NoResourceFoundException error) {
        String raw = error.getResourcePath();
        String path = (raw == null || raw.isBlank()) ? "/" : (raw.startsWith("/") ? raw : "/" + raw);
        log.debug("静态资源不存在 path={}", path);
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(ApiResponse.error("WF-1404", "请求的资源不存在: " + path, false));
    }

    @ExceptionHandler(NoHandlerFoundException.class)
    /** 方法说明：接口路由不存在时返回 404 友好提示，仅记录 debug 日志，不打堆栈。 */
    public ResponseEntity<ApiResponse<Void>> handlerNotFound(NoHandlerFoundException error) {
        log.debug("请求接口不存在 method={} url={}", error.getHttpMethod(), error.getRequestURL());
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(ApiResponse.error("WF-1404", "请求的接口不存在: " + error.getRequestURL(), false));
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    /** 方法说明：请求参数类型不匹配（如任务 ID 传非数字）返回 400 明确提示，避免落入 500 内部错误。 */
    public ResponseEntity<ApiResponse<Void>> argumentTypeMismatch(MethodArgumentTypeMismatchException error) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ApiResponse.error("WF-1001", "参数格式错误: " + error.getName(), false));
    }

    @ExceptionHandler(Exception.class)
/** 方法说明：将未处理异常转换为可重试的内部错误响应，并保留服务端诊断信息。 */
    public ResponseEntity<ApiResponse<Void>> internalError(Exception error) {
        log.error("未处理异常，按 WF-3301 返回可重试内部错误", error);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ApiResponse.error("WF-3301", "internal workflow error", true));
    }
}
