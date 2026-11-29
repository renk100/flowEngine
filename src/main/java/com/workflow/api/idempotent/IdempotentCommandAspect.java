/** 模块说明：用 AOP 统一包裹写命令端点的幂等边界和载荷摘要。 */
package com.workflow.api.idempotent;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.CommandRequest;
import com.workflow.api.security.OperatorId;
import com.workflow.infra.idempotent.IdempotencyGuard;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.util.ClassUtils;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;

import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 命令幂等切面：控制器只声明 {@link IdempotentCommand}，不再逐个调用 guard。
 *
 * <p>载荷摘要沿用旧版 {@code Objects.hash(action, pathId, operatorId, request)} 语义，
 * 保证滚动发布期间同一 commandId 的重试仍能命中历史结果；pathId、operatorId、request
 * 通过参数注解定位，避免把代理类名、Servlet 对象等不稳定值纳入摘要。</p>
 */
@Aspect
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class IdempotentCommandAspect {
    private final IdempotencyGuard idempotencyGuard;
    private final Map<Method, HashParts> hashPartsCache = new ConcurrentHashMap<>();

    /** 方法说明：注入命令幂等守卫。 */
    public IdempotentCommandAspect(IdempotencyGuard idempotencyGuard) {
        this.idempotencyGuard = idempotencyGuard;
    }

    /** 方法说明：提取 commandId、生成稳定载荷摘要，并包裹业务方法执行。 */
    @Around("@annotation(com.workflow.api.idempotent.IdempotentCommand)")
    public Object guard(ProceedingJoinPoint joinPoint) {
        Method targetMethod = targetMethod(joinPoint);
        IdempotentCommand command = AnnotatedElementUtils.findMergedAnnotation(
                targetMethod, IdempotentCommand.class);
        if (command == null) {
            throw new IllegalStateException("@IdempotentCommand annotation is missing");
        }
        Object[] args = joinPoint.getArgs();
        HashParts parts = hashParts(targetMethod);
        if (!(args[parts.requestIndex()] instanceof CommandRequest request)) {
            throw new IllegalStateException(
                    "@IdempotentCommand requires an @RequestBody CommandRequest argument");
        }
        String commandId = request.commandId();
        if (commandId == null || commandId.isBlank()) {
            throw new IllegalArgumentException("commandId is required");
        }
        String hash = payloadHash(parts, command.value(), args);
        return idempotencyGuard.guard(commandId, hash, () -> proceed(joinPoint));
    }

    /** 方法说明：解析代理背后的真实控制器方法，确保方法注解和参数注解可见。 */
    private Method targetMethod(ProceedingJoinPoint joinPoint) {
        Method method = ((MethodSignature) joinPoint.getSignature()).getMethod();
        Class<?> targetClass = ClassUtils.getUserClass(joinPoint.getTarget());
        Method targetMethod = ClassUtils.getMostSpecificMethod(method, targetClass);
        return targetMethod == null ? method : targetMethod;
    }

    /** 方法说明：读取或解析控制器方法的参数位置，首次后走缓存。 */
    private HashParts hashParts(Method method) {
        return hashPartsCache.computeIfAbsent(method, this::resolveHashParts);
    }

    /** 方法说明：按旧版动作、路径 ID、已鉴权操作人和请求体生成载荷摘要。 */
    private String payloadHash(HashParts parts, String action, Object[] args) {
        Long operatorId = parts.operatorIndex() < 0 ? null : (Long) args[parts.operatorIndex()];
        Object request = args[parts.requestIndex()];
        return Integer.toHexString(Objects.hash(
                action, pathId(parts, args), operatorId, request));
    }

    /** 方法说明：单路径变量保持原值；多路径变量合并为稳定摘要。 */
    private Object pathId(HashParts parts, Object[] args) {
        List<Integer> indexes = parts.pathIdIndexes();
        if (indexes.isEmpty()) {
            return null;
        }
        if (indexes.size() == 1) {
            return args[indexes.get(0)];
        }
        Object[] values = new Object[indexes.size()];
        for (int i = 0; i < indexes.size(); i++) {
            values[i] = args[indexes.get(i)];
        }
        return Arrays.deepHashCode(values);
    }

    /** 方法说明：解析并缓存控制器方法的路径 ID、操作人和请求体参数位置。 */
    private HashParts resolveHashParts(Method method) {
        List<Integer> pathIdIndexes = new ArrayList<>();
        int operatorIndex = -1;
        int requestIndex = -1;
        Parameter[] parameters = method.getParameters();
        for (int index = 0; index < parameters.length; index++) {
            Parameter parameter = parameters[index];
            if (parameter.isAnnotationPresent(RequestBody.class)) {
                requestIndex = index;
            } else if (parameter.isAnnotationPresent(OperatorId.class)) {
                operatorIndex = index;
            } else if (parameter.isAnnotationPresent(PathVariable.class)) {
                pathIdIndexes.add(index);
            }
        }
        if (requestIndex < 0
                || !CommandRequest.class.isAssignableFrom(parameters[requestIndex].getType())) {
            throw new IllegalStateException(
                    "@IdempotentCommand requires an @RequestBody CommandRequest argument");
        }
        return new HashParts(List.copyOf(pathIdIndexes), operatorIndex, requestIndex);
    }

    /** 方法说明：执行原控制器方法并把受检异常转为运行期异常，保持原有异常映射。 */
    private ApiResponse<?> proceed(ProceedingJoinPoint joinPoint) {
        try {
            return (ApiResponse<?>) joinPoint.proceed();
        } catch (RuntimeException | Error error) {
            throw error;
        } catch (Throwable error) {
            throw new IllegalStateException("idempotent command failed", error);
        }
    }

    /** 方法说明：一次解析后的参数位置，避免每次请求重复反射。 */
    private record HashParts(List<Integer> pathIdIndexes, int operatorIndex, int requestIndex) {
    }
}
