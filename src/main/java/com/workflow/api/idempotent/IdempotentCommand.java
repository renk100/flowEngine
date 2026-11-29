/** 模块说明：标记需要统一命令幂等保护的写接口。 */
package com.workflow.api.idempotent;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 写命令统一幂等边界。
 *
 * <p>被标注的方法必须声明一个 {@link com.workflow.api.dto.CommandRequest} 参数作为
 * {@code commandId} 来源，并返回 {@link com.workflow.api.dto.ApiResponse}。{@link #value()}
 * 是该命令的稳定动作名，会参与载荷摘要，必须与旧版 {@code payloadHash} 的动作名保持一致。</p>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface IdempotentCommand {
    /** 稳定动作名（如 approve、reject、add-sign），用于区分不同命令端点。 */
    String value();
}
