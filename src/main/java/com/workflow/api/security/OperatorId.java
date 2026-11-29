/** 模块说明：标记由统一操作人解析器注入的已校验操作人参数。 */
package com.workflow.api.security;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 控制器参数标记：注入经 {@link OperatorIdentityAdvice} 校验后的操作人 ID。
 *
 * <p>参数必须声明在 {@code @RequestBody} 之后，确保请求体建议器已先完成头/体一致性校验。</p>
 */
@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface OperatorId {
}
