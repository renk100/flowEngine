/** 模块说明：定义加签任务与原任务之间的执行顺序策略。 */
package com.workflow.common.enums;

import java.util.Locale;

/**
 * 加签策略。
 *
 * <p>PARALLEL 保持历史行为：原任务与加签任务可同时处理，节点在两者完成后再终态。
 * BEFORE 表示加签任务先完成，原任务才可处理；AFTER 表示原任务先通过，加签任务才可处理。</p>
 */
public enum AddSignStrategy {
    PARALLEL,
    BEFORE,
    AFTER;

    /** 方法说明：解析新接口传入的策略；空值默认并行加签。 */
    public static AddSignStrategy parse(String value) {
        if (value == null || value.isBlank()) {
            return PARALLEL;
        }
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new IllegalArgumentException("addSign strategy must be PARALLEL, BEFORE or AFTER");
        }
    }
}
