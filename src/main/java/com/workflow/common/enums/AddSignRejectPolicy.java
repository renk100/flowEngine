/** 模块说明：定义前/后加签遇到拒绝时的处置方式。 */
package com.workflow.common.enums;

import java.util.Locale;

/**
 * 加签拒绝处置策略。
 *
 * <p>TERMINATE 保持默认行为：拒绝直接结束当前节点。
 * HANDOFF_TO_ADDER 会创建新的“最终决定”任务给原加签人，由其通过或拒绝决定节点结果。</p>
 */
public enum AddSignRejectPolicy {
    TERMINATE,
    HANDOFF_TO_ADDER;

    /** 方法说明：解析请求或持久化值，缺省保持历史的拒绝即结束行为。 */
    public static AddSignRejectPolicy parse(String value) {
        if (value == null || value.isBlank()) {
            return TERMINATE;
        }
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException error) {
            throw new IllegalArgumentException("addSign rejectPolicy must be TERMINATE or HANDOFF_TO_ADDER");
        }
    }
}
