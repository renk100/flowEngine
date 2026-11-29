/** 模块说明：定义编译后不可变的人工任务超时策略。 */
package com.workflow.definition.model;

import com.workflow.common.enums.TimeoutAction;

/**
 * 节点级超时策略。afterSeconds 为从任务创建时刻开始计算的相对时长；
 * notify 表示超时时是否额外产生 TASK_TIMEOUT_NOTIFICATION 事件。
 */
public record TimeoutPolicy(long afterSeconds, TimeoutAction action, boolean notifyEnabled) {
    /** 方法说明：创建未启用超时的默认策略。 */
    public static TimeoutPolicy disabled() {
        return new TimeoutPolicy(0L, TimeoutAction.NOTIFY, false);
    }

    /** 方法说明：校验超时时长和动作，防止编译产物携带不可执行配置。 */
    public TimeoutPolicy {
        if (afterSeconds < 0) {
            throw new IllegalArgumentException("timeout afterSeconds cannot be negative");
        }
        if (action == null) {
            throw new IllegalArgumentException("timeout action is required");
        }
        if (afterSeconds == 0 && notifyEnabled) {
            throw new IllegalArgumentException("notify-only timeout must have afterSeconds > 0");
        }
    }

    /** 方法说明：判断当前节点是否配置了有效超时。 */
    public boolean enabled() {
        return afterSeconds > 0;
    }
}
