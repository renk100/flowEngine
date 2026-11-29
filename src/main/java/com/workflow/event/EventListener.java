/** 模块说明：定义批量事件回调监听器契约。 */
package com.workflow.event;

import java.util.List;

/**
 * 事件监听器：EventDispatcher 按批调用一次，监听器内部自行决定如何消费整批事件。
 *
 * 设计说明：
 * - 批量回调是核心契约：一次 OnEvents 携带整批事件，业务侧做批量通知/批量写入，避免逐条回调。
 * - 回调抛异常视为整批派发失败，由 Dispatcher 将整批标记为 FAILED（不阻塞后续批次）。
 */
@FunctionalInterface
public interface EventListener {
    /** 方法说明：批量消费一批已领取的事件。 */
    void onEvents(List<DispatchedEvent> events);
}