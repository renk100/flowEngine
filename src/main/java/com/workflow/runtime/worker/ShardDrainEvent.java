/** 模块说明：LMAX RingBuffer 中复用的分片 drain 事件。 */
package com.workflow.runtime.worker;

/**
 * 一个可复用的分片 drain 任务载体。
 *
 * <p>RingBuffer 会复用事件对象，因此消费者执行后必须清除 Runnable 引用，避免命令闭包、
 * 变量或 Future 因槽位长期存活而被意外保留。</p>
 */
final class ShardDrainEvent {
    private Runnable runnable;

    /** 方法说明：在发布序号前写入本次需要执行的 drain 任务。 */
    void setRunnable(Runnable runnable) {
        this.runnable = runnable;
    }

    /** 方法说明：执行并在 finally 中清理槽位，确保异常也不会保留业务对象。 */
    void runAndClear() {
        Runnable task = runnable;
        try {
            if (task != null) {
                task.run();
            }
        } finally {
            runnable = null;
        }
    }
}
