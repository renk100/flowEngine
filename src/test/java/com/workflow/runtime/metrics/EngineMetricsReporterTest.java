package com.workflow.runtime.metrics;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;

/** 验证性能观测器默认关闭，不在正常业务进程中创建后台线程。 */
class EngineMetricsReporterTest {
    @Test
    /** 方法说明：配置上报间隔为 0 时指标上报器保持关闭，不启动后台线程。 */
    void disabledReporterDoesNotStartBackgroundThread() {
        EngineMetricsReporter reporter = new EngineMetricsReporter(new EngineMetrics(), 0L);
        try {
            assertFalse(reporter.isRunning());
        } finally {
            reporter.close();
        }
    }
}
