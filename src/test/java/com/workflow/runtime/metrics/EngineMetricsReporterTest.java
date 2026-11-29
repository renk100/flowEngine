package com.workflow.runtime.metrics;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;

/** 验证性能观测器默认关闭，不在正常业务进程中创建后台线程。 */
class EngineMetricsReporterTest {
    @Test
    void disabledReporterDoesNotStartBackgroundThread() {
        EngineMetricsReporter reporter = new EngineMetricsReporter(new EngineMetrics(), 0L);
        try {
            assertFalse(reporter.isRunning());
        } finally {
            reporter.close();
        }
    }
}
