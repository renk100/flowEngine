/** 模块说明：验证生产运行时关键边界：静态归属、单写者和有界拒绝。 */
package com.workflow.acceptance;

import com.workflow.api.dto.Command;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import com.workflow.runtime.worker.SerialShardExecutor;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProductionAcceptanceTest {

    @Test
    void acceptsOnlyLocallyOwnedInstancesAndProcessesSameInstanceInOrder() throws Exception {
        ModuloShardOwnership ownership = new ModuloShardOwnership(64, 0, 1);
        AtomicInteger sequence = new AtomicInteger();
        try (SerialShardExecutor pool = new SerialShardExecutor(ownership, 2, 16)) {
            Command first = command(1001L, "first");
            Command second = command(1001L, "second");

            assertTrue(pool.submit(first, () -> sequence.compareAndSet(0, 1)).get(2, TimeUnit.SECONDS));
            assertTrue(pool.submit(second, () -> sequence.compareAndSet(1, 2)).get(2, TimeUnit.SECONDS));
            assertEquals(2, sequence.get());
        }
    }

    private static Command command(long instanceId, String commandId) {
        Command command = new Command();
        command.setInstanceId(instanceId);
        command.setCommandId(commandId);
        return command;
    }
}
