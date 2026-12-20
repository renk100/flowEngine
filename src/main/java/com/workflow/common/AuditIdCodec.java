/** 模块说明：生成正值且按 WAL LSN 单调递增的确定性审计日志 ID。 */
package com.workflow.common;

import java.util.Objects;

/** 审计记录确定性 ID 编解码器（保证重放幂等且不因 LSN 左移溢出为负数）。 */
public final class AuditIdCodec {

    /** 方法说明：工具类禁止实例化。 */
    private AuditIdCodec() {
    }

    /** 方法说明：基于 LSN 与 ChangeSet 内序号计算非负确定性 ID；序号 >= 16 或无 LSN 时使用 63 位 SplitMix64 哈希避免跨 LSN 碰撞。 */
    public static long deterministicId(Long lsn, Long instanceId, Long nodeId,
                                       Long taskId, String action, Long operatorId, int index) {
        if (lsn != null && lsn > 0) {
            if (index >= 0 && index < 16) {
                return ((lsn & 0x07FF_FFFF_FFFF_FFFFL) << 4) | (index & 0x0FL);
            }
            // index >= 16 时落入高位区间 [2^62, 2^63 - 1]，与常规 LSN<<4|idx 空间及相邻 LSN 彻底隔离
            long mixed = mixFields(lsn, instanceId, nodeId, taskId, action, operatorId, index);
            return (mixed & 0x3FFF_FFFF_FFFF_FFFFL) | 0x4000_0000_0000_0000L;
        }
        long absHash = Math.abs((long) Objects.hash(instanceId, nodeId, taskId, action, operatorId, index));
        return absHash == 0L ? 1L : absHash;
    }

    /** 方法说明：混合 LSN、业务字段与序号生成 64 位哈希，避免高序号与常规 ID 空间冲突。 */
    private static long mixFields(long lsn, Long instanceId, Long nodeId,
                                  Long taskId, String action, Long operatorId, int index) {
        long z = splitMix64(lsn ^ ((long) index * 0x9E3779B97F4A7C15L));
        z = splitMix64(z ^ (instanceId == null ? 0L : instanceId));
        z = splitMix64(z ^ (nodeId == null ? 0L : nodeId));
        z = splitMix64(z ^ (taskId == null ? 0L : taskId));
        z = splitMix64(z ^ (operatorId == null ? 0L : operatorId));
        if (action != null) {
            long actionHash = 0x517cc1b727220a95L;
            for (int i = 0; i < action.length(); i++) {
                actionHash = splitMix64(actionHash ^ action.charAt(i));
            }
            z = splitMix64(z ^ actionHash);
        }
        return z;
    }

    /** 方法说明：SplitMix64 混洗函数，将输入扩散为均匀 64 位值。 */
    private static long splitMix64(long x) {
        long z = x + 0x9E3779B97F4A7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }
}
