/** 模块说明：流程引擎统一分片键计算：MurmurHash3 fmix64 强混洗，避免雪花 ID 的 Long.hashCode 聚集。 */
package com.workflow.common;

/**
 * 分片键统一入口。
 *
 * 设计说明：Long.hashCode（高32^低32）对雪花 ID（timestamp<<22|seq 的结构化连续值）
 * 聚集严重（实测 4 万实例只落 72/4096 个分片）；fmix64 是 MurmurHash3 的最终混洗，
 * 对连续输入分布均匀。所有分片归属（命令池、WAL 通道、WriteBuffer、落库偏移）必须
 * 使用同一函数，否则恢复/检查点按分片对齐会错位。
 */
public final class ShardHash {
    /** 方法说明：工具类禁止实例化。 */
    private ShardHash() {
    }

    /** 方法说明：计算实例的稳定分片键（0..shardCount-1）。 */
    public static int shardOf(long instanceId, int shardCount) {
        return Math.floorMod(fmix64(instanceId), shardCount);
    }

    /** 方法说明：MurmurHash3 finalizer。 */
    public static long fmix64(long k) {
        long x = k;
        x ^= x >>> 33;
        x *= 0xff51afd7ed558ccdL;
        x ^= x >>> 33;
        x *= 0xc4ceb9fe1a85ec53L;
        x ^= x >>> 33;
        return x;
    }
}