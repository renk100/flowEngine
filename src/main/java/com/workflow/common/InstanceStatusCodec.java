/** 模块说明：流程实例状态与数据库 TINYINT 编码的唯一映射边界。 */
package com.workflow.common;

/**
 * 实例状态码编解码（process_instance.status 列的唯一映射实现）。
 *
 * <p>为什么独立成类：历史实现里写侧（StorageSink）与读侧（InstanceRepository）各有一份
 * switch，且把 REJECTED/CANCELED 都压成 2、读回一律 TERMINATED——信息有损，
 * 撤回后查询显示"已终止"而非"已撤回"。统一后编码可扩展且两端不会漂移。</p>
 *
 * <p>编码约定：0=RUNNING，1=COMPLETED，2=TERMINATED（历史值，保留原语义），
 * 3=CANCELED，4=REJECTED。</p>
 */
public final class InstanceStatusCodec {
    public static final int RUNNING = 0;
    public static final int COMPLETED = 1;
    public static final int TERMINATED = 2;
    public static final int CANCELED = 3;
    public static final int REJECTED = 4;

    /** 方法说明：工具类禁止实例化。 */
    private InstanceStatusCodec() {
    }

    /** 方法说明：状态字符串 → 数据库编码；未知状态按 RUNNING 处理。 */
    public static int encode(String status) {
        if (status == null) {
            return RUNNING;
        }
        return switch (status.toUpperCase()) {
            case "COMPLETED" -> COMPLETED;
            case "TERMINATED" -> TERMINATED;
            case "CANCELED" -> CANCELED;
            case "REJECTED" -> REJECTED;
            default -> RUNNING;
        };
    }

    /** 方法说明：数据库编码 → 状态字符串；未知编码按 RUNNING 处理。 */
    public static String decode(Integer code) {
        if (code == null) {
            return "RUNNING";
        }
        return switch (code) {
            case COMPLETED -> "COMPLETED";
            case TERMINATED -> "TERMINATED";
            case CANCELED -> "CANCELED";
            case REJECTED -> "REJECTED";
            default -> "RUNNING";
        };
    }
}
