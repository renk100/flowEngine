/** 模块说明：定义退回指定节点后的流向执行策略枚举。 */
package com.workflow.common.enums;

/** 退回后的流向策略：直送回退回发起节点、顺序向后执行、或由退回人当场选择。 */
public enum ReturnMode {
    /** 退回后顺序执行：A->B->C->D，D退回A，A完成后顺序走 B->C->D。 */
    SEQUENTIAL,
    /** 退回后直送：A->B->C->D，D退回A，A完成后直接回到 D（跳过 B、C）。 */
    DIRECT_RETURN,
    /** 由退回操作人在退回时手动选择 DIRECT_RETURN 或 SEQUENTIAL。 */
    USER_SELECT
}
