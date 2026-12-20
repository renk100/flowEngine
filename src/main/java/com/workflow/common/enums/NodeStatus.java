/** 模块说明：流程引擎源码文件 NodeStatus.java。 */
package com.workflow.common.enums;

/** 节点聚合持久化状态；code 由 node_aggregate.status 使用。 */
public enum NodeStatus {
    PENDING(0),
    APPROVED(1),
    REJECTED(2),
    JUMPED(3),
    VOIDED(4);

    public final int code;

    /** 方法说明：绑定持久化状态编码。 */
    NodeStatus(int code) {
        this.code = code;
    }
}
