/** 模块说明：实例不属于本节点时拒绝处理的路由异常（多节点部署）。 */
package com.workflow.runtime.ownership;

/**
 * 命令目标实例归属其他节点时抛出（静态分片路由约束）。
 *
 * <p>语义：这是"路由错误"而非"系统繁忙"——调用方（网关/客户端）应把请求转发到
 * {@link #ownerNodeId()} 对应的节点后重试，而不是盲目重试同一节点。
 * 由 {@code WorkflowExceptionHandler} 映射为 409 WF-3102（不可重试），
 * 与 WF-3501（繁忙可重试）严格区分，避免运维误判。</p>
 */
public class InstanceNotLocalException extends RuntimeException {
    /** 实例 ID（诊断用）。 */
    private final long instanceId;
    /** 应处理该实例的节点编号。 */
    private final int ownerNodeId;
    /** 当前节点编号。 */
    private final int localNodeId;

    /** 方法说明：创建实例路由异常，携带归属节点信息供网关/调用方转发。 */
    public InstanceNotLocalException(long instanceId, int ownerNodeId, int localNodeId) {
        super("instance " + instanceId + " belongs to node " + ownerNodeId
                + ", local node is " + localNodeId + "; route the request by instanceId");
        this.instanceId = instanceId;
        this.ownerNodeId = ownerNodeId;
        this.localNodeId = localNodeId;
    }

    /** 方法说明：返回实例 ID。 */
    public long instanceId() { return instanceId; }
    /** 方法说明：返回应处理该实例的归属节点编号。 */
    public int ownerNodeId() { return ownerNodeId; }
    /** 方法说明：返回当前处理请求的本地节点编号。 */
    public int localNodeId() { return localNodeId; }
}