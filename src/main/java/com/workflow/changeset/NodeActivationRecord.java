/** 模块说明：流程引擎源码文件 NodeActivationRecord.java。 */
package com.workflow.changeset;

/**
 * Cross-node activation record stored in WAL for reliable replay.
 */
public record NodeActivationRecord(Long instanceId, String targetNodeDefKey, int chainDepth) {

    /** 方法说明：复制跨节点记录并将链路深度减一，限制自动跳转链路长度。 */
    public NodeActivationRecord withDecrementedDepth() {
        return new NodeActivationRecord(instanceId, targetNodeDefKey, chainDepth - 1);
    }
}
