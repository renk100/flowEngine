/** 模块说明：定义进入 Resolver、Worker 和 Workflow Kernel 的统一命令对象。 */
package com.workflow.api.dto;

import com.workflow.common.enums.ActionType;

import java.util.HashMap;
import java.util.Map;

/**
 * Workflow command DTO. Dependencies are plain Java types so controllers, jobs,
 * and tests can create commands without coupling to transport-specific classes.
 */
public class Command {
    private String commandId;
    private String traceId;
    private ActionType action;
    private Long operatorId;
    private String opinion;
    private Long instanceId;
    private Long nodeId;
    private Long taskId;
    private Long tokenId;
    private String targetNodeDefKey;
    private Long targetAssigneeId;
    private Long expectedVersion;
    private Integer chainDepth;
    private Map<String, Object> extra = new HashMap<>();

    /** 方法说明：生成由流程实例和节点组成的稳定路由键，保证同一节点命令进入同一分片。 */
    public String routingKey() {
        return instanceId + ":" + nodeId;
    }

    /** 方法说明：读取对象的 `commandId` 属性，向调用方提供当前运行时数据。 */
    public String getCommandId() {
        return commandId;
    }

    /** 方法说明：更新对象的 `commandId` 属性，保持后续处理使用最新运行时状态。 */
    public void setCommandId(String commandId) {
        this.commandId = commandId;
    }

    /** 方法说明：读取对象的 `traceId` 属性，向调用方提供当前运行时数据。 */
    public String getTraceId() {
        return traceId;
    }

    /** 方法说明：更新对象的 `traceId` 属性，保持后续处理使用最新运行时状态。 */
    public void setTraceId(String traceId) {
        this.traceId = traceId;
    }

    /** 方法说明：读取对象的 `action` 属性，向调用方提供当前运行时数据。 */
    public ActionType getAction() {
        return action;
    }

    /** 方法说明：更新对象的 `action` 属性，保持后续处理使用最新运行时状态。 */
    public void setAction(ActionType action) {
        this.action = action;
    }

    /** 方法说明：读取对象的 `operatorId` 属性，向调用方提供当前运行时数据。 */
    public Long getOperatorId() {
        return operatorId;
    }

    /** 方法说明：更新对象的 `operatorId` 属性，保持后续处理使用最新运行时状态。 */
    public void setOperatorId(Long operatorId) {
        this.operatorId = operatorId;
    }

    /** 方法说明：读取对象的 `opinion` 属性，向调用方提供当前运行时数据。 */
    public String getOpinion() {
        return opinion;
    }

    /** 方法说明：更新对象的 `opinion` 属性，保持后续处理使用最新运行时状态。 */
    public void setOpinion(String opinion) {
        this.opinion = opinion;
    }

    /** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
    public Long getInstanceId() {
        return instanceId;
    }

    /** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时状态。 */
    public void setInstanceId(Long instanceId) {
        this.instanceId = instanceId;
    }

    /** 方法说明：读取对象的 `nodeId` 属性，向调用方提供当前运行时数据。 */
    public Long getNodeId() {
        return nodeId;
    }

    /** 方法说明：更新对象的 `nodeId` 属性，保持后续处理使用最新运行时状态。 */
    public void setNodeId(Long nodeId) {
        this.nodeId = nodeId;
    }

    /** 方法说明：读取对象的 `taskId` 属性，向调用方提供当前运行时数据。 */
    public Long getTaskId() {
        return taskId;
    }

    /** 方法说明：更新对象的 `taskId` 属性，保持后续处理使用最新运行时状态。 */
    public void setTaskId(Long taskId) {
        this.taskId = taskId;
    }

    /** 方法说明：读取命令所属 Token ID（路由回填，用于 L1 缓存命中）。 */
    public Long getTokenId() {
        return tokenId;
    }

    /** 方法说明：更新命令所属 Token ID。 */
    public void setTokenId(Long tokenId) {
        this.tokenId = tokenId;
    }

    /** 方法说明：读取对象的 `targetNodeDefKey` 属性，向调用方提供当前运行时数据。 */
    public String getTargetNodeDefKey() {
        return targetNodeDefKey;
    }

    /** 方法说明：更新对象的 `targetNodeDefKey` 属性，保持后续处理使用最新运行时状态。 */
    public void setTargetNodeDefKey(String targetNodeDefKey) {
        this.targetNodeDefKey = targetNodeDefKey;
    }

    /** 方法说明：读取对象的 `targetAssigneeId` 属性，向调用方提供当前运行时数据。 */
    public Long getTargetAssigneeId() {
        return targetAssigneeId;
    }

    /** 方法说明：更新对象的 `targetAssigneeId` 属性，保持后续处理使用最新运行时状态。 */
    public void setTargetAssigneeId(Long targetAssigneeId) {
        this.targetAssigneeId = targetAssigneeId;
    }

    /** 方法说明：读取对象的 `expectedVersion` 属性，向调用方提供当前运行时数据。 */
    public Long getExpectedVersion() {
        return expectedVersion;
    }

    /** 方法说明：更新对象的 `expectedVersion` 属性，保持后续处理使用最新运行时状态。 */
    public void setExpectedVersion(Long expectedVersion) {
        this.expectedVersion = expectedVersion;
    }

    /** 方法说明：读取对象的 `chainDepth` 属性，向调用方提供当前运行时数据。 */
    public Integer getChainDepth() {
        return chainDepth;
    }

    /** 方法说明：更新对象的 `chainDepth` 属性，保持后续处理使用最新运行时状态。 */
    public void setChainDepth(Integer chainDepth) {
        this.chainDepth = chainDepth;
    }

    /** 方法说明：读取对象的 `extra` 属性，向调用方提供当前运行时数据。 */
    public Map<String, Object> getExtra() {
        return extra;
    }

    /** 方法说明：更新对象的 `extra` 属性，保持后续处理使用最新运行时状态。 */
    public void setExtra(Map<String, Object> extra) {
        this.extra = extra == null ? new HashMap<>() : extra;
    }
}
