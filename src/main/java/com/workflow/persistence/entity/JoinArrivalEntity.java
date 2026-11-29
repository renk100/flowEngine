/** 模块说明：流程引擎源码文件 JoinArrivalEntity.java。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * MyBatis entity mapped to join_arrival.
 */
public class JoinArrivalEntity {
    private Long instanceId;
    private String joinNodeKey;
    private Long tokenId;
    private LocalDateTime arrivedAt;

    /** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时状态。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    /** 方法说明：读取对象的 `joinNodeKey` 属性，向调用方提供当前运行时数据。 */
    public String getJoinNodeKey() { return joinNodeKey; }
    /** 方法说明：更新对象的 `joinNodeKey` 属性，保持后续处理使用最新运行时状态。 */
    public void setJoinNodeKey(String joinNodeKey) { this.joinNodeKey = joinNodeKey; }
    /** 方法说明：读取对象的 `tokenId` 属性，向调用方提供当前运行时数据。 */
    public Long getTokenId() { return tokenId; }
    /** 方法说明：更新对象的 `tokenId` 属性，保持后续处理使用最新运行时状态。 */
    public void setTokenId(Long tokenId) { this.tokenId = tokenId; }
    /** 方法说明：读取对象的 `arrivedAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getArrivedAt() { return arrivedAt; }
    /** 方法说明：更新对象的 `arrivedAt` 属性，保持后续处理使用最新运行时状态。 */
    public void setArrivedAt(LocalDateTime arrivedAt) { this.arrivedAt = arrivedAt; }
}