/** 模块说明：流程引擎源码文件 RouteInfo.java。 */
package com.workflow.resolver;

/** 任务到实例/节点/执行的映射；Redis 只做加速，MySQL 任务表是回源事实。 */
public record RouteInfo(Long instanceId, Long nodeId, Long tokenId) {

    /** 方法说明：创建不含 Token 映射的兼容路由（旧格式回填）。 */
    public RouteInfo(Long instanceId, Long nodeId) {
        this(instanceId, nodeId, null);
    }
}