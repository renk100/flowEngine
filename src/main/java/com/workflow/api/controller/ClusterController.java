/** 模块说明：集群路由与身份查询端点——供网关按 instanceId 做归属路由。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.runtime.ownership.ShardOwnership;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 集群辅助端点。
 *
 * <p>多节点部署时，命令必须路由到实例的归属节点（否则返回 WF-3102 路由冲突）。
 * 引擎不内置 HTTP 转发（保持简单），由网关/负载均衡按本端点结果转发：
 * 网关可缓存 shard→owner 映射（仅 nodeCount 变更时失效），按 instanceId 做一致性路由。</p>
 */
@RestController
@RequestMapping("/api/v1/cluster")
public class ClusterController {
    private final ShardOwnership ownership;

    /** 方法说明：注入分片归属计算器。 */
    public ClusterController(ShardOwnership ownership) {
        this.ownership = ownership;
    }

    /** 方法说明：查询实例的归属节点（网关路由依据）：shardKey + ownerNodeId。 */
    @GetMapping("/shard-owner")
    public ApiResponse<Map<String, Object>> shardOwner(@RequestParam Long instanceId) {
        int shardKey = ownership.shardOf(instanceId);
        int ownerNodeId = ownership.ownerNodeOfShard(shardKey);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("instanceId", instanceId);
        body.put("shardKey", shardKey);
        body.put("ownerNodeId", ownerNodeId);
        body.put("localNodeId", ownership.nodeId());
        body.put("nodeCount", ownership.nodeCount());
        body.put("shardCount", ownership.shardCount());
        body.put("local", ownerNodeId == ownership.nodeId());
        return ApiResponse.ok(body);
    }

    /** 方法说明：查询本节点集群身份（运维/探活用）：nodeId、nodeCount、shardCount。 */
    @GetMapping("/identity")
    public ApiResponse<Map<String, Object>> identity() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("nodeId", ownership.nodeId());
        body.put("nodeCount", ownership.nodeCount());
        body.put("shardCount", ownership.shardCount());
        return ApiResponse.ok(body);
    }
}