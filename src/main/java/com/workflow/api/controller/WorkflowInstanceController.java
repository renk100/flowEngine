/** 模块说明：实现流程实例查询和发起的 REST 控制器，区分强一致和弱一致查询路径。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.StartWorkflowHttpRequest;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.DefinitionTrajectoryView;
import com.workflow.instance.InstanceGraphPreviewService;
import com.workflow.instance.InstanceGraphPreviewView;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.WorkflowInstanceNotFoundException;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.instance.WorkflowStatusView;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import com.workflow.instance.SubProcessLinkView;


/**
 * 流程实例生命周期操作和查询的 REST 控制器。
 *
 * 查询路径区分（编码规范要求）：
 * - 强一致（read-after-write）：detail / status / current-nodes → 走 InstanceQueryService 读内存态
 *   保证用户提交审批后立即查询能看到最新状态。
 * - 弱一致（eventual consistency）：records → 走 DB 直读
 *   接受 WAL 落库窗口内 <500ms 滞后，适用于历史记录、待办列表等聚合查询。
 */
@RestController
@RequestMapping("/api/v1")
public class WorkflowInstanceController {
    private final WorkflowInstanceService service;
    private final InstanceQueryService instanceQueryService;
    private InstanceGraphPreviewService graphPreviewService;

    /** 方法说明：注入流程实例服务和强一致查询服务，创建控制器。 */
    public WorkflowInstanceController(WorkflowInstanceService service, InstanceQueryService instanceQueryService) {
        this.service = service;
        this.instanceQueryService = instanceQueryService;
    }

    /** 方法说明：可选注入运行图全景预览服务（保持旧 2 参构造函数兼容既有单测）。 */
    @Autowired(required = false)
    public void setGraphPreviewService(InstanceGraphPreviewService graphPreviewService) {
        this.graphPreviewService = graphPreviewService;
    }

    /** 方法说明：发起流程实例，返回创建成功的流程实例视图。 */
    @PostMapping("/instances/start")
    public ApiResponse<WorkflowInstanceView> start(@Valid @RequestBody StartWorkflowHttpRequest request) {
        return execute(() -> service.start(request.toServiceRequest()));
    }

    /**
     * 强一致查询：实例详情。
     * 走 InstanceQueryService，叠加未落库的节点终态变更。
     */
    @GetMapping("/instances/{instanceId}")
    public ApiResponse<WorkflowInstanceView> detail(@PathVariable Long instanceId) {
        return execute(() -> instanceQueryService.queryDetail(instanceId)
                .orElseThrow(() -> new WorkflowInstanceNotFoundException(instanceId)));
    }

    /**
     * 强一致查询：实例运行状态。
     * 走 InstanceQueryService，叠加未落库的节点终态，保证提交审批后立即查询状态正确。
     */
    @GetMapping("/instances/{instanceId}/status")
    public ApiResponse<WorkflowStatusView> status(@PathVariable Long instanceId) {
        return execute(() -> instanceQueryService.queryStatus(instanceId)
                .orElseThrow(() -> new WorkflowInstanceNotFoundException(instanceId)));
    }

    /**
     * 强一致查询：当前活动节点列表。
     * 走 InstanceQueryService 读 Token 缓存和仓库，不走 DB 业务表。
     */
    @GetMapping("/instances/{instanceId}/current-nodes")
    public ApiResponse<List<CurrentNodeView>> currentNodes(@PathVariable Long instanceId) {
        return execute(() -> instanceQueryService.queryCurrentNodes(instanceId));
    }

    /**
     * 强一致查询：实例当前变量帧。
     * 合并启动基线、持久化表单变量与未落库缓存变更，与条件路由求值使用同一份最新值。
     */
    @GetMapping("/instances/{instanceId}/variables")
    public ApiResponse<Map<String, Object>> variables(@PathVariable Long instanceId) {
        return execute(() -> instanceQueryService.queryVariables(instanceId));
    }

    /**
     * 强一致查询：运行图全景预览（节点状态、子流程阻塞等待汇总、下游分支与审批人尽力预测）。
     */
    @GetMapping("/instances/{instanceId}/graph-preview")
    public ApiResponse<InstanceGraphPreviewView> graphPreview(@PathVariable Long instanceId) {
        if (graphPreviewService == null) {
            throw new IllegalArgumentException("graph preview service is not configured");
        }
        // 实例不存在时交由 WorkflowExceptionHandler 统一映射 404 / WF-1404，避免返回成功壳
        return ApiResponse.ok(graphPreviewService.preview(instanceId));
    }

    /**
     * 弱一致查询：节点流转历史记录。
     * 走 DB 直读，接受 WAL 落库窗口内 <500ms 滞后，适用于历史记录聚合查询。
     */
    @GetMapping("/instances/{instanceId}/records")
    public ApiResponse<List<WorkflowRecordView>> records(@PathVariable Long instanceId) {
        return execute(() -> service.records(instanceId));
    }

    /** 方法说明：按流程定义查询最近流程实例，避免前端要求用户手工输入实例 ID。 */
    @GetMapping("/definitions/{processDefId}/instances")
    public ApiResponse<List<WorkflowInstanceView>> instancesByDefinition(@PathVariable Long processDefId) {
        return execute(() -> service.listByProcessDefId(processDefId));
    }

    /**
     * 弱一致查询：按流程定义聚合最近实例的节点轨迹热力。
     * 供流程管理页查看哪些节点和路径实际被经过。
     */
    @GetMapping("/definitions/{processDefId}/trajectory")
    public ApiResponse<DefinitionTrajectoryView> trajectoryByDefinition(@PathVariable Long processDefId) {
        return execute(() -> service.trajectoryByProcessDefId(processDefId));
    }

    /**
     * 弱一致查询：父流程视角的子流程关系列表（含完成状态）。
     * 供运行控台追踪父子流程执行轨迹。
     */
    @GetMapping("/instances/{instanceId}/sub-processes")
    public ApiResponse<List<SubProcessLinkView>> subProcesses(@PathVariable Long instanceId) {
        return execute(() -> service.subProcessLinks(instanceId));
    }

    /**
     * 弱一致查询：子流程实例的父流程实例视图；非子流程实例返回 null。
     */
    @GetMapping("/instances/{instanceId}/parent")
    public ApiResponse<WorkflowInstanceView> parent(@PathVariable Long instanceId) {
        return execute(() -> service.parentOf(instanceId));
    }

    /** 方法说明：包裹服务调用，将已知异常映射为统一 ApiResponse。 */
    private <T> ApiResponse<T> execute(Supplier<T> action) {
        try {
            return ApiResponse.ok(action.get());
        } catch (WorkflowInstanceNotFoundException notFound) {
            return ApiResponse.error("WF-1404", notFound.getMessage(), false);
        } catch (IllegalArgumentException invalid) {
            return ApiResponse.error("WF-1001", invalid.getMessage(), false);
        }
    }
}
