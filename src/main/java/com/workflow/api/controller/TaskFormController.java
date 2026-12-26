/** 模块说明：发起表单与审批任务表单渲染查询接口（服务端裁剪 HIDDEN 字段并透视只读流程变量）。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.TaskView;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.form.FormSubmissionCoordinator;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.tenant.TenantContext;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.Objects;

/** 提供 {@code GET /api/v1/definitions/{id}/start-form} 与 {@code GET /api/v1/tasks/{taskId}/form}。 */
@RestController
@RequestMapping("/api/v1")
public class TaskFormController {
    private final ProcessDefinitionRepository definitionRepository;
    private final ProcessDefinitionRegistry definitionRegistry;
    private final InstanceQueryService instanceQueryService;
    private final TaskQueryController taskQueryController;
    private final FormSubmissionCoordinator coordinator;

    public TaskFormController(ProcessDefinitionRepository definitionRepository,
                              ProcessDefinitionRegistry definitionRegistry,
                              InstanceQueryService instanceQueryService,
                              TaskQueryController taskQueryController,
                              FormSubmissionCoordinator coordinator) {
        this.definitionRepository = definitionRepository;
        this.definitionRegistry = definitionRegistry;
        this.instanceQueryService = instanceQueryService;
        this.taskQueryController = taskQueryController;
        this.coordinator = coordinator;
    }

    /** 方法说明：获取指定流程定义版本的发起表单 Schema 与默认值。 */
    @GetMapping("/definitions/{id}/start-form")
    public ApiResponse<FormSubmissionCoordinator.FormRenderView> getStartForm(@PathVariable Long id) {
        ProcessDefinitionEntity entity = definitionRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found: " + id));
        CompiledDefinition compiled = definitionRegistry.find(id, entity.getVersion()).orElse(null);
        return ApiResponse.ok(coordinator.buildStartFormView(compiled));
    }

    /** 方法说明：获取指定任务关联的表单 Schema、当前/历史修订数据及本节点字段权限（已裁剪 HIDDEN 字段）。 */
    @GetMapping("/tasks/{taskId}/form")
    public ApiResponse<FormSubmissionCoordinator.FormRenderView> getTaskForm(@PathVariable Long taskId) {
        TaskView task = taskQueryController.getTask(taskId).data();
        if (task == null) {
            return ApiResponse.error("WF-1404", "task not found: " + taskId, false);
        }
        WorkflowInstanceView inst = instanceQueryService.queryDetail(task.instanceId()).orElse(null);
        if (inst == null) {
            return ApiResponse.ok(FormSubmissionCoordinator.FormRenderView.none());
        }
        CompiledDefinition compiled = definitionRegistry.find(inst.processDefId(), inst.definitionVersion()).orElse(null);
        ExecutionGraphNode nodeDef = (compiled != null && task.nodeDefKey() != null && compiled.graph() != null)
                ? compiled.graph().node(task.nodeDefKey()).orElse(null) : null;
        Map<String, Object> variables = instanceQueryService.queryVariables(task.instanceId());
        boolean pending = Objects.equals(task.status(), 0);
        return ApiResponse.ok(coordinator.buildTaskFormView(
                TenantContext.currentOrLegacy(),
                task.instanceId(),
                taskId,
                pending,
                compiled,
                nodeDef,
                variables,
                inst.pendingBackfillVars()));
    }
}
