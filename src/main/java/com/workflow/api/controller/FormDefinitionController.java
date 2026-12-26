/** 模块说明：表单定义管理与实时预览 REST 控制器（/api/v1/forms）。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.security.OperatorId;
import com.workflow.form.FormDefinitionService;
import com.workflow.form.FormModels;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/** 表单建模接口：支持草稿创建/编辑、发布不可变、派生新版本与设计器无状态预览求值。 */
@RestController
@RequestMapping("/api/v1/forms")
public class FormDefinitionController {
    private final FormDefinitionService service;

    public FormDefinitionController(FormDefinitionService service) {
        this.service = service;
    }

    /** 方法说明：查询当前租户下全部未归档表单定义。 */
    @GetMapping
    public ApiResponse<List<FormDefinitionService.FormDefinitionView>> listAll() {
        return ApiResponse.ok(service.listAll());
    }

    /** 方法说明：按 ID 查询表单定义详情。 */
    @GetMapping("/{id}")
    public ApiResponse<FormDefinitionService.FormDefinitionView> getById(@PathVariable Long id) {
        return ApiResponse.ok(service.getById(id));
    }

    /** 方法说明：按 formKey 与可选版本号查询表单定义（未传版本返回最新已发布版本）。 */
    @GetMapping("/by-key/{formKey}")
    public ApiResponse<FormDefinitionService.FormDefinitionView> getByKey(
            @PathVariable String formKey,
            @RequestParam(required = false) Integer version) {
        return ApiResponse.ok(service.getByKey(formKey, version));
    }

    /** 方法说明：创建表单草稿（自动分配递增版本号）。 */
    @PostMapping
    public ApiResponse<FormDefinitionService.FormDefinitionView> create(
            @RequestBody FormDefinitionService.UpsertFormRequest request,
            @OperatorId Long operatorId) {
        return ApiResponse.ok(service.createDraft(request, operatorId));
    }

    /** 方法说明：更新草稿表单；已发布版本返回 409 WF-3204。 */
    @PutMapping("/{id}")
    public ResponseEntity<ApiResponse<FormDefinitionService.FormDefinitionView>> updateDraft(
            @PathVariable Long id,
            @RequestBody FormDefinitionService.UpsertFormRequest request) {
        try {
            return ResponseEntity.ok(ApiResponse.ok(service.updateDraft(id, request)));
        } catch (IllegalStateException conflict) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(ApiResponse.error("WF-3204", conflict.getMessage(), false));
        }
    }

    /** 方法说明：发布表单草稿（发布后不可原地修改）。 */
    @PostMapping("/{id}/publish")
    public ResponseEntity<ApiResponse<FormDefinitionService.FormDefinitionView>> publish(@PathVariable Long id) {
        try {
            return ResponseEntity.ok(ApiResponse.ok(service.publish(id)));
        } catch (IllegalStateException conflict) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(ApiResponse.error("WF-3204", conflict.getMessage(), false));
        }
    }

    /** 方法说明：基于最新版本派生下一个草稿版本。 */
    @PostMapping("/{formKey}/versions")
    public ApiResponse<FormDefinitionService.FormDefinitionView> newVersion(
            @PathVariable String formKey,
            @OperatorId Long operatorId) {
        return ApiResponse.ok(service.createNextDraftVersion(formKey, operatorId));
    }

    /** 设计器预览求值请求体。 */
    public record EvaluatePreviewRequest(FormModels.FormSchema schema, Map<String, Object> data) {
    }

    /** 方法说明：设计器无状态预览（重算计算字段并返回显隐联动结果）。 */
    @PostMapping("/evaluate-preview")
    public ApiResponse<Map<String, Object>> evaluatePreview(@RequestBody EvaluatePreviewRequest request) {
        return ApiResponse.ok(service.evaluatePreview(request.schema(), request.data()));
    }
}
