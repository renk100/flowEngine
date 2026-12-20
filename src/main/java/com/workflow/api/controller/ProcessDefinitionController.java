/** 模块说明：定义流程定义控制面 REST API。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.DeployProcessDefinitionRequest;
import com.workflow.api.dto.ProcessDefinitionView;
import com.workflow.api.dto.UpdateDefinitionStatusRequest;
import com.workflow.definition.service.ProcessDefinitionService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Controller for managing and deploying process definitions.
 */
@RestController
@RequestMapping("/api/v1")
public class ProcessDefinitionController {
    private final ProcessDefinitionService service;

    /** 方法说明：注入流程定义服务。 */
    public ProcessDefinitionController(ProcessDefinitionService service) {
        this.service = service;
    }

    /** 方法说明：发布新的流程定义。 */
    @PostMapping("/definitions/deploy")
    public ApiResponse<ProcessDefinitionView> deploy(@Valid @RequestBody DeployProcessDefinitionRequest request) {
        try {
            return ApiResponse.ok(service.deploy(request));
        } catch (IllegalArgumentException invalid) {
            return ApiResponse.error("WF-1001", invalid.getMessage(), false);
        } catch (Exception error) {
            return ApiResponse.error("WF-3001", "process definition deploy failed: " + error.getMessage(), false);
        }
    }

    /** 方法说明：查询已发布的流程定义列表。 */
    @GetMapping("/definitions")
    public ApiResponse<List<ProcessDefinitionView>> listAll() {
        return ApiResponse.ok(service.listAll());
    }

    /** 方法说明：查询指定编号的流程定义详情。 */
    @GetMapping("/definitions/{id}")
    public ApiResponse<ProcessDefinitionView> getById(@PathVariable Long id) {
        try {
            return ApiResponse.ok(service.getById(id));
        } catch (IllegalArgumentException notFound) {
            return ApiResponse.error("WF-1404", notFound.getMessage(), false);
        }
    }

    /** 方法说明：删除从未创建过流程实例的定义版本；存在历史实例时返回 409 并提示不可删除。 */
    @DeleteMapping("/definitions/{id}")
    public ResponseEntity<ApiResponse<Void>> delete(@PathVariable Long id) {
        try {
            service.delete(id);
            return ResponseEntity.ok(ApiResponse.ok(null));
        } catch (IllegalArgumentException notFound) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(ApiResponse.error("WF-1404", notFound.getMessage(), false));
        } catch (IllegalStateException conflict) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(ApiResponse.error("WF-3204", conflict.getMessage(), false));
        }
    }

    /** 方法说明：切换流程定义启用状态；停用后不能发起新实例，已有实例仍可继续流转。 */
    @PostMapping("/definitions/{id}/status")
    public ResponseEntity<ApiResponse<ProcessDefinitionView>> updateStatus(
            @PathVariable Long id,
            @Valid @RequestBody UpdateDefinitionStatusRequest request) {
        try {
            return ResponseEntity.ok(ApiResponse.ok(service.updateStatus(id, request.status())));
        } catch (IllegalArgumentException invalid) {
            HttpStatus status = invalid.getMessage() != null
                    && invalid.getMessage().startsWith("Process definition not found")
                    ? HttpStatus.NOT_FOUND : HttpStatus.BAD_REQUEST;
            return ResponseEntity.status(status)
                    .body(ApiResponse.error(status == HttpStatus.NOT_FOUND ? "WF-1404" : "WF-1001",
                            invalid.getMessage(), false));
        } catch (IllegalStateException conflict) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(ApiResponse.error("WF-3204", conflict.getMessage(), false));
        } catch (com.workflow.definition.compiler.DefinitionCompileException invalidDefinition) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(ApiResponse.error("WF-3001", "流程定义编译校验失败，无法启用：" + invalidDefinition.getMessage(), false));
        }
    }
}
