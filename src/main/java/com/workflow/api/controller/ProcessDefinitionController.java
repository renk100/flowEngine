/** 模块说明：定义流程定义控制面 REST API。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.DeployProcessDefinitionRequest;
import com.workflow.api.dto.ProcessDefinitionView;
import com.workflow.definition.service.ProcessDefinitionService;
import jakarta.validation.Valid;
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

    /** 方法说明：软删除流程定义版本，保留历史数据但禁止新实例启动。 */
    @DeleteMapping("/definitions/{id}")
    public ApiResponse<Void> delete(@PathVariable Long id) {
        try {
            service.delete(id);
            return ApiResponse.ok(null);
        } catch (IllegalArgumentException notFound) {
            return ApiResponse.error("WF-1404", notFound.getMessage(), false);
        } catch (IllegalStateException conflict) {
            return ApiResponse.error("WF-3204", conflict.getMessage(), false);
        }
    }
}
