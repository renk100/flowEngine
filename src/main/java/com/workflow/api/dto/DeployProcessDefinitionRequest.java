/** 模块说明：定义发布流程定义的请求 DTO。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;

/** 流程定义发布请求；definitionJson 是待编译的流程图定义。 */
public record DeployProcessDefinitionRequest(
        @NotBlank(message = "keyName is required")
        String keyName,

        @NotBlank(message = "name is required")
        String name,

        @NotBlank(message = "definitionJson is required")
        String definitionJson) {
}
