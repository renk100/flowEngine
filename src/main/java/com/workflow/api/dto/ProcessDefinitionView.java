/** 模块说明：定义流程定义的 REST API 视图 DTO。 */
package com.workflow.api.dto;

import java.time.LocalDateTime;

/** 流程定义查询视图；version 和 startNodeKey 是运行时绑定所需的版本信息。 */
public record ProcessDefinitionView(
        Long id,
        String keyName,
        String name,
        int version,
        String startNodeKey,
        int nodeCount,
        String definitionJson,
        int status,
        LocalDateTime createdAt) {
}
