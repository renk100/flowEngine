/** 模块说明：定义写命令请求的统一契约，供操作人解析和幂等边界复用。 */
package com.workflow.api.dto;

/**
 * 写命令请求：提供幂等键，并保留可选的请求体操作人字段以兼容无网关本地联调。
 */
public interface CommandRequest {
    /** 客户端生成的幂等命令号。 */
    String commandId();

    /** 请求体自报的操作人；生产环境应优先使用可信网关请求头。 */
    Long operatorId();
}
