/** 模块说明：定义流程定义已停用/已删除导致不能发起实例的业务异常。 */
package com.workflow.instance;

/**
 * 流程定义当前不允许发起新实例（停用或已删除）时抛出。
 *
 * <p>仅拦截新实例启动，不影响已有实例继续流转与历史查询。</p>
 */
public class ProcessDefinitionDisabledException extends RuntimeException {

    /** 方法说明：创建带可读原因的流程定义不可用异常。 */
    public ProcessDefinitionDisabledException(String message) {
        super(message);
    }
}
