/** 模块说明：任务级撤回（取回）业务拦截异常，对应不可重试的 409 冲突。 */
package com.workflow.runtime.recall;

/**
 * 撤回条件不满足时抛出的明确业务异常（如：下游已处理、非原操作人、流程已终态且未开启终态撤回等）。
 * 该异常属于确定性业务拒绝，调用方不应携带相同参数盲目重试。
 */
public class RecallNotAllowedException extends RuntimeException {

    /** 方法说明：构造不可撤回原因异常。 */
    public RecallNotAllowedException(String message) {
        super(message);
    }
}
