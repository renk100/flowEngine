/** 模块说明：流程定义级变量存储策略（LENIENT 兼容全收 / USED_ONLY 仅保留被引用字段）。 */
package com.workflow.common.enums;

/**
 * 流程变量保存策略：
 * <ul>
 *   <li>{@link #LENIENT}：存量默认模式，所有传入变量原样保存，保证向后兼容；</li>
 *   <li>{@link #USED_ONLY}：仅保留编译期静态分析引用到的变量及显式声明/回写变量，未引用字段丢弃并返回提示。</li>
 * </ul>
 */
public enum VariableMode {
    LENIENT,
    USED_ONLY
}
