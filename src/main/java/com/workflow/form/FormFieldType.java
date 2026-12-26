/** 模块说明：表单字段类型枚举（覆盖标量、明细子表≤20行、附件URL引用≤5MB、计算字段与只读变量透视）。 */
package com.workflow.form;

/**
 * 一期支持的 15 种表单字段类型。
 * <p>附件类型仅存储 URL/文件中心路径元数据，不提供二进制上传。</p>
 */
public enum FormFieldType {
    TEXT,
    TEXTAREA,
    NUMBER,
    CURRENCY,
    DATE,
    DATETIME,
    RADIO,
    CHECKBOX,
    SELECT,
    SWITCH,
    USER,
    SUB_TABLE,
    ATTACHMENT,
    COMPUTED,
    VARIABLE_VIEW
}
