/** 模块说明：审批节点级表单权限配置（默认权限、字段覆盖矩阵与驳回必填开关）。 */
package com.workflow.definition.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 节点表单配置：
 * <ul>
 *   <li>{@code fieldPermissions}：按字段 key 覆盖权限（{@code EDITABLE/READONLY/HIDDEN}）与节点级 {@code required}；</li>
 *   <li>{@code validateOnReject}：驳回时是否校验必填，默认 {@code false}。</li>
 * </ul>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record NodeFormConfig(
        String formKey,
        Integer formVersion,
        FieldAccess defaultAccess,
        Map<String, FieldPermissionRule> fieldPermissions,
        boolean validateOnReject) {

    private static final NodeFormConfig EMPTY =
            new NodeFormConfig(null, null, FieldAccess.READONLY, Map.of(), false);

    /** 单字段权限覆盖规则。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record FieldPermissionRule(FieldAccess access, Boolean required) {
    }

    public NodeFormConfig {
        formKey = (formKey == null || formKey.isBlank()) ? null : formKey.trim();
        if (defaultAccess == null) {
            defaultAccess = FieldAccess.READONLY;
        }
        fieldPermissions = (fieldPermissions == null || fieldPermissions.isEmpty())
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(fieldPermissions));
    }

    public static NodeFormConfig empty() {
        return EMPTY;
    }

    /** 方法说明：解析指定字段在本节点的生效访问权限。 */
    public FieldAccess accessOf(String fieldKey) {
        FieldPermissionRule rule = fieldPermissions.get(fieldKey);
        return (rule != null && rule.access() != null) ? rule.access() : defaultAccess;
    }

    /** 方法说明：解析指定字段在本节点是否必填（仅 EDITABLE 字段可作为必填项）。 */
    public boolean isRequired(String fieldKey, boolean schemaRequired) {
        if (accessOf(fieldKey) != FieldAccess.EDITABLE) {
            return false;
        }
        FieldPermissionRule rule = fieldPermissions.get(fieldKey);
        return (rule != null && rule.required() != null) ? rule.required() : schemaRequired;
    }
}
