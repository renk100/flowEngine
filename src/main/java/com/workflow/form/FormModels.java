/** 模块说明：表单选项与子表列定义记录。 */
package com.workflow.form;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/** 表单字段模型值对象。 */
public final class FormModels {
    private FormModels() {
    }

    /** 单选/多选/下拉选项。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record FormOption(String label, String value) {
    }

    /** 子表列定义（禁止子表嵌套子表）。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record FormSubColumnDef(
            String key,
            String label,
            FormFieldType type,
            boolean required,
            Integer scale,
            List<FormOption> options,
            Object defaultValue) {
        public FormSubColumnDef {
            options = List.copyOf(options == null ? List.of() : options);
        }
    }

    /** 单个表单字段定义。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record FormFieldDef(
            String key,
            String label,
            FormFieldType type,
            boolean required,
            Object defaultValue,
            String placeholder,
            Integer scale,
            List<FormOption> options,
            List<FormSubColumnDef> columns,
            Integer maxRows,
            Integer maxFiles,
            Long maxSizeBytes,
            String formula,
            String visibleWhen,
            String boundVariableKey,
            boolean spanFull) {
        public FormFieldDef {
            options = List.copyOf(options == null ? List.of() : options);
            columns = List.copyOf(columns == null ? List.of() : columns);
        }
    }

    /** 完整表单 Schema。 */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record FormSchema(List<FormFieldDef> fields) {
        public FormSchema {
            fields = List.copyOf(fields == null ? List.of() : fields);
        }

        public static FormSchema empty() {
            return new FormSchema(List.of());
        }
    }
}
