/** 模块说明：流程变量落库编解码——统一 JSON 序列化，读侧无损还原类型。 */
package com.workflow.common;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.core.JacksonException;


/**
 * 流程变量编解码器（form_variable.var_value TEXT 列的唯一编解码边界）。
 *
 * <p>为什么统一 JSON：历史实现对数字/字符串/布尔用 {@code toString()} 落库，
 * 读侧直接回填字符串——审批写入 ack=5（数字），父流程回写与查询接口读回 "5"（字符串），
 * 类型信息永久丢失（字符串/数字条件判断、前端展示都会错）。JSON 编码可无损还原，
 * 解码对历史"纯文本"数据做兼容回退。</p>
 */
public final class VariableCodec {
    private static final ObjectMapper MAPPER = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();

    /** 方法说明：工具类禁止实例化。 */
    private VariableCodec() {
    }

    /** 方法说明：编码变量值为落库字符串；数字/布尔/字符串/对象/数组统一走 JSON。 */
    public static String encode(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return MAPPER.writeValueAsString(value);
        } catch (JacksonException error) {
            throw new IllegalArgumentException("无法编码流程变量: " + value, error);
        }
    }

    /** 方法说明：解码落库字符串为原始类型；非 JSON 的历史纯文本原样返回（兼容旧数据）。 */
    public static Object decode(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            return raw;
        }
        char first = trimmed.charAt(0);
        boolean looksJson = first == '{' || first == '[' || first == '"'
                || first == '-' || (first >= '0' && first <= '9')
                || "true".equals(trimmed) || "false".equals(trimmed) || "null".equals(trimmed);
        if (!looksJson) {
            return raw;
        }
        try {
            return MAPPER.readValue(trimmed, Object.class);
        } catch (Exception ignored) {
            return raw;
        }
    }
}
