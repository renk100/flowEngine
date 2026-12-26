/** 模块说明：定义业务级 JavaTaskHandler 返回给引擎的标准化执行结果。 */
package com.workflow.runtime.node;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 业务级 Java 自动节点执行结果。
 *
 * <p>引擎会自动将 {@code outputVariables} 合并进本次 {@code ChangeSet} 的 {@code FormVariableChange}
 * 并随 WAL 原子提交，写入一条脱敏审计记录，再按 {@code wait} / {@code nextNodeKey} / 节点出边路由推进流程。</p>
 */
public record JavaTaskResult(
        Map<String, Object> outputVariables,
        String nextNodeKey,
        String opinion,
        boolean suspend) {

    /** 方法说明：规范化输出变量与可选路由/摘要字段，保证结果对象不可变。 */
    public JavaTaskResult {
        if (outputVariables == null || outputVariables.isEmpty()) {
            outputVariables = Map.of();
        } else {
            outputVariables = Collections.unmodifiableMap(new LinkedHashMap<>(outputVariables));
        }
        nextNodeKey = (nextNodeKey == null || nextNodeKey.isBlank()) ? null : nextNodeKey.trim();
        opinion = (opinion == null || opinion.isBlank()) ? null : opinion.trim();
    }

    /** 方法说明：构造无变量变更、按默认出边继续流转的成功结果。 */
    public static JavaTaskResult ok() {
        return new JavaTaskResult(Map.of(), null, null, false);
    }

    /** 方法说明：构造带审计说明、按默认出边继续流转的成功结果。 */
    public static JavaTaskResult ok(String opinion) {
        return new JavaTaskResult(Map.of(), null, opinion, false);
    }

    /** 方法说明：构造回写流程变量并按默认出边（含条件边求值）继续流转的结果。 */
    public static JavaTaskResult withVariables(Map<String, Object> outputVariables) {
        return new JavaTaskResult(outputVariables, null, null, false);
    }

    /** 方法说明：构造回写流程变量并附带审计摘要的结果。 */
    public static JavaTaskResult withVariables(Map<String, Object> outputVariables, String opinion) {
        return new JavaTaskResult(outputVariables, null, opinion, false);
    }

    /** 方法说明：构造显式指定下一个流转目标节点的结果（目标必须在当前流程图中存在）。 */
    public static JavaTaskResult routeTo(String nextNodeKey, Map<String, Object> outputVariables, String opinion) {
        if (nextNodeKey == null || nextNodeKey.isBlank()) {
            throw new IllegalArgumentException("nextNodeKey is required");
        }
        return new JavaTaskResult(outputVariables, nextNodeKey, opinion, false);
    }

    /** 方法说明：构造停留等待结果（Token 留在当前节点不推进，供自定义定时/外部回调场景使用）。 */
    public static JavaTaskResult waiting(Map<String, Object> outputVariables, String opinion) {
        return new JavaTaskResult(outputVariables, null, opinion, true);
    }
}
