/** 模块说明：流程引擎源码文件 ResolveResult.java。 */
package com.workflow.resolver;

/** 命令解析结果；accepted 仅表示已进入 Worker，不代表业务动作已经完成。 */
public record ResolveResult(boolean accepted, Long instanceId, Long nodeId) {
}
