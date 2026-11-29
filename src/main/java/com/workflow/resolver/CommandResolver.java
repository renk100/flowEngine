/** 模块说明：流程引擎源码文件 CommandResolver.java。 */
package com.workflow.resolver;

import com.workflow.api.dto.Command;

/**
 * Resolves partial command identifiers to instance/node routing and enqueues.
 */
public interface CommandResolver {
    /** 方法说明：查询 `resolve` 所需的运行时数据，并返回调用方继续处理。 */
    ResolveResult resolve(Command command);
}
