/** 模块说明：定义父流程视角的子流程关系读模型，供运行控台追踪父子流程。 */
package com.workflow.instance;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 父子流程关系读模型：一个父流程节点下的全部子流程关系及其运行状态。
 *
 * <p>覆盖子流程三种模式的统一呈现：</p>
 * <ul>
 *   <li>{@code INSTANCE}：独立实例模式（subProcessKeys/动态解析）——childInstanceId 非空，
 *       子实例有独立的 Token/任务/流转记录，status 为关系状态（CREATED/COMPLETED/…）；</li>
 *   <li>{@code INLINE}：内联片段模式（subProcessStartNodeKey）——同实例内的 SUB_PROCESS 作用域子 Token，
 *       childInstanceId 为空，childTokenId/currentNodeKey/tokenState 描述子 Token 运行态，
 *       任务与父实例同属（父实例任务列表已包含）；</li>
 *   <li>{@code DYNAMIC}：动态解析器模式——解析结果按独立实例落库，因此呈现为 INSTANCE 条目
 *       （childProcessKey 为解析出的流程 key）。</li>
 * </ul>
 */
public record SubProcessLinkView(
        Long childInstanceId,
        Long childProcessDefId,
        int childProcessDefVersion,
        String childProcessKey,
        String status,
        String completionCondition,
        int requiredCount,
        String onErrorPolicy,
        List<String> writebackVariables,
        LocalDateTime createdAt,
        LocalDateTime completedAt,
        /** 子流程模式：INSTANCE（独立实例/动态）或 INLINE（同实体内联片段）。 */
        String mode,
        /** 内联模式下的子 Token ID（独立实例为 null）。 */
        Long childTokenId,
        /** 内联模式下子 Token 当前所在节点 key（独立实例为 null）。 */
        String currentNodeKey,
        /** 内联模式下子 Token 状态（ACTIVE/WAITING/COMPLETED/…；独立实例为 null）。 */
        String tokenState,
        /** 内联模式下承载该片段的子流程节点 key（独立实例为 null，可用关系所在节点推导）。 */
        String parentNodeKey) {

    /** 兼容旧构造函数：默认按独立实例模式构造。 */
    public SubProcessLinkView(
            Long childInstanceId, Long childProcessDefId, int childProcessDefVersion,
            String childProcessKey, String status, String completionCondition,
            int requiredCount, String onErrorPolicy, List<String> writebackVariables,
            LocalDateTime createdAt, LocalDateTime completedAt) {
        this(childInstanceId, childProcessDefId, childProcessDefVersion, childProcessKey, status,
                completionCondition, requiredCount, onErrorPolicy, writebackVariables,
                createdAt, completedAt, "INSTANCE", null, null, null, null);
    }

    /** 方法说明：复制回写变量列表，保证读模型不可变。 */
    public SubProcessLinkView {
        writebackVariables = List.copyOf(writebackVariables == null ? List.of() : writebackVariables);
        if (mode == null) {
            mode = "INSTANCE";
        }
    }
}