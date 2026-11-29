/** 模块说明：Mapper 注解契约测试——解析全部 Mapper 接口，防止孤立/冲突注解直到启动才暴露。 */
package com.workflow.persistence.mapper;

import org.apache.ibatis.builder.annotation.MapperAnnotationBuilder;
import org.apache.ibatis.session.Configuration;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/**
 * 为什么需要：MyBatis 的注解错误（孤立注解、同方法冲突注解）只在创建 Mapper Bean 时抛出，
 * 单元测试若全部使用内存替身则无法覆盖——历史上曾出现"删除方法残留注解"导致应用无法启动。
 * 本测试用真实 MapperAnnotationBuilder 解析全部接口，把该类问题前移到 mvn test。
 */
class MapperAnnotationContractTest {
    /** 全部 Mapper 接口：新增 Mapper 时在此登记（漏登记由命名扫描兜底）。 */
    private static final List<Class<?>> MAPPERS = List.of(
            ActionRecallRecordMapper.class,
            ActivationIntentMapper.class,
            AuditLogMapper.class,
            DeadLetterMapper.class,
            EventOutboxMapper.class,
            ExecutionTokenMapper.class,
            FormVariableMapper.class,
            InstanceFlagMapper.class,
            JoinArrivalMapper.class,
            NodeAggregateMapper.class,
            NodeHeartbeatMapper.class,
            PendingChangeMapper.class,
            ProcessDefinitionMapper.class,
            ScheduledJobMapper.class,
            ShardFlushOffsetMapper.class,
            SubProcessRelationMapper.class,
            TaskInstanceMapper.class,
            TaskRelationMapper.class,
            WorkflowInstanceMapper.class);

    @Test
    /** 方法说明：全部 Mapper 注解必须可解析且无冲突（等价于 Spring 启动时的 Mapper 构建）。 */
    void allMappersParseWithoutConflictingAnnotations() {
        for (Class<?> mapper : MAPPERS) {
            assertDoesNotThrow(() -> new MapperAnnotationBuilder(new Configuration(), mapper).parse(),
                    () -> "Mapper 注解解析失败: " + mapper.getName());
        }
        // W-04: TaskInstanceMapper.selectByProcessDefId 必须保留滚动升级期 NULL 兜底 UNION ALL 分支
        var selectAnn = assertDoesNotThrow(() -> TaskInstanceMapper.class.getMethod(
                        "selectByProcessDefId", Long.class, Long.class, Integer.class, Long.class, int.class)
                .getAnnotation(org.apache.ibatis.annotations.Select.class));
        String sql = String.join(" ", selectAnn.value());
        org.junit.jupiter.api.Assertions.assertTrue(sql.contains("UNION ALL"), "缺少 UNION ALL 兜底分支");
        org.junit.jupiter.api.Assertions.assertTrue(sql.contains("t.process_def_id IS NULL"), "缺少 process_def_id IS NULL 回表分支");
    }
}
