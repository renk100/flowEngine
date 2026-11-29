/** 模块说明：统计 MyBatis mapped SQL 调用、查询/更新分类、参数行数和耗时。 */
package com.workflow.infra.datasource;

import com.workflow.runtime.metrics.EngineMetrics;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.mapping.SqlCommandType;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Plugin;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;

import java.util.Collection;
import java.util.Map;
import java.util.Properties;

/**
 * MyBatis 层低开销 SQL 观测插件。
 *
 * <p>该指标统计的是 MyBatis mapped statement 调用次数，不把参数行数冒充数据库
 * 实际执行次数；真实数据库执行次数、锁等待和 I/O 仍由 MySQL performance_schema
 * 或数据库监控采集。这样可以同时回答“应用调用了多少 SQL”和“数据库实际执行了多少”。</p>
 *
 * <p>只拦截 Executor.update 和四参数 Executor.query，避免 query 四参数转发到六参数
 * 时重复计数。插件只做一次纳秒采样和原子计数，不读取数据库、不修改 SQL。</p>
 */
@Intercepts({
        @Signature(type = Executor.class, method = "update",
                args = {MappedStatement.class, Object.class}),
        @Signature(type = Executor.class, method = "query",
                args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class})
})
public final class MyBatisSqlMetricsInterceptor implements Interceptor {
    /** 线程级 SQL 耗时累计器：事务边界（StorageSink）读取差值即可得到本事务内 SQL 耗时之和，
     * 不改变 MyBatis 执行路径，也不引入跨线程状态。 */
    private static final ThreadLocal<Long> THREAD_SQL_NANOS = ThreadLocal.withInitial(() -> 0L);

    private final EngineMetrics metrics;

    /** 方法说明：注入统一运行时指标实例。 */
    public MyBatisSqlMetricsInterceptor(EngineMetrics metrics) {
        if (metrics == null) {
            throw new IllegalArgumentException("metrics is required");
        }
        this.metrics = metrics;
    }

    /** 方法说明：读取并清零当前线程的 SQL 累计耗时，供事务级归因使用。 */
    public static long takeThreadSqlNanos() {
        long value = THREAD_SQL_NANOS.get();
        THREAD_SQL_NANOS.set(0L);
        return value;
    }

    @Override
    /** 方法说明：记录一次 mapped SQL 调用及其参数批次行数。 */
    public Object intercept(Invocation invocation) throws Throwable {
        long started = System.nanoTime();
        MappedStatement statement = (MappedStatement) invocation.getArgs()[0];
        boolean query = statement.getSqlCommandType() == SqlCommandType.SELECT;
        int batchRows = parameterRows(invocation.getArgs().length > 1 ? invocation.getArgs()[1] : null);
        try {
            return invocation.proceed();
        } finally {
            long elapsed = System.nanoTime() - started;
            THREAD_SQL_NANOS.set(THREAD_SQL_NANOS.get() + elapsed);
            metrics.sqlExecuted(statement.getId(), query, batchRows, elapsed);
        }
    }

    @Override
    /** 方法说明：让 MyBatis 将插件代理到 Executor。 */
    public Object plugin(Object target) {
        return Plugin.wrap(target, this);
    }

    @Override
    /** 方法说明：当前插件不需要额外配置属性。 */
    public void setProperties(Properties properties) {
        // 保留标准 Interceptor 生命周期接口；指标实例由构造函数注入。
    }

    /** 方法说明：从 MyBatis 参数对象估算绑定行数，只用于区分单条和真批量调用。 */
    private int parameterRows(Object parameter) {
        if (parameter == null) {
            return 1;
        }
        if (parameter instanceof Collection<?> collection) {
            return Math.max(1, collection.size());
        }
        if (parameter instanceof Map<?, ?> map) {
            int largest = 1;
            for (Object value : map.values()) {
                if (value instanceof Collection<?> collection) {
                    largest = Math.max(largest, collection.size());
                }
            }
            return largest;
        }
        return 1;
    }
}
