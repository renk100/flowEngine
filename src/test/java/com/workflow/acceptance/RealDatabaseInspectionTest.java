/** 模块说明：只读检查真实 MySQL 中 WAL 状态，定位启动恢复失败的坏记录。 */
package com.workflow.acceptance;

import com.mysql.cj.jdbc.MysqlDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.Connection;
import java.sql.ResultSet;

/** 默认关闭，避免普通测试连接外部数据库。 */
@EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_REAL_DB_INSPECTION", matches = "true")
class RealDatabaseInspectionTest {
    @Test
    /** 方法说明：只读打印 pending_change 中空 JSON、未刷盘和状态分布，不修改任何数据。 */
    void inspectsPendingChanges() throws Exception {
        MysqlDataSource dataSource = new MysqlDataSource();
        dataSource.setUrl(System.getenv().getOrDefault("WORKFLOW_DB_URL",
                System.getenv().getOrDefault("WORKFLOW_DB_URL",
                        "jdbc:mysql://127.0.0.1:3306/flow_engine?useUnicode=true&characterEncoding=utf8&serverTimezone=UTC")));
        dataSource.setUser(System.getenv().getOrDefault("WORKFLOW_DB_USERNAME", "root"));
        dataSource.setPassword(System.getenv().getOrDefault("WORKFLOW_DB_PASSWORD", "root"));
        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT status, COUNT(*) FROM pending_change GROUP BY status ORDER BY status")) {
            while (result.next()) {
                System.out.printf("pending_change status=%d count=%d%n", result.getInt(1), result.getLong(2));
            }
        }
        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT id, instance_id, shard_key, trace_id, status, LENGTH(change_set), CAST(change_set AS CHAR) FROM pending_change ORDER BY id DESC LIMIT 20")) {
            while (result.next()) {
                System.out.printf("WAL id=%d instanceId=%d shardKey=%d traceId=%s status=%d jsonLength=%d json=%s%n",
                        result.getLong(1), result.getLong(2), result.getInt(3), result.getString(4), result.getInt(5),
                        result.getInt(6), result.getString(7));
            }
        }
        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT id, status FROM process_instance ORDER BY id DESC LIMIT 10")) {
            while (result.next()) {
                System.out.printf("instance id=%d status=%d%n", result.getLong(1), result.getInt(2));
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "WORKFLOW_APPLY_V4", matches = "true")
    /** 方法说明：按仓库 V4 迁移补齐真实库 Outbox 表，供端到端验收使用。 */
    void appliesEventOutboxMigration() throws Exception {
        MysqlDataSource dataSource = new MysqlDataSource();
        dataSource.setUrl(System.getenv().getOrDefault("WORKFLOW_DB_URL",
                System.getenv().getOrDefault("WORKFLOW_DB_URL",
                        "jdbc:mysql://127.0.0.1:3306/flow_engine?useUnicode=true&characterEncoding=utf8&serverTimezone=UTC")));
        dataSource.setUser(System.getenv().getOrDefault("WORKFLOW_DB_USERNAME", "root"));
        dataSource.setPassword(System.getenv().getOrDefault("WORKFLOW_DB_PASSWORD", "root"));
        try (Connection connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS event_outbox (
                      id BIGINT NOT NULL, instance_id BIGINT NOT NULL, node_id BIGINT NULL,
                      event_type VARCHAR(64) NOT NULL, subject_ids JSON NOT NULL, payload JSON NOT NULL,
                      trigger_lsn BIGINT NOT NULL, status TINYINT NOT NULL DEFAULT 0,
                      created_at DATETIME NOT NULL, PRIMARY KEY (id),
                      KEY idx_event_pending (status, created_at, id),
                      KEY idx_event_instance (instance_id, created_at, id),
                      KEY idx_event_type (event_type, status, created_at)
                    ) ENGINE=InnoDB COMMENT='可靠事件 Outbox，外部通知的批量投递边界'
                    """);
            System.out.println("applied V4 event_outbox migration");
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "WORKFLOW_APPLY_V5", matches = "true")
    /** 方法说明：按仓库 V5 迁移补齐节点聚合必填列默认值，供历史库兼容。 */
    void appliesNodeAggregateDefaultsMigration() throws Exception {
        MysqlDataSource dataSource = new MysqlDataSource();
        dataSource.setUrl(System.getenv().getOrDefault("WORKFLOW_DB_URL",
                System.getenv().getOrDefault("WORKFLOW_DB_URL",
                        "jdbc:mysql://127.0.0.1:3306/flow_engine?useUnicode=true&characterEncoding=utf8&serverTimezone=UTC")));
        dataSource.setUser(System.getenv().getOrDefault("WORKFLOW_DB_USERNAME", "root"));
        dataSource.setPassword(System.getenv().getOrDefault("WORKFLOW_DB_PASSWORD", "root"));
        try (Connection connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE node_aggregate MODIFY sign_strategy VARCHAR(32) NOT NULL DEFAULT 'UNKNOWN', MODIFY expected_count INT NOT NULL DEFAULT 1");
            System.out.println("applied V5 node_aggregate defaults migration");
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "WORKFLOW_APPLY_V6", matches = "true")
    /** 方法说明：把真实库 pending_change 主键切换为本地 WAL 提供的 Snowflake ID。 */
    void appliesPendingChangeSnowflakeMigration() throws Exception {
        MysqlDataSource dataSource = new MysqlDataSource();
        dataSource.setUrl(System.getenv().getOrDefault("WORKFLOW_DB_URL",
                System.getenv().getOrDefault("WORKFLOW_DB_URL",
                        "jdbc:mysql://127.0.0.1:3306/flow_engine?useUnicode=true&characterEncoding=utf8&serverTimezone=UTC")));
        dataSource.setUser(System.getenv().getOrDefault("WORKFLOW_DB_USERNAME", "root"));
        dataSource.setPassword(System.getenv().getOrDefault("WORKFLOW_DB_PASSWORD", "root"));
        try (Connection connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE pending_change MODIFY COLUMN id BIGINT NOT NULL COMMENT '本地 WAL 分配的 Snowflake LSN，MySQL 仅保存镜像'");
            System.out.println("applied V6 pending_change Snowflake ID migration");
        }
    }
}
