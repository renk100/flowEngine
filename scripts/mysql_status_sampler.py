#!/usr/bin/env python3
"""MariaDB 压测期间状态采样器：不依赖 performance_schema。

目标库为 MariaDB 10.11（performance_schema=OFF）时，用 SHOW GLOBAL STATUS 计数器
delta + information_schema.innodb_trx/innodb_lock_waits 锁等待快照 + 可选慢查询日志
(TABLE 输出) 还原事务归因：fsync 次数、锁等待次数/时长、提交数、日志写入、网络字节。

用法（与压测并行）：
    python3 scripts/mysql_status_sampler.py --duration-s 60 --label strong-commit-2000
    python3 scripts/mysql_status_sampler.py --slow-log --duration-s 60   # 定位具体慢语句

结束时打印窗口内计数器 delta、每秒速率、每次提交的 fsync 比，以及锁等待明细。
慢查询日志模式会修改全局 slow_query_log/long_query_time/log_output 并在结束时恢复。
"""

import argparse
import json
import os
import sys
import time

import pymysql

# 需要采样的全局状态计数器；键为状态变量名。
COUNTERS = [
    "Innodb_data_fsyncs",
    "Innodb_row_lock_waits",
    "Innodb_row_lock_time",
    "Innodb_row_lock_current_waits",
    "Com_commit",
    "Com_insert",
    "Com_update",
    "Com_delete",
    "Com_select",
    "Innodb_log_write_requests",
    "Innodb_log_writes",
    "Innodb_log_waits",
    "Innodb_dblwr_writes",
    "Innodb_dblwr_pages_written",
    "Bytes_received",
    "Bytes_sent",
    "Queries",
    "Threads_running",
    "Threads_connected",
    "Innodb_rows_inserted",
    "Innodb_rows_updated",
    "Innodb_rows_deleted",
    "Innodb_buffer_pool_reads",
]

LOCK_WAIT_QUERY = """
SELECT w.requesting_trx_id, w.requested_lock_id, w.blocking_trx_id,
       t.trx_state, t.trx_wait_started, t.trx_rows_locked, t.trx_query
FROM information_schema.innodb_lock_waits w
LEFT JOIN information_schema.innodb_trx t ON t.trx_id = w.requesting_trx_id
"""


def connect(args) -> pymysql.Connection:
    """建立采样连接；网络/认证失败时输出明确中文提示并退出，不打印无上下文堆栈。"""
    try:
        return pymysql.connect(
            host=args.host, port=args.port, user=args.user, password=args.password,
            database=args.database, connect_timeout=5, read_timeout=15, autocommit=True,
        )
    except pymysql.MySQLError as error:
        raise SystemExit(
            f"[sampler] 连接数据库失败 host={args.host} port={args.port} "
            f"database={args.database} error={error}")


def fetch_status(conn) -> dict:
    """返回 SHOW GLOBAL STATUS 中目标计数器的当前值。"""
    names = ",".join("'%s'" % c for c in COUNTERS)
    with conn.cursor() as cur:
        cur.execute("SHOW GLOBAL STATUS WHERE Variable_name IN (%s)" % names)
        return {row[0]: row[1] for row in cur.fetchall()}


def fetch_lock_waits(conn) -> list:
    try:
        with conn.cursor() as cur:
            cur.execute(LOCK_WAIT_QUERY)
            return [row for row in cur.fetchall()]
    except pymysql.MySQLError as error:
        return [("lock_wait_query_error", str(error))]


def enable_slow_log(conn) -> tuple[bool, dict]:
    """尝试动态开启慢查询日志（TABLE 输出、long_query_time=0）；返回是否成功。"""
    settings = {}
    try:
        with conn.cursor() as cur:
            for var in ("slow_query_log", "long_query_time", "log_output"):
                cur.execute("SELECT @@GLOBAL.%s" % var)
                settings[var] = cur.fetchone()[0]
            cur.execute("SET GLOBAL long_query_time = 0")
            cur.execute("SET GLOBAL log_output = 'TABLE'")
            cur.execute("SET GLOBAL slow_query_log = ON")
            cur.execute("TRUNCATE TABLE mysql.slow_log")
            return True, settings
    except pymysql.MySQLError as error:
        print("[sampler] slow-log enable failed (need SUPER): %s" % error, file=sys.stderr)
        return False, settings


def restore_slow_log(conn, settings: dict) -> None:
    try:
        with conn.cursor() as cur:
            cur.execute("SET GLOBAL slow_query_log = %s", settings.get("slow_query_log", "OFF"))
            if "long_query_time" in settings:
                cur.execute("SET GLOBAL long_query_time = %s", settings["long_query_time"])
            if "log_output" in settings:
                cur.execute("SET GLOBAL log_output = %s", settings["log_output"])
    except pymysql.MySQLError as error:
        print("[sampler] slow-log restore failed: %s" % error, file=sys.stderr)


def dump_slow_log(conn, start_wall: float) -> None:
    """读取慢查询日志窗口内 TOP 语句（MySQL 的 slow_log 时间戳是系统本地时间）。"""
    start_dt = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(start_wall))
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*), ROUND(SUM(query_time), 3), ROUND(AVG(query_time), 3), "
                "LEFT(SUBSTRING_INDEX(sql_text, '\\n', 1), 160) "
                "FROM mysql.slow_log WHERE start_time >= %s GROUP BY LEFT(sql_text, 120) "
                "ORDER BY SUM(query_time) DESC LIMIT 25", (start_dt,))
            print("[sampler] slow-log top by total time (count, total_s, avg_s, sql):")
            for row in cur.fetchall():
                print("[sampler]   %-6s %-10s %-8s %s" % (row[0], row[1], row[2], row[3]))
            cur.execute("SELECT start_time, query_time, rows_examined, rows_sent, "
                        "LEFT(SUBSTRING_INDEX(sql_text, '\\n', 1), 160) "
                        "FROM mysql.slow_log WHERE start_time >= %s ORDER BY query_time DESC LIMIT 15", (start_dt,))
            print("[sampler] slow-log slowest statements (query_time_s, rows_examined, rows_sent, sql):")
            for row in cur.fetchall():
                print("[sampler]   %s %s %s %s" % (row[1], row[2], row[3], row[4]))
    except pymysql.MySQLError as error:
        print("[sampler] slow-log dump failed: %s" % error, file=sys.stderr)


def dump_innodb_status(conn) -> None:
    """输出 SHOW ENGINE INNODB STATUS 的 LOG/TRANSACTIONS 摘要，不输出全文。"""
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW ENGINE INNODB STATUS")
            row = cur.fetchone()
            if not row:
                return
            body = row[2]
            print("[sampler] innodb-status sections present: %s"
                  % [s for s in ("LATEST DETECTED DEADLOCK", "TRANSACTIONS", "LOG", "SEMAPHORES")
                     if s in body])
            for section in ("TRANSACTIONS", "LOG"):
                start = body.find("--" + section)
                if start < 0:
                    continue
                end = body.find("--", start + len(section) + 8)
                if end < 0:
                    end = len(body)
                text = body[start:end]
                lines = [ln for ln in text.splitlines() if ln.strip()][:16]
                print("[sampler] %s section:" % section)
                for ln in lines:
                    print("[sampler]   %s" % ln.strip())
    except pymysql.MySQLError as error:
        print("[sampler] innodb status failed: %s" % error, file=sys.stderr)


def delta_report(start: dict, end: dict, elapsed: float) -> None:
    print("[sampler] window delta (elapsed=%.2fs):" % elapsed)
    rows = []
    for name in COUNTERS:
        before = int(start.get(name, 0))
        after = int(end.get(name, 0))
        delta = after - before
        if delta == 0 and name not in ("Threads_running", "Threads_connected", "Innodb_row_lock_current_waits"):
            continue
        rows.append((name, before, after, delta, delta / elapsed))
    for name, before, after, delta, rate in rows:
        print("[sampler]   %-28s start=%-12s end=%-12s delta=%-12d rate_per_s=%.2f"
              % (name, before, after, delta, rate))
    commits = int(end.get("Com_commit", 0)) - int(start.get("Com_commit", 0))
    fsyncs = int(end.get("Innodb_data_fsyncs", 0)) - int(start.get("Innodb_data_fsyncs", 0))
    if commits > 0:
        print("[sampler]   fsync-per-commit=%.3f (Innodb_data_fsyncs delta / Com_commit delta)" % (fsyncs / commits))
        print("[sampler]   inferred commit-fsync-rate=%.2f fsync/s" % (fsyncs / elapsed))
    lock_waits = int(end.get("Innodb_row_lock_waits", 0)) - int(start.get("Innodb_row_lock_waits", 0))
    lock_time_ms = int(end.get("Innodb_row_lock_time", 0)) - int(start.get("Innodb_row_lock_time", 0))
    if lock_waits > 0:
        print("[sampler]   row-lock-waits=%d avg-wait-ms=%.1f" % (lock_waits, lock_time_ms / lock_waits))
    bytes_in = int(end.get("Bytes_received", 0)) - int(start.get("Bytes_received", 0))
    bytes_out = int(end.get("Bytes_sent", 0)) - int(start.get("Bytes_sent", 0))
    print("[sampler]   network KB/s in=%.1f out=%.1f" % (bytes_in / elapsed / 1024, bytes_out / elapsed / 1024))


def net_test(conn, payload_kb: int = 300) -> None:
    """测量客户端到目标库的有效网络吞吐（上行/下行），用于判断链路是否主导压测结果。"""
    import json
    payload = json.dumps({"fill": "x" * (payload_kb * 1024)})
    try:
        with conn.cursor() as cur:
            cur.execute("DROP TEMPORARY TABLE IF EXISTS _net_probe")
            cur.execute("CREATE TEMPORARY TABLE _net_probe (id BIGINT PRIMARY KEY, payload LONGTEXT) ENGINE=InnoDB")
            rows = [(0, payload)]
            started = time.perf_counter()
            cur.executemany("INSERT INTO _net_probe VALUES (%s, %s)", rows)
            upload_s = time.perf_counter() - started
            started = time.perf_counter()
            cur.execute("SELECT payload FROM _net_probe")
            cur.fetchall()
            download_s = time.perf_counter() - started
            print("[sampler] net-test payload=%.0fKB upload=%.2fs (%.1fKB/s) download=%.2fs (%.1fKB/s)"
                  % (payload_kb, upload_s, payload_kb / upload_s, download_s, payload_kb / download_s))
    except pymysql.MySQLError as error:
        print("[sampler] net-test failed: %s" % error, file=sys.stderr)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=os.environ.get("WORKFLOW_DB_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("WORKFLOW_DB_PORT", "3306")))
    parser.add_argument("--user", default=os.environ.get("WORKFLOW_DB_USERNAME", "root"))
    parser.add_argument("--password", default=os.environ.get("WORKFLOW_DB_PASSWORD", "root"))
    parser.add_argument("--database", default=os.environ.get("WORKFLOW_DB_NAME", "flow_engine"))
    parser.add_argument("--interval-ms", type=int, default=200)
    parser.add_argument("--duration-s", type=float, default=0.0, help="0 表示直到 Ctrl-C")
    parser.add_argument("--label", default="")
    parser.add_argument("--slow-log", action="store_true", help="动态开启慢查询日志并在结束后恢复")
    parser.add_argument("--net-test", action="store_true", help="开始时测量链路有效吞吐（上行/下行 KB/s）")
    args = parser.parse_args()

    conn = connect(args)
    if args.net_test:
        net_test(conn)
    slow_log_enabled = False
    slow_log_settings = {}
    if args.slow_log:
        slow_log_enabled, slow_log_settings = enable_slow_log(conn)
        if slow_log_enabled:
            print("[sampler] slow-log enabled (TABLE, long_query_time=0)")
    try:
        start_wall = time.time()
        start_status = fetch_status(conn)
        print("[sampler] start %s counters=%s%s" % (
            time.strftime("%Y-%m-%d %H:%M:%S"), len(start_status),
            " label=" + args.label if args.label else ""))
        while True:
            time.sleep(max(0.05, args.interval_ms / 1000.0))
            if args.duration_s > 0 and time.time() - start_wall >= args.duration_s:
                break
            status = fetch_status(conn)
            current_waits = int(status.get("Innodb_row_lock_current_waits", 0))
            if current_waits > 0:
                print("[sampler] row-lock-current-waits=%d at %.1fs"
                      % (current_waits, time.time() - start_wall))
                for row in fetch_lock_waits(conn):
                    print("[sampler]   lock-wait %s" % (json.dumps(list(row), default=str)))
        end_wall = time.time()
        end_status = fetch_status(conn)
        elapsed = end_wall - start_wall
        print("[sampler] end %s elapsed=%.2fs" % (time.strftime("%Y-%m-%d %H:%M:%S"), elapsed))
        delta_report(start_status, end_status, elapsed)
        if slow_log_enabled:
            dump_slow_log(conn, start_wall)
        dump_innodb_status(conn)
    except KeyboardInterrupt:
        print("[sampler] interrupted")
    finally:
        if slow_log_enabled:
            restore_slow_log(conn, slow_log_settings)
            print("[sampler] slow-log restored to %s" % slow_log_settings)
        conn.close()


if __name__ == "__main__":
    main()