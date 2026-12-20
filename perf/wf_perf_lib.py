#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""flowEngine 性能压测核心库。

提供：HTTP 连接池、流程定义工厂、实例供给器（pending-feed 内存待办源）、
命令并发发射器、延迟分位数统计、资源采样（CPU/GC/线程/DB 连接/WAL/落库积压）、
结果 JSON 落盘与 Markdown 报告生成。

所有压测运行器共用本库，保证口径一致、可重复执行。
"""
import json, uuid, http.client as _httpmod, time, pymysql, threading, queue, os, subprocess
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import Counter

BASE_URL = (os.environ.get("WF_BASE") or os.environ.get("WORKFLOW_BASE_URL")
            or "http://127.0.0.1:8080").rstrip("/")
if "://" not in BASE_URL:
    BASE_URL = "http://" + BASE_URL
BASE = BASE_URL.split("://", 1)[1]
DB = dict(host=os.environ.get("WF_DB_HOST") or os.environ.get("WORKFLOW_DB_HOST", "127.0.0.1"),
          port=int(os.environ.get("WF_DB_PORT") or os.environ.get("WORKFLOW_DB_PORT", "3306")),
          user=os.environ.get("WF_DB_USER") or os.environ.get("WORKFLOW_DB_USERNAME", "root"),
          password=os.environ.get("WF_DB_PASSWORD") or os.environ.get("WORKFLOW_DB_PASSWORD", "root"),
          database=os.environ.get("WF_DB_NAME") or os.environ.get("WORKFLOW_DB_NAME", "flow_engine"),
          connect_timeout=10, autocommit=True)
WAL_DIR = os.environ.get("WF_WAL_DIR", "/tmp/wal-perf")
RESULT_DIR = os.environ.get("WF_RESULT_DIR", os.path.join(os.path.dirname(__file__), "results"))
_local = threading.local()

# ---------------------------------------------------------------- HTTP

def http():
    c = getattr(_local, "conn", None)
    if c is None:
        host, port = BASE.split(":")
        c = _httpmod.HTTPConnection(host, int(port), timeout=30)
        _local.conn = c
    return c

def _retry(fn):
    """keep-alive 连接可能被服务端空闲关闭：失败后重置连接重试（最多 2 次）。
    fn 返回 (status, success, errorCode)；本函数统一计算相对耗时。"""
    t0 = time.perf_counter()
    last = None
    for attempt in range(3):
        try:
            st, ok, err = fn()
            return (time.perf_counter() - t0, st, ok, err)
        except Exception as e:
            last = ("conn:" + type(e).__name__)[:24]
            _local.conn = None  # 重置连接后重试
            if attempt < 2:
                time.sleep(0.2 * (attempt + 1))  # 退避：避开 accept 队列瞬时压力
    return (time.perf_counter() - t0, -1, False, last)

def post(path, payload):
    body = json.dumps(payload).encode()
    def fn():
        conn = http()
        conn.request("POST", path, body=body, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        d = json.loads(resp.read().decode())
        return (resp.status, d.get("success"), d.get("errorCode"))
    return _retry(fn)

def get(path):
    def fn():
        conn = http()
        conn.request("GET", path)
        resp = conn.getresponse()
        d = json.loads(resp.read().decode())
        return (resp.status, d.get("success"), d.get("errorCode"))
    return _retry(fn)

# ---------------------------------------------------------------- DB

def dbq(sql, args=None):
    c = getattr(_local, "dbc", None)
    if c is None or not c.open:
        c = pymysql.connect(**DB); _local.dbc = c
    cur = c.cursor(); cur.execute(sql, args); return cur.fetchall()

def reset_db():
    """清空压测业务表（仅供隔离压测库）：必须显式设置 WF_ALLOW_RESET_DB=1 且库名含 test/perf/isolated。"""
    db_name = str(DB.get("database") or "")
    lowered = db_name.lower()
    if os.environ.get("WF_ALLOW_RESET_DB") != "1":
        raise RuntimeError(
            "reset_db 已禁用：禁止 TRUNCATE 共享库；仅在隔离压测库并显式设置 WF_ALLOW_RESET_DB=1 时允许")
    if not any(tag in lowered for tag in ("test", "perf", "isolated")):
        raise RuntimeError(
            f"reset_db 拒绝操作非隔离库 database={db_name}（库名需包含 test/perf/isolated）")
    c = pymysql.connect(**DB); cur = c.cursor()
    cur.execute("SET FOREIGN_KEY_CHECKS=0")
    for t in ["action_recall_record", "activation_intent", "audit_log", "current_nodes",
              "dead_letter", "event_outbox", "execution_runtime", "execution_token",
              "fork_group_state", "form_variable", "instance_flag", "join_arrival",
              "node_aggregate", "node_designation", "node_heartbeat", "node_transition_log",
              "pending_change", "process_instance", "return_route_state", "runtime_snapshot",
              "scheduled_job", "shard_flush_offset", "sub_process_relation", "task_instance",
              "task_relation"]:
        cur.execute(f"TRUNCATE {t}")
    cur.execute("SET FOREIGN_KEY_CHECKS=1")
    c.close()

# ---------------------------------------------------------------- 统计

def pct(sorted_lats, q):
    n = len(sorted_lats)
    return round(sorted_lats[min(int(q * n) - 1, n - 1)] * 1000, 1) if n else 0

def summarize(results, extra=None):
    lat = sorted(r[0] for r in results if r is not None)
    n = len(lat)
    ok = sum(1 for r in results if r is not None and r[1] == 200 and r[2] is True)
    errs = Counter((r[3] or "http%d" % r[1]) for r in results if r is not None and not (r[1] == 200 and r[2] is True))
    out = {"fired": n, "ok": ok, "ok_ratio": round(ok / n * 100, 2) if n else 0,
           "p50": pct(lat, .5), "p90": pct(lat, .9), "p95": pct(lat, .95),
           "p99": pct(lat, .99), "max": round(lat[-1] * 1000, 1) if n else 0,
           "errors": dict(errs)}
    if extra: out.update(extra)
    return out

# ---------------------------------------------------------------- 流程定义工厂

DEFS = {
    # 单人单节点（基线/ withdraw / transfer / add-sign 用）
    "serial1": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []}]},
    # 8 节点长链
    "long8": {"nodes": [{"key": "start", "type": "START", "edges": [{"target": "n1"}]}] +
        [{"key": f"n{i}", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
          "edges": [{"target": (f"n{i+1}" if i < 8 else "end")}, {"target": "end", "trigger": "REJECT"}]} for i in range(1, 9)] +
        [{"key": "end", "type": "END", "edges": []}]},
    # 并行 3 分支 + 汇聚
    "parallel3": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "gw"}]},
        {"key": "gw", "type": "PARALLEL_GATEWAY", "edges": [{"target": "p1"}, {"target": "p2"}, {"target": "p3"}]},
        {"key": "p1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "join"}, {"target": "join", "trigger": "REJECT"}]},
        {"key": "p2", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "join"}, {"target": "join", "trigger": "REJECT"}]},
        {"key": "p3", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "join"}, {"target": "join", "trigger": "REJECT"}]},
        {"key": "join", "type": "JOIN_GATEWAY", "edges": [{"target": "end"}]},
        {"key": "end", "type": "END", "edges": []}]},
    # 排他网关（按变量 route 走 x 或 y；条件线 + 无条件兜底线）
    "exclusive": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "gw"}]},
        {"key": "gw", "type": "EXCLUSIVE_GATEWAY",
         "edges": [{"target": "x", "condition": "route == 'x'"},
                  {"target": "y", "condition": "route == 'y'"},
                  {"target": "x"}]},
        {"key": "x", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "y", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []}]},
    # 包容网关（条件命中线并行 fork → join；动态 count 汇聚，验证死锁修复）
    "inclusive": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "gw"}]},
        {"key": "gw", "type": "INCLUSIVE_GATEWAY",
         "edges": [{"target": "p1", "condition": "m < 3"}, {"target": "p2", "condition": "m >= 3"}]},
        {"key": "p1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "join"}, {"target": "join", "trigger": "REJECT"}]},
        {"key": "p2", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "join"}, {"target": "join", "trigger": "REJECT"}]},
        {"key": "join", "type": "JOIN_GATEWAY", "joinMode": "wait_all", "edges": [{"target": "end"}]},
        {"key": "end", "type": "END", "edges": []}]},
    # 会签 3 人
    "countersign3": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0, 1, 2],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []}]},
    # 或签 3 人
    "orsign3": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [0, 1, 2],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []}]},
    # 比例签 4 人 50%
    "percentage4": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "PERCENTAGE", "percentageThreshold": 0.5,
         "assignees": [0, 1, 2, 3], "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []}]},
    # 子流程（父 + 子）
    "subprocess_parent": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "sub"}]},
        {"key": "sub", "type": "SUBPROCESS", "subProcessKeys": ["child_flow"],
         "edges": [{"target": "end"}]},
        {"key": "end", "type": "END", "edges": []}]},
    "subprocess_child": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "c1"}]},
        {"key": "c1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []}]},
    # 超时自动通过（2 秒后 AUTO_APPROVE）
    "timeout_auto": {"nodes": [
        {"key": "start", "type": "START", "edges": [{"target": "a1"}]},
        {"key": "a1", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [0],
         "timeout": {"afterSeconds": 2, "action": "AUTO_APPROVE", "notify": False},
         "edges": [{"target": "end"}, {"target": "end", "trigger": "REJECT"}]},
        {"key": "end", "type": "END", "edges": []}]},
}

def deploy(key, keyName=None):
    """部署定义工厂中的一个形状，返回 processDefId。重复部署同 key 幂等（新版本）。
    keyName 缺省用 perf-{key}-{随机}；子流程等需要固定 key 的场景可显式指定。
    keep-alive 连接可能被服务端空闲关闭：连接类错误重置连接后重试（最多 2 次）。"""
    def fn():
        conn = http()
        name = keyName if keyName else f"perf-{key}-{uuid.uuid4().hex[:6]}"
        body = json.dumps({"keyName": name, "name": f"perf-{key}",
                           "definitionJson": json.dumps(dict(DEFS[key], processDefId=1, version=1,
                                                             startNodeKey=DEFS[key]["nodes"][0]["key"]))}).encode()
        conn.request("POST", "/api/v1/definitions/deploy", body=body, headers={"Content-Type": "application/json"})
        r = json.loads(conn.getresponse().read().decode())
        if not r.get("success"):
            raise RuntimeError("deploy failed: %s" % r)
        return r["data"]["id"]
    for attempt in range(3):
        try:
            return fn()
        except (OSError, _httpmod.HTTPException, ValueError) as e:
            _local.conn = None  # 连接被服务端关闭：重置后重试
            if attempt < 2:
                time.sleep(0.2 * (attempt + 1))
            else:
                raise RuntimeError("deploy connection failed: %s" % e) from e

# ---------------------------------------------------------------- 实例供给与命令发射

def start_instances(defid, n, concurrency=64, stop_flag=None):
    """启动 n 个实例（并发 keep-alive），返回成功数。"""
    ok = [0]
    def one(i):
        if stop_flag and stop_flag.is_set(): return
        _, st, success, _ = post("/api/v1/instances/start",
                                 {"processDefId": defid, "definitionVersion": 1,
                                  "startedBy": 0, "variables": {"seq": "p" + uuid.uuid4().hex},
                                  "businessKey": "perf-" + uuid.uuid4().hex})
        if st == 200 and success: ok[0] += 1
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        list(ex.map(one, range(n)))
    # 补发未成功的（连接类瞬时失败），最多 3 轮
    for _ in range(3):
        if ok[0] >= n: break
        remain = n - ok[0]
        with ThreadPoolExecutor(max_workers=concurrency) as ex:
            list(ex.map(one, range(remain)))
    return ok[0]

def wait_tasks(min_count, timeout=180):
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        n = dbq("SELECT COUNT(*) FROM task_instance WHERE status=0")[0][0]
        if n >= min_count: return True
        time.sleep(1)
    return False

def claim_via_feed(since_id, claimed, claim_lock, work, dedupe_by, stop):
    """从内存待办源增量认领任务（零落库延迟）。"""
    if stop.is_set():
        return since_id
    conn = http()
    conn.request("GET", f"/api/v1/tasks/pending-feed?sinceId={since_id}&limit=20000")
    response = conn.getresponse()
    body = json.loads(response.read().decode())
    if response.status != 200 or body.get("success") is False:
        return since_id
    items = (body.get("data") or {}).get("tasks", [])
    for t in items:
        if stop.is_set():
            break
        tid, iid = t["taskId"], t["instanceId"]
        since_id = max(since_id, tid)
        key = iid if dedupe_by == "instance" else tid
        with claim_lock:
            if key in claimed:
                continue
            claimed.add(key)
        try:
            work.put_nowait((tid, iid))
        except queue.Full:
            break
    return since_id

def fire_commands(label, op_path_fn, payload_fn, duration_s=None, total=None,
                  feed_rate=60.0, defid=None, dedupe_by="task", workers=150,
                  start_n=None, poll_s=0.02, wait_drain=3.0):
    """通用命令发射器：feeder(可选持续 start) + pending-feed 认领 + 并发 poster。

    duration_s: 持续时间模式；total: 定量模式（先备好 start_n 实例再发射）。
    返回 (summary, elapsed)。"""
    claimed, claim_lock = set(), threading.Lock()
    work = queue.Queue(maxsize=8000)
    stop = threading.Event()
    results, started = [], [0]
    max_seen = [0]
    t0 = time.perf_counter()

    def feeder():
        interval = 1.0 / feed_rate
        while not stop.is_set():
            nxt = time.perf_counter() + interval
            try:
                _, st, ok, _ = post("/api/v1/instances/start",
                                    {"processDefId": defid, "definitionVersion": 1, "startedBy": 0,
                                     "variables": {"seq": label + uuid.uuid4().hex},
                                     "businessKey": "perf-" + uuid.uuid4().hex})
                if st == 200 and ok: started[0] += 1
            except Exception: pass
            time.sleep(max(0.0, nxt - time.perf_counter()))

    def claimer():
        while not stop.is_set():
            try:
                s2 = claim_via_feed(max_seen[0], claimed, claim_lock, work, dedupe_by, stop)
                max_seen[0] = s2
            except Exception:
                time.sleep(0.5); continue
            time.sleep(poll_s)

    def poster():
        while not stop.is_set() or not work.empty():
            try: t = work.get(timeout=0.5)
            except queue.Empty: continue
            results.append(post(op_path_fn(t), payload_fn(t)))

    ths = []
    if duration_s:  # 持续模式：feeder 供料
        ths += [threading.Thread(target=feeder, daemon=True) for _ in range(12)]
    ths += [threading.Thread(target=claimer, daemon=True) for _ in range(2)]
    ths += [threading.Thread(target=poster, daemon=True) for _ in range(workers)]
    for th in ths: th.start()
    if duration_s:
        time.sleep(duration_s); stop.set()
    else:  # 定量模式：等队列排空
        while not stop.is_set():
            time.sleep(0.5)
            if work.empty() and (total is None or len(results) >= total): break
            if time.perf_counter() - t0 > 1800: break  # 安全阀 30min
        stop.set()
    time.sleep(wait_drain)
    for th in ths: th.join(timeout=5)
    elapsed = time.perf_counter() - t0
    s = summarize(results)
    s.update({"op": label, "elapsed_s": round(elapsed, 1), "tps": round(s["fired"] / elapsed, 1),
              "started": started[0]})
    return s, elapsed

# ---------------------------------------------------------------- 资源采样

class ResourceSampler:
    """后台采样：CPU%、JVM GC 次数/耗时、线程数、DB 连接数、WAL 目录大小、落库积压。"""
    def __init__(self, pid, interval=5.0):
        self.pid, self.interval = pid, interval
        self.stop = threading.Event()
        self.samples = {"ts": [], "cpu": [], "threads": [], "gc_counts": [], "gc_time_s": [],
                        "db_conns": [], "wal_bytes": [], "backlog": [], "mem_mb": []}
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self):
        while not self.stop.is_set():
            try: self._once()
            except Exception: pass
            self.stop.wait(self.interval)

    def _once(self):
        self.samples["ts"].append(time.strftime("%H:%M:%S"))
        # CPU + 线程 + 内存（macOS ps）
        out = subprocess.run(["ps", "-o", "%cpu,rss,nlwp", "-p", str(self.pid)],
                             capture_output=True, text=True).stdout.strip().split("\n")
        if len(out) > 1:
            cpu, rss, nlwp = out[1].split()
            self.samples["cpu"].append(round(float(cpu), 1))
            self.samples["mem_mb"].append(round(int(rss) / 1024, 1))
            self.samples["threads"].append(int(nlwp))
        # GC（jstat）
        try:
            g = subprocess.run(["jstat", "-gcutil", str(self.pid)], capture_output=True, text=True).stdout.strip().split("\n")
            if len(g) > 1:
                cols = g[1].split()
                self.samples["gc_counts"].append(int(cols[-4]))
                self.samples["gc_time_s"].append(round(float(cols[-1]), 1))
        except Exception:
            self.samples["gc_counts"].append(0); self.samples["gc_time_s"].append(0)
        # DB 连接
        try:
            self.samples["db_conns"].append(
                dbq("SELECT COUNT(*) FROM information_schema.processlist WHERE db=%s", (DB["database"],))[0][0])
        except Exception:
            self.samples["db_conns"].append(0)
        # WAL 目录大小
        try:
            total = 0
            for f in os.listdir(WAL_DIR):
                total += os.path.getsize(os.path.join(WAL_DIR, f))
            self.samples["wal_bytes"].append(total)
        except Exception:
            self.samples["wal_bytes"].append(0)
        # 落库积压（未 FLUSHED 的 pending_change）
        try:
            self.samples["backlog"].append(
                dbq("SELECT COUNT(*) FROM pending_change WHERE status=0")[0][0])
        except Exception:
            self.samples["backlog"].append(0)

    def __enter__(self):
        self.thread.start(); return self

    def __exit__(self, *a):
        self.stop.set(); time.sleep(0.2)

    def summary(self):
        s = self.samples
        def rng(key):
            v = s[key]
            return {"max": max(v) if v else 0, "avg": round(sum(v) / len(v), 1) if v else 0}
        return {"samples": len(s["ts"]), "cpu_pct": rng("cpu"), "mem_mb": rng("mem_mb"),
                "threads": rng("threads"), "gc_counts_max": max(s["gc_counts"]) if s["gc_counts"] else 0,
                "gc_time_max_s": max(s["gc_time_s"]) if s["gc_time_s"] else 0,
                "db_conns_max": max(s["db_conns"]) if s["db_conns"] else 0,
                "wal_max_mb": round(max(s["wal_bytes"]) / 1048576, 1) if s["wal_bytes"] else 0,
                "backlog_max": max(s["backlog"]) if s["backlog"] else 0}

# ---------------------------------------------------------------- 结果落盘

def save_result(name, data):
    os.makedirs(RESULT_DIR, exist_ok=True)
    path = os.path.join(RESULT_DIR, f"{name}-{time.strftime('%Y%m%d-%H%M%S')}.json")
    with open(path, "w") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    print("RESULT ->", path, flush=True)
    return path

def drain_backlog(timeout=120):
    """等待异步落库追平（pending_change 无 CONFIRMED 残留）。"""
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        n = dbq("SELECT COUNT(*) FROM pending_change WHERE status=0")[0][0]
        if n == 0: return True
        time.sleep(1)
    return False

def server_pid(port=None):
    """返回监听指定端口的进程 PID；缺省端口从 BASE_URL 解析。"""
    if port is None:
        port = int(BASE.split(":")[1]) if ":" in BASE else 80
    out = subprocess.run(["lsof", "-ti", f":{port}", "-sTCP:LISTEN"], capture_output=True, text=True)
    return out.stdout.strip()
