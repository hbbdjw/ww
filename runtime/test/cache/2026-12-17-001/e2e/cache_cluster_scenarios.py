# -*- coding: utf-8 -*-
"""CACHE 模块集群多场景可用性测试套件（AAA）。

默认执行只读/可自动恢复的场景：
- TC-CS-001 LB 配置与入口节点切换（entryNodeId 8091 → 8092 → 8091），验证 8091/8092 分发行为
- TC-CS-002 能力 desired 切换（MOCK DISABLED→ACTIVE）、非法参数校验（含不存在节点应 4xx）
- TC-CS-003 节点退役预检（只读）

加 --destructive 追加：
- TC-CS-004 节点故障隔离与恢复（通过 Docker API stop/start node-4 容器）：
  死属主快速失败且应为 503、活属主正常、节点状态 ACTIVE→DEAD→ACTIVE、重启后 AOF 全类型恢复
- TC-CS-005 节点退役 + 部分区自动迁移 + 数据保全 + 重新纳管：
  退役 COMPLETED 后各类型数据与 Stream 消费组/PEL 完整保留、分区收敛到其余 3 节点、
  重新设置 desired=ACTIVE 后恢复 4 节点均衡分布且数据仍可读

依赖：cache_functional_suite.py 的 Cluster/断言；Docker API（默认 http://127.0.0.1:2375）。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cache_functional_suite import Cluster, CheckError, eq, is_true, cleanup_prefix  # noqa: E402

PORT_MAP = {"node-1": 8091, "node-2": 8092, "node-3": 8093, "node-4": 8094}
CASES = []


def case(cid, category, priority, title, steps, expected, bug=None, destructive=False):
    def deco(fn):
        CASES.append({
            "id": cid, "category": category, "priority": priority, "title": title,
            "steps": steps, "expected": expected, "fn": fn, "bug": bug,
            "destructive": destructive,
        })
        return fn
    return deco


# ---------------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------------
def owner_of(c, key):
    st, b = c.req("GET", "/rt/placement/CACHE/lookup?key=" + key)
    if st != 200 or not isinstance(b, dict):
        raise AssertionError(f"lookup 失败 {key}: {st} {b}")
    return b.get("ownerNode")


def find_key_owned_by(c, prefix, node, limit=4000):
    for i in range(limit):
        k = f"{prefix}o{i}"
        if owner_of(c, k) == node:
            return k
    raise AssertionError(f"未找到属主为 {node} 的 key")


def node_states(c):
    st, nodes = c.req("GET", "/rt/nodes")
    eq(st, 200, "nodes 状态")
    return {n["nodeId"]: n["state"] for n in nodes}


def cap_state(c, node, ctype):
    st, b = c.req("GET", "/rt/status")
    eq(st, 200, "status 状态")
    for x in b.get("capabilities", []):
        if x["nodeId"] == node and x["type"] == ctype:
            return x
    return None


def wait_until(pred, timeout_s, interval=1.0, what=""):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout_s:
        try:
            last = pred()
            if last:
                return last
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(interval)
    raise AssertionError(f"等待超时（{timeout_s}s）：{what}，最后状态={last}")


class Docker:
    def __init__(self, base="http://127.0.0.1:2375"):
        self.base = base.rstrip("/")

    def call(self, method, path, timeout=90):
        req = urllib.request.Request(self.base + path, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read().decode("utf-8", "replace")[:200]
        except Exception as e:  # noqa: BLE001
            return -1, f"{type(e).__name__}: {e}"

    def stop(self, name, wait=10):
        return self.call("POST", f"/containers/{name}/stop?t={wait}", timeout=wait + 30)

    def start(self, name):
        return self.call("POST", f"/containers/{name}/start", timeout=60)


def write_all_types(c, pre):
    """写一套全类型数据（key 由调用方指定/查找），返回断言所需字典。"""
    d = {}
    d["kv"] = pre + "kv"
    d["hash"] = pre + "h"
    d["list"] = pre + "l"
    d["set"] = pre + "s"
    d["zset"] = pre + "z"
    d["stream"] = pre + "x"
    c.put(d["kv"], "v-1", base="http://127.0.0.1:8091")
    c.ok("HSET", d["hash"], "f1", "1", "f2", "2")
    c.ok("LPUSH", d["list"], "a", "b")
    c.ok("SADD", d["set"], "m1", "m2")
    c.ok("ZADD", d["zset"], 1.5, "m")
    d["sid"] = c.ok("XADD", d["stream"], "*", "f", "m1")
    c.ok("XGROUP", "CREATE", d["stream"], "g", "0")
    c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", d["stream"], ">")
    return d


def verify_all_types(c, d):
    st, b = c.get(d["kv"])
    eq(st, 200, "kv GET")
    eq(b.get("value"), "v-1", "kv 值")
    eq(c.ok("HGETALL", d["hash"]), {"f1": "1", "f2": "2"}, "hash 内容")
    eq(c.ok("LRANGE", d["list"], 0, -1), ["b", "a"], "list 内容")
    eq(sorted(c.ok("SMEMBERS", d["set"])), ["m1", "m2"], "set 内容")
    eq(c.ok("ZRANGE", d["zset"], 0, -1), ["m"], "zset 内容")
    eq(c.ok("XLEN", d["stream"]), 1, "stream 长度")
    groups = c.ok("XINFO", "GROUPS", d["stream"])
    eq(len(groups), 1, "消费组数量")
    eq(groups[0].get("name"), "g", "消费组名")
    eq(groups[0].get("pending"), 1, "消费组 pending")
    eq(c.ok("XPENDING", d["stream"], "g").get("total"), 1, "XPENDING total")


def wait_node4_ready(c, timeout_s=60):
    wait_until(lambda: node_states(c).get("node-4") == "ACTIVE", timeout_s, what="node-4 ACTIVE")
    wait_until(lambda: all((cap_state(c, "node-4", t) or {}).get("actual") == "ACTIVE"
                           for t in ("CACHE", "STORAGE", "MOCK")), timeout_s,
               what="node-4 三能力 ACTUAL=ACTIVE")


def place_keys_on_node(c, pre, node):
    """在指定节点上准备 6 个不同类型的 key（全部属主为该节点）。"""
    d = {}
    d["kv"] = find_key_owned_by(c, pre + "kv", node)
    d["hash"] = find_key_owned_by(c, pre + "h", node)
    d["list"] = find_key_owned_by(c, pre + "l", node)
    d["set"] = find_key_owned_by(c, pre + "s", node)
    d["zset"] = find_key_owned_by(c, pre + "z", node)
    d["stream"] = find_key_owned_by(c, pre + "x", node)
    base = f"http://127.0.0.1:{PORT_MAP[node]}"
    c.put(d["kv"], "v-1", base=base)
    c.ok("HSET", d["hash"], "f1", "1", "f2", "2", base=base)
    c.ok("LPUSH", d["list"], "a", "b", base=base)
    c.ok("SADD", d["set"], "m1", "m2", base=base)
    c.ok("ZADD", d["zset"], 1.5, "m", base=base)
    d["sid"] = c.ok("XADD", d["stream"], "*", "f", "m1", base=base)
    c.ok("XGROUP", "CREATE", d["stream"], "g", "0", base=base)
    c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", d["stream"], ">", base=base)
    return d


# ---------------------------------------------------------------------------
# CS-001 LB 配置与入口切换
# ---------------------------------------------------------------------------
@case("TC-CS-001", "集群场景-LB", "P1", "LB 入口节点切换 node-1→node-2→node-1，分发行为与配置校验",
      ["GET /rt/lb/config 记录原配置", "PUT 版本号错误 → 409；PUT 保护前缀 /rt/** → 400",
       "PUT entryNodeId=node-2（version=当前版本）→ 200 且 version+1", "等待配置刷新后：8092 连续 scan 出现多节点视图，8091 仅本机视图",
       "恢复 entryNodeId=node-1 并再次验证 8091 恢复分发"],
      ["版本冲突 409、保护前缀 400、切换 200 且 version+1",
       "入口 node-2 出现 >=2 种节点视图，非入口 8091 仅 1 种本机视图",
       "恢复后 8091 重新分发（>=2 种视图）"])
def tc_cs_001(c, ctx):
    st, cfg = c.req("GET", "/rt/lb/config")
    eq(st, 200, "读取 LB 配置")
    eq(cfg.get("enabled"), True, "LB 启用状态")
    orig_entry = cfg.get("entryNodeId")
    pre = ctx["prefix"] + "lb:"
    for i in range(8):
        c.put(pre + f"k{i}", "v")

    def views(port, n=8):
        out = set()
        for _ in range(n):
            st, b = c.scan(cursor="", prefix=pre, count=1000, base=f"http://127.0.0.1:{port}")
            eq(st, 200, "scan 状态")
            out.add(tuple(sorted(x[len(pre):] for x in b.get("keys", []))))
        return out

    try:
        bad = dict(cfg)
        bad["version"] = cfg["version"] + 5
        st, b = c.req("PUT", "/rt/lb/config", bad)
        eq(st, 409, "版本冲突状态")

        prot = dict(cfg)
        prot["pathPrefixes"] = ["/rt/**"]
        st, b = c.req("PUT", "/rt/lb/config", prot)
        eq(st, 400, "保护前缀状态")

        sw = dict(cfg)
        sw["entryNodeId"] = "node-2"
        sw["version"] = cfg["version"]
        st, b = c.req("PUT", "/rt/lb/config", sw)
        eq(st, 200, "切换入口状态")
        eq(b.get("entryNodeId"), "node-2", "切换后入口")
        eq(b.get("version"), cfg["version"] + 1, "版本递增")
        time.sleep(3.5)
        v92 = views(8092)
        is_true(len(v92) >= 2, f"入口 node-2 应分发到多节点，视图={v92}")
        v91 = views(8091)
        eq(len(v91), 1, f"非入口 node-1 不应再代理 /cache/**，视图={v91}")
    finally:
        st, cur = c.req("GET", "/rt/lb/config")
        if isinstance(cur, dict) and cur.get("entryNodeId") != orig_entry:
            rest = dict(cur)
            rest["entryNodeId"] = orig_entry
            rest["version"] = cur["version"]
            st, _ = c.req("PUT", "/rt/lb/config", rest)
            eq(st, 200, "恢复入口节点")
            time.sleep(3.5)
    v91b = views(8091)
    is_true(len(v91b) >= 2, f"恢复入口后 8091 应重新分发，视图={v91b}")


# ---------------------------------------------------------------------------
# CS-002 能力 desired 切换
# ---------------------------------------------------------------------------
@case("TC-CS-002", "集群场景-能力状态", "P1", "能力 desired 切换（MOCK DISABLED→ACTIVE）与非法参数校验",
      ["PUT /rt/nodes/node-4/capabilities/MOCK/desired DISABLED", "轮询 /rt/status 至 actual=DISABLED（≤10s）",
       "再置 ACTIVE 并轮询 actual=ACTIVE（≤10s）", "非法 desired → 400；未知能力类型 → 400；不存在节点 → 400/404"],
      ["DISABLED/ACTIVE 切换均在 12s 内收敛", "非法参数返回 400，不存在节点返回 4xx"])
def tc_cs_002(c, ctx):
    st, b = c.req("PUT", "/rt/nodes/node-4/capabilities/MOCK/desired", {"desired": "DISABLED"})
    eq(st, 200, "置 DISABLED 状态")
    eq(b.get("desired"), "DISABLED", "返回 desired")
    wait_until(lambda: (cap_state(c, "node-4", "MOCK") or {}).get("actual") == "DISABLED", 12,
               what="node-4 MOCK actual=DISABLED")
    st, b = c.req("PUT", "/rt/nodes/node-4/capabilities/MOCK/desired", {"desired": "ACTIVE"})
    eq(st, 200, "置 ACTIVE 状态")
    wait_until(lambda: (cap_state(c, "node-4", "MOCK") or {}).get("actual") == "ACTIVE", 12,
               what="node-4 MOCK actual=ACTIVE")

    st, b = c.req("PUT", "/rt/nodes/node-4/capabilities/MOCK/desired", {"desired": "BOGUS"})
    eq(st, 400, "非法 desired 状态")
    st, b = c.req("PUT", "/rt/nodes/node-4/capabilities/NOPE/desired", {"desired": "ACTIVE"})
    eq(st, 400, "未知能力类型状态")
    st, b = c.req("PUT", "/rt/nodes/node-does-not-exist/capabilities/MOCK/desired", {"desired": "ACTIVE"})
    is_true(st in (400, 404), f"不存在节点应返回 4xx，实际 {st} {b}")


# ---------------------------------------------------------------------------
# CS-003 退役预检（只读）
# ---------------------------------------------------------------------------
@case("TC-CS-003", "集群场景-退役", "P1", "退役预检返回节点分区/数据量/可达性且不改变集群状态",
      ["POST /rt/nodes/node-4/decommission/precheck", "校验返回字段与 CACHE 主分区数量",
       "再次查询 /rt/nodes 确认节点仍为 ACTIVE、/rt/degraded 为空"],
      ["precheck 200 且字段完整，CACHE 主分区 >0、reachable=true", "预检后节点状态与降级列表不变"],
      ["precheck 200，含 CACHE/MOCK/STORAGE 三项，CACHE 主分区数 >0 且 reachable=true",
       "预检后节点状态与降级列表不变"])
def tc_cs_003(c, ctx):
    st, b = c.req("POST", "/rt/nodes/node-4/decommission/precheck")
    eq(st, 200, "precheck 状态")
    caps = {x["type"]: x for x in b.get("capabilities", [])}
    for t in ("CACHE", "MOCK", "STORAGE"):
        is_true(t in caps, f"precheck 缺少 {t}")
    cache = caps["CACHE"]
    is_true(cache.get("primaryPartitions", 0) > 0, f"CACHE 主分区数应 >0 实际 {cache}")
    is_true(cache.get("reachable") is True, "CACHE reachable 应为 true")
    eq(b.get("nodeState"), "ACTIVE", "节点状态")
    states = node_states(c)
    eq(states.get("node-4"), "ACTIVE", "预检后 node-4 仍 ACTIVE")
    st, deg = c.req("GET", "/rt/degraded")
    eq(deg.get("count"), 0, "无降级分区")


# ---------------------------------------------------------------------------
# CS-004 节点故障隔离与恢复（destructive）
# ---------------------------------------------------------------------------
@case("TC-CS-004", "集群场景-故障恢复", "P1", "节点宕机隔离与 AOF 恢复：死属主快速失败(503)、活属主可用、重启后全类型数据完整",
      ["在 node-4 上准备 kv/hash/list/set/zset/stream(含消费组 PEL) 6 类 key",
       "Docker stop ww-rt-node4，等待 /rt/nodes node-4 = DEAD（≤30s）",
       "期间：读取死属主 key（应 503 且 <2s）、读取活属主 key（200）、经 LB 入口读写正常",
       "Docker start ww-rt-node4，等待 ACTIVE（≤45s）", "校验 6 类数据与消费组/PEL 完整恢复"],
      ["死属主请求快速返回 503（当前实现返回 400 属缺陷）", "活属主与 LB 入口不受影响",
       "节点自动恢复 ACTIVE", "全类型数据经 AOF 回放完整恢复"], bug="BUG-015", destructive=True)
def tc_cs_004(c, ctx):
    wait_node4_ready(c)
    pre = ctx["prefix"] + "fail4:"
    d = place_keys_on_node(c, pre, "node-4")
    live_key = find_key_owned_by(c, pre + "live", "node-3")
    c.put(live_key, "ok", base="http://127.0.0.1:8093")
    dead_status = None
    dead_body = None
    dead_elapsed = None
    live_ok = False
    try:
        st, _ = ctx["docker"].stop("ww-rt-node4", wait=10)
        is_true(st in (204, 304), f"docker stop 状态 {st}")
        wait_until(lambda: node_states(c).get("node-4") == "DEAD", 30, what="node-4 DEAD")
        time.sleep(3)  # 等待各节点目录/路由视图完成剔除死节点，避免瞬时 gRPC 连接失败(503)掩盖稳定态行为

        t0 = time.time()
        dead_status, dead_body = c.req("GET", f"/cache/{d['kv']}", base="http://127.0.0.1:8092", timeout=15)
        dead_elapsed = time.time() - t0
        # 活属主读取 + 经 LB 入口读写应不受影响
        st, b = c.get(live_key)
        eq(st, 200, "活属主 key 读取")
        eq(b.get("value"), "ok", "活属主 key 值")
        c.put(live_key, "ok2", base="http://127.0.0.1:8091")
        st, b = c.get(live_key)
        eq(b.get("value"), "ok2", "LB 入口写后读")
        live_ok = True
    finally:
        ctx["docker"].start("ww-rt-node4")
    wait_until(lambda: node_states(c).get("node-4") == "ACTIVE", 45, what="node-4 重启后 ACTIVE")
    wait_until(lambda: (cap_state(c, "node-4", "CACHE") or {}).get("actual") == "ACTIVE", 20,
               what="node-4 CACHE actual=ACTIVE")
    # 节点恢复 ACTIVE 后各节点路由视图/节点目录刷新存在短暂收敛窗口，等待三个非属主节点均路由可达
    wait_until(lambda: all(c.get(d["kv"], base=f"http://127.0.0.1:{p}")[0] == 200 for p in (8092, 8093)),
               20, what="node-4 恢复后各节点路由可达")
    wait_until(lambda: c.get(d["kv"], base="http://127.0.0.1:8091")[0] == 200, 20,
               what="node-4 恢复后 LB 入口路由可达")
    # 重启后 AOF 全类型恢复（先验证恢复，再断言故障期状态码，避免掩盖恢复结果）
    verify_all_types(c, d)
    ctx["cs004"] = {"deadStatus": dead_status, "deadElapsed": round(dead_elapsed, 2), "liveOk": live_ok}
    is_true(dead_elapsed < 2.0, f"死属主访问应在 2s 内失败，实际 {dead_elapsed:.2f}s")
    eq(dead_status, 503, f"死属主应返回 503 服务不可用，实际 {dead_status} {dead_body}")


# ---------------------------------------------------------------------------
# CS-005 退役迁移 + 重新纳管（destructive）
# ---------------------------------------------------------------------------
@case("TC-CS-005", "集群场景-退役", "P1", "节点退役迁移：数据全类型保全、分区收敛到 3 节点、重新纳管恢复 4 节点均衡",
      ["在 node-4 上准备 6 类 key（kv/hash/list/set/zset/stream+消费组）",
       "POST /rt/nodes/node-4/decommission 并轮询至 COMPLETED（≤120s）",
       "校验 6 类数据与消费组/PEL 完整、CACHE 分布仅剩 3 节点且主分区总数=4096",
       "PUT desired=ACTIVE（CACHE/STORAGE/MOCK）重新纳管，轮询节点 ACTIVE 与能力 ACTIVE",
       "校验 4 节点分布恢复、数据仍完整可读"],
      ["decommission 终态 COMPLETED 且 CACHE 分布仅剩 3 节点、主分区总数 4096",
       "全类型数据与消费组/PEL 完整", "重新纳管后 4 节点均匀分布且数据仍完整可读"], destructive=True)
def tc_cs_005(c, ctx):
    wait_node4_ready(c)
    pre = ctx["prefix"] + "decom:"
    d = place_keys_on_node(c, pre, "node-4")
    st, b = c.req("POST", "/rt/nodes/node-4/decommission", {"force": False})
    is_true(st in (200, 202), f"退役启动状态 {st} {b}")

    def terminal():
        st, p = c.req("GET", "/rt/nodes/node-4/decommission/status")
        rec = (p or {}).get("record") or {}
        if rec.get("state") in ("COMPLETED", "FAILED"):
            return rec
        return None

    rec = wait_until(terminal, 150, interval=3, what="decommission 终态")
    eq(rec.get("state"), "COMPLETED", f"退役终态 {rec}")
    st, dist = c.req("GET", "/rt/placement/CACHE/distribution")
    eq(st, 200, "distribution 状态")
    rows = dist.get("distribution", [])
    is_true(all(r["nodeId"] != "node-4" for r in rows), f"退役后分布不应含 node-4: {rows}")
    eq(sum(r["primaries"] for r in rows), 4096, "退役后主分区总数")
    verify_all_types(c, d)

    for t in ("CACHE", "STORAGE", "MOCK"):
        st, b = c.req("PUT", f"/rt/nodes/node-4/capabilities/{t}/desired", {"desired": "ACTIVE"})
        eq(st, 200, f"{t} 重新置 ACTIVE")
    wait_until(lambda: node_states(c).get("node-4") == "ACTIVE", 40, what="node-4 重新纳管 ACTIVE")
    wait_until(lambda: all((cap_state(c, "node-4", t) or {}).get("actual") == "ACTIVE"
                           for t in ("CACHE", "STORAGE", "MOCK")), 40, what="node-4 三能力 ACTIVE")
    wait_until(lambda: len(c.req("GET", "/rt/placement/CACHE/distribution")[1].get("distribution", [])) == 4,
               30, what="CACHE 恢复 4 节点分布")
    st, dist = c.req("GET", "/rt/placement/CACHE/distribution")
    rows = dist.get("distribution", [])
    eq(sum(r["primaries"] for r in rows), 4096, "恢复后主分区总数")
    is_true(all(r["primaries"] > 0 for r in rows), f"恢复后各节点应有主分区: {rows}")
    verify_all_types(c, d)


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
def run(cluster, selected=None, destructive=False, docker=None):
    prefix = f"qa:cs:{int(time.time())}:"
    ctx = {"prefix": prefix, "docker": docker or Docker()}
    results = []
    print(f"集群场景测试 prefix={prefix} destructive={destructive}")
    for idx, cs in enumerate(CASES, 1):
        if selected and cs["id"] not in selected:
            continue
        if cs["destructive"] and not destructive:
            print(f"[{idx:03d}] {cs['id']:<11} SKIP   （需 --destructive）{cs['title']}")
            continue
        t0 = time.time()
        status, evidence = "PASS", ""
        try:
            cs["fn"](cluster, ctx)
        except CheckError as e:
            status, evidence = "FAIL", str(e)
        except Exception as e:  # noqa: BLE001
            import traceback
            status, evidence = "ERROR", f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=3)}"
        dur = time.time() - t0
        results.append({
            "id": cs["id"], "category": cs["category"], "priority": cs["priority"],
            "title": cs["title"], "status": status, "duration": round(dur, 2),
            "evidence": evidence, "bug": cs["bug"] or "", "expected": " / ".join(cs["expected"]),
        })
        print(f"[{idx:03d}] {cs['id']:<11} {status:<6} {dur:6.2f}s  {cs['title']}")
        if evidence:
            print(f"        ↳ {evidence.splitlines()[0]}")
    try:
        cleanup_prefix(cluster, prefix)
    except Exception as e:  # noqa: BLE001
        print(f"清理前缀失败（忽略）: {e}")
    total = len(results)
    passed = sum(1 for r in results if r["status"] == "PASS")
    failed = sum(1 for r in results if r["status"] == "FAIL")
    error = sum(1 for r in results if r["status"] == "ERROR")
    summary = {"total": total, "passed": passed, "failed": failed, "error": error,
               "passRate": round(passed * 100.0 / total, 2) if total else 0.0}
    return {"time": time.strftime("%Y-%m-%d %H:%M:%S"), "prefix": prefix,
            "destructive": destructive, "summary": summary, "results": results}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--ports", default="8091,8092,8093,8094")
    ap.add_argument("--user", default="admin")
    ap.add_argument("--password", default="admin123")
    ap.add_argument("--docker", default="http://127.0.0.1:2375")
    ap.add_argument("--destructive", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--output", default=os.path.join(os.path.dirname(__file__), "..", "results",
                                                     "cluster-scenarios-result.json"))
    args = ap.parse_args()
    c = Cluster(args.host, [int(p) for p in args.ports.split(",")], args.user, args.password)
    selected = {x.strip() for x in args.only.split(",") if x.strip()} or None
    out = run(c, selected, args.destructive, Docker(args.docker))
    print("=" * 72)
    s = out["summary"]
    print(f"执行 {s['total']} 条：PASS={s['passed']} FAIL={s['failed']} ERROR={s['error']} 通过率={s['passRate']}%")
    print("=" * 72)
    outpath = os.path.abspath(args.output)
    os.makedirs(os.path.dirname(outpath), exist_ok=True)
    with open(outpath, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    print("结果已写入:", outpath)


if __name__ == "__main__":
    main()
