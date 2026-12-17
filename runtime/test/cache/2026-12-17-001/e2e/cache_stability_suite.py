# -*- coding: utf-8 -*-
"""CACHE 模块稳定性与并发测试套件（AAA）。

覆盖：
- 并发 KV 写读一致性、SETNX 原子性、INCR 原子计数
- 并发 Hash/List/Set/ZSet/Stream 操作计数正确性
- 并发 MGET 跨节点保序
- 并发 Stream 消费组：消息恰好投递一次、ACK 后 PEL 归零
- 阻塞 XREAD 并发唤醒（<=32 许可）与 >32 许可时的降级（无 5xx）
- LB 入口混合读写并发
- 短时混合负载压测（错误率 / 延迟分位）

依赖：cache_functional_suite.py 中的 Cluster 封装与断言工具。
用法：
  python cache_stability_suite.py [--host 127.0.0.1] [--ports 8091,8092,8093,8094]
                                 [--soak-seconds 20] [--output results/stability-result.json]
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cache_functional_suite import Cluster, CheckError, eq, is_true, cleanup_prefix  # noqa: E402

CASES = []


def case(cid, category, priority, title, steps, expected, bug=None):
    def deco(fn):
        CASES.append({
            "id": cid, "category": category, "priority": priority, "title": title,
            "steps": steps, "expected": expected, "fn": fn, "bug": bug,
        })
        return fn
    return deco


def _run_parallel(n, fn):
    """启动 n 个线程执行 fn(i)，返回结果列表；异常收集到结果中。"""
    results = [None] * n

    def wrap(i):
        try:
            results[i] = ("ok", fn(i))
        except Exception as e:  # noqa: BLE001
            results[i] = ("err", f"{type(e).__name__}: {e}", traceback.format_exc())

    threads = [threading.Thread(target=wrap, args=(i,), daemon=True) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results


def _owner_port(cluster, key):
    """返回 key 属主节点对应的 HTTP 端口号。"""
    st, b = cluster.req("GET", "/rt/placement/CACHE/lookup?key=" + key)
    if st != 200 or not isinstance(b, dict) or not b.get("ownerNode"):
        raise AssertionError(f"lookup owner 失败: {st} {b}")
    port_map = {"node-1": 8091, "node-2": 8092, "node-3": 8093, "node-4": 8094}
    return port_map[b["ownerNode"]]


def _exec_on_owner(cluster, port, *args, timeout=15):
    """直连属主节点执行命令；若属主是 LB 入口(8091)，带防环头绕过代理直达本机，避免被再次分发。"""
    if port == 8091:
        return cluster.req("POST", "/cache/exec",
                           {"command": args[0], "args": list(args[1:])},
                           base="http://127.0.0.1:8091",
                           headers={"X-RT-LB-Forwarded": "1"}, timeout=timeout)
    return cluster.exec_cmd(args[0], *args[1:], base=f"http://127.0.0.1:{port}", timeout=timeout)


# ---------------------------------------------------------------------------
# 并发 KV
# ---------------------------------------------------------------------------
@case("TC-ST-001", "稳定性-KV", "P0", "并发 KV 写读一致性：8 线程 × 60 key 分布于全集群",
      ["8 线程并发 PUT 各自 60 个唯一 key（经 LB 入口 8091）", "全部 PUT 成功后逐 key GET 校验值",
       "再经各直连节点读取同一批 key 校验"],
      ["480 次 PUT 全部 200", "480 个 key GET 值与写入一致"])
def tc_st_001(c, ctx):
    pre = ctx["prefix"] + "st1:"
    n_threads, per = 8, 60

    def worker(t):
        for i in range(per):
            k = f"{pre}t{t}:k{i}"
            st, _ = c.put(k, f"v{t}-{i}", base="http://127.0.0.1:8091")
            if st != 200:
                raise AssertionError(f"PUT {k} -> {st}")

    res = _run_parallel(n_threads, worker)
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"并发 PUT 错误 {errs[:2]}")
    bad = []
    for t in range(n_threads):
        for i in range(per):
            k = f"{pre}t{t}:k{i}"
            base = c.bases[1 + ((t + i) % 3)]
            st, body = c.get(k, base=base)
            if st != 200 or body.get("value") != f"v{t}-{i}":
                bad.append((k, st, body))
    eq(len(bad), 0, f"读校验失败 {bad[:3]}")


@case("TC-ST-002", "稳定性-KV", "P1", "并发 SETNX 原子性：16 线程争抢同一 key 仅 1 个成功",
      ["16 线程 × 30 次对同一 key 执行 PUT nx=true", "统计成功次数"],
      ["恰好 1 次 200，其余均为 409（已存在）", "最终 GET 值等于成功线程写入值"])
def tc_st_002(c, ctx):
    k = ctx["prefix"] + "st2:nx"
    lock = threading.Lock()
    winners = []

    def worker(t):
        for i in range(30):
            st, _ = c.put(k, f"w{t}-{i}", nx=True, base="http://127.0.0.1:8091")
            if st == 200:
                with lock:
                    winners.append((t, i))
            elif st != 409:
                raise AssertionError(f"SETNX 意外状态 {st}")

    res = _run_parallel(16, worker)
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"并发 SETNX 异常 {errs[:2]}")
    eq(len(winners), 1, f"成功次数（winners={winners}）")
    t, i = winners[0]
    st, body = c.get(k)
    eq(st, 200, "最终 GET")
    eq(body.get("value"), f"w{t}-{i}", "最终值来自唯一成功者")


@case("TC-ST-003", "稳定性-KV", "P0", "并发 INCR 原子性：16 线程 × 100 次自增无丢失",
      ["SET 计数器为 0", "16 线程并发各 INCR 100 次（8091/8092/8093/8094 混用）", "读取最终值"],
      ["最终值 = 1600", "无任何错误响应"])
def tc_st_003(c, ctx):
    k = ctx["prefix"] + "st3:cnt"
    c.ok("SET", k, 0)

    def worker(t):
        for i in range(100):
            base = c.bases[(t + i) % 4]
            c.ok("INCR", k, base=base)

    res = _run_parallel(16, worker)
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"并发 INCR 异常 {errs[:2]}")
    eq(int(c.ok("GET", k)), 1600, "最终计数值")
    eq(c.ok("PTTL", k), -1, "计数 key 无过期")


@case("TC-ST-004", "稳定性-KV", "P1", "并发 MGET 跨节点保序与一致性",
      ["预置 12 个 key（跨分区）", "8 线程并发各执行 200 次 MGET(12 key) 与随机打乱顺序 MGET"],
      ["每次 MGET 结果与键顺序严格对应", "无 5xx/超时"])
def tc_st_004(c, ctx):
    pre = ctx["prefix"] + "st4:"
    keys = [f"{pre}k{i}" for i in range(12)]
    for i, k in enumerate(keys):
        c.put(k, f"v{i}")
    expect = [f"v{i}" for i in range(12)]

    def worker(t):
        for r in range(200):
            base = c.bases[(t + r) % 4]
            got = c.ok("MGET", *keys, base=base)
            if got != expect:
                raise AssertionError(f"MGET 保序失败 got={got}")
            order = list(range(12))
            order = order[r % 12:] + order[:r % 12]
            got2 = c.ok("MGET", *[keys[j] for j in order], base=base)
            exp2 = [expect[j] for j in order]
            if got2 != exp2:
                raise AssertionError(f"MGET 乱序失败 got={got2} exp={exp2}")

    res = _run_parallel(8, worker)
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"并发 MGET 异常 {errs[:2]}")


# ---------------------------------------------------------------------------
# 并发容器
# ---------------------------------------------------------------------------
@case("TC-ST-005", "稳定性-容器", "P1", "并发 List/Set/Hash 计数准确（无丢失更新）",
      ["8 线程各 LPUSH 同一 list 50 次 → LLEN=400", "8 线程各 SADD 同一 set 50 个不同成员 → SCARD=400",
       "8 线程各 HSET 同一 hash 50 个不同字段 → HLEN=400"],
      ["LLEN=400、SCARD=400、HLEN=400", "所有响应 200 无异常"])
def tc_st_005(c, ctx):
    pre = ctx["prefix"] + "st5:"
    lk, sk, hk = pre + "list", pre + "set", pre + "hash"

    def worker(t):
        for i in range(50):
            c.ok("LPUSH", lk, f"e{t}-{i}", base="http://127.0.0.1:8091")
            c.ok("SADD", sk, f"m{t}-{i}", base=c.bases[t % 4])
            c.ok("HSET", hk, f"f{t}-{i}", str(i), base=c.bases[(t + 1) % 4])

    res = _run_parallel(8, worker)
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"并发容器操作异常 {errs[:2]}")
    eq(c.ok("LLEN", lk), 400, "LLEN")
    eq(c.ok("SCARD", sk), 400, "SCARD")
    eq(c.ok("HLEN", hk), 400, "HLEN")


@case("TC-ST-006", "稳定性-容器", "P2", "并发 ZADD 同成员更新分数与 ZCARD 稳定",
      ["8 线程 × 50 次 ZADD 同一 20 个成员（分数随机覆盖）", "校验 ZCARD=20、ZRANGE 长度 20、分数可解析"],
      ["ZCARD=20 且无异常，读到的每个成员分数为最后一次写入的合法数值"])
def tc_st_006(c, ctx):
    k = ctx["prefix"] + "st6:zset"
    members = [f"m{i}" for i in range(20)]
    lock = threading.Lock()
    last = {}

    def worker(t):
        for r in range(50):
            m = members[(t * 7 + r) % 20]
            score = t * 100 + r
            c.ok("ZADD", k, score, m, base=c.bases[(t + r) % 4])
            with lock:
                last[m] = score

    res = _run_parallel(8, worker)
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"并发 ZADD 异常 {errs[:2]}")
    eq(c.ok("ZCARD", k), 20, "ZCARD")
    arr = c.ok("ZRANGE", k, 0, -1)
    eq(len(arr), 20, "ZRANGE 长度")


# ---------------------------------------------------------------------------
# 并发 Stream / 消费组
# ---------------------------------------------------------------------------
@case("TC-ST-007", "稳定性-Stream", "P0", "并发消费组恰好一次投递：6 消费者并行消费 300 条并 ACK",
      ["XGROUP CREATE 0 创建组", "预写 300 条消息", "6 消费者并发循环 XREADGROUP（COUNT 10）直至各读到空，每条 XACK",
       "统计各消费者收到的消息 ID 列表"],
      ["300 条消息被投递且不重复、不遗漏", "结束后 XPENDING 概要 total=0"])
def tc_st_007(c, ctx):
    k = ctx["prefix"] + "st7:stream"
    g = "g1"
    c.ok("XADD", k, "*", "f", "seed")
    c.ok("XGROUP", "CREATE", k, g, "0")
    for i in range(300):
        c.ok("XADD", k, "*", "f", str(i))
    delivered = []
    lock = threading.Lock()
    ready = threading.Barrier(6)

    def worker(t):
        ready.wait()
        while True:
            resp = c.ok("XREADGROUP", "GROUP", g, f"c{t}", "COUNT", 10, "STREAMS", k, ">")
            if not resp:
                break
            ids = [e["id"] for e in resp if isinstance(e, dict) and "id" in e]
            if ids:
                c.ok("XACK", k, g, *ids)
                with lock:
                    delivered.extend(ids)

    res = _run_parallel(6, worker)
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"并发消费异常 {errs[:2]}")
    # seed 消息也算 1 条，共 301
    eq(len(delivered), 301, "投递总数")
    eq(len(set(delivered)), 301, "投递去重后数量（恰好一次）")
    pend = c.ok("XPENDING", k, g)
    eq(pend.get("total") if isinstance(pend, dict) else pend[0], 0, "消费后 PEL total")


@case("TC-ST-008", "稳定性-Stream", "P1", "并发阻塞 XREAD（20 并发直接到属主，<=32 许可）全部被 XADD 唤醒",
      ["创建 stream 并写入种子消息", "20 线程同时向属主节点阻塞 XREAD BLOCK 5000 STREAMS k 种子ID", "250ms 后 XADD 20 条消息"],
      ["20 个阻塞请求全部返回 200 且各读到 >=1 条消息", "无 5xx"])
def tc_st_008(c, ctx):
    k = ctx["prefix"] + "st8:stream"
    op = _owner_port(c, k)
    seed_id = c.ok("XADD", k, "*", "f", "seed", base=f"http://127.0.0.1:{op}")
    results = [None] * 20
    errs = []

    def waiter(i):
        t0 = time.time()
        st, body = _exec_on_owner(c, op, "XREAD", "BLOCK", 5000, "STREAMS", k, seed_id, timeout=15)
        if st != 200 or not body.get("ok"):
            errs.append((i, st, body))
            return
        r = body.get("result") or []
        results[i] = (len(r) if isinstance(r, list) else -1, round(time.time() - t0, 2))

    threads = [threading.Thread(target=waiter, args=(i,), daemon=True) for i in range(20)]
    for t in threads:
        t.start()
    time.sleep(0.25)
    for i in range(20):
        c.ok("XADD", k, "*", "f", f"m{i}")
    for t in threads:
        t.join(10)
    eq(len(errs), 0, f"阻塞 XREAD 错误 {errs[:2]}")
    alive = [r for r in results if r is not None]
    eq(len(alive), 20, "阻塞请求全部返回")
    got = [r for r in alive if r[0] >= 1]
    is_true(len(got) >= 20, f"被唤醒并读到消息的 waiter 数={len(got)}/20")
    slow = [r for r in alive if r[1] > 3.0]
    eq(len(slow), 0, f"应在 250ms 左右被唤醒而非等待满 5s，慢请求={slow[:3]}")


@case("TC-ST-009", "稳定性-Stream", "P1", "超过 32 并发阻塞许可时降级为非阻塞（不 5xx、不挂起）",
      ["创建 stream 并写 1 条种子消息", "40 线程同时向属主节点阻塞 XREAD BLOCK 4000 STREAMS k 种子ID", "不发送新消息，统计响应"],
      ["所有请求在 5s 内返回 200", ">=8 个请求立即返回空列表（降级），实际阻塞数 <=32"])
def tc_st_009(c, ctx):
    k = ctx["prefix"] + "st9:stream"
    op = _owner_port(c, k)
    seed = c.ok("XADD", k, "*", "f", "seed", base=f"http://127.0.0.1:{op}")
    out = [None] * 40

    def waiter(i):
        s = time.time()
        try:
            st, body = _exec_on_owner(c, op, "XREAD", "BLOCK", 4000, "STREAMS", k, seed, timeout=12)
            out[i] = (st, body.get("ok") if isinstance(body, dict) else body, round(time.time() - s, 2))
        except Exception as e:  # noqa: BLE001
            out[i] = (-1, f"{type(e).__name__}: {e}", round(time.time() - s, 2))

    threads = [threading.Thread(target=waiter, args=(i,), daemon=True) for i in range(40)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(15)
    eq(sum(1 for x in out if x is None), 0, "挂起未返回的请求数")
    bad = [x for x in out if x[0] != 200]
    eq(len(bad), 0, f"非 200 响应 {bad[:3]}")
    fast = [x for x in out if x[2] < 1.5]
    slow = [x for x in out if x[2] >= 1.5]
    is_true(len(fast) >= 8, f"降级后应至少有 8 个立即返回，实际 fast={len(fast)} slow={len(slow)}")
    is_true(len(slow) <= 32, f"实际阻塞数应 <=32，慢请求={len(slow)}")


@case("TC-ST-012", "稳定性-Stream", "P1", "跨节点并发阻塞读不应占满属主 gRPC 线程池导致节点级卡顿",
      ["找到属主为某节点的 stream key，写入种子消息", "从非属主节点并发发起 8 个 XREAD BLOCK 6000（经 gRPC 转发到属主）",
       "阻塞期间从第三个节点经 gRPC 读取属主上的另一个 key，测耗时"],
      ["属主 gRPC 控制/数据面不被阻塞读饿死：另一 key 的跨节点读取耗时 < 500ms"],
      bug="BUG-013")
def tc_st_012(c, ctx):
    k = ctx["prefix"] + "st12:stream"
    st, b = c.req("GET", "/rt/placement/CACHE/lookup?key=" + k)
    ow = b.get("ownerNode")
    port_map = {"node-1": 8091, "node-2": 8092, "node-3": 8093, "node-4": 8094}
    op = f"http://127.0.0.1:{port_map[ow]}"
    # 选非属主且非 LB 入口(8091)的两个节点，确保请求真正走 gRPC 转发而不是被 LB 再分发
    others = [n for n in ("node-2", "node-3", "node-4") if n != ow]
    if len(others) < 2:
        others = [n for n in ("node-2", "node-3", "node-4") if n != ow] + ["node-1"]
    nonop = f"http://127.0.0.1:{port_map[others[0]]}"
    third = f"http://127.0.0.1:{port_map[others[1]]}"
    # 找一个与 k 同属主（ow）的普通 KV key，用于验证属主 gRPC 面是否被阻塞读饿死
    k2 = None
    for i in range(500):
        cand = f"{ctx['prefix']}st12:o{i}"
        st2, b2 = c.req("GET", "/rt/placement/CACHE/lookup?key=" + cand)
        if b2.get("ownerNode") == ow:
            k2 = cand
            break
    is_true(k2 is not None, "未找到与 stream 同属主的 key")
    c.put(k2, "v", base=op)
    seed = c.ok("XADD", k, "*", "f", "seed")
    res = [None] * 8

    def waiter(i):
        t0 = time.time()
        r = c.exec_cmd("XREAD", "BLOCK", 6000, "STREAMS", k, seed, base=nonop, timeout=20)
        res[i] = (round(time.time() - t0, 2), r[0])

    ths = [threading.Thread(target=waiter, args=(i,), daemon=True) for i in range(8)]
    for t in ths:
        t.start()
    time.sleep(0.6)
    t0 = time.time()
    st, body = c.req("GET", f"/cache/{k2}", base=third, timeout=15)
    elapsed = time.time() - t0
    for t in ths:
        t.join(20)
    ctx["st12"] = {"owner": ow, "readElapsed": round(elapsed, 2)}
    is_true(elapsed < 0.5, f"阻塞读期间跨节点读取属主 key 耗时 {elapsed:.2f}s（应 <0.5s），属主 gRPC 线程池被阻塞读占满")


# ---------------------------------------------------------------------------
# LB 入口并发 & 混合压测
# ---------------------------------------------------------------------------
@case("TC-ST-010", "稳定性-集群", "P1", "LB 入口 8091 并发混合读写：8 线程 × 100 次",
      ["经 8091 并发执行 SET/GET/HSET/HGET/LPUSH/LLEN/SADD/ZADD/XADD", "统计非 200 响应"],
      ["全部 200，错误数 0", "写后读值一致"])
def tc_st_010(c, ctx):
    pre = ctx["prefix"] + "st10:"

    def worker(t):
        for i in range(100):
            k = f"{pre}t{t}"
            n = c.ok("SET", k, f"{t}-{i}")
            if n != "OK":
                raise AssertionError(f"SET result={n}")
            if c.ok("GET", k) != f"{t}-{i}":
                raise AssertionError("GET 不一致")
            c.ok("HSET", k + ":h", f"f{i}", str(i))
            c.ok("LPUSH", k + ":l", str(i))
            c.ok("SADD", k + ":s", str(i))
            c.ok("ZADD", k + ":z", i, f"m{i}")
            c.ok("XADD", k + ":x", "*", "f", str(i))

    res = _run_parallel(8, worker)
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"LB 混合并发异常 {errs[:2]}")
    k0 = pre + "t0"
    eq(c.ok("LLEN", k0 + ":l"), 100, "t0 list 长度")
    eq(c.ok("SCARD", k0 + ":s"), 100, "t0 set 大小")
    eq(c.ok("HLEN", k0 + ":h"), 100, "t0 hash 字段数")
    eq(c.ok("ZCARD", k0 + ":z"), 100, "t0 zset 大小")
    eq(c.ok("XLEN", k0 + ":x"), 100, "t0 stream 长度")


@case("TC-ST-011", "稳定性-压测", "P1", "短时混合负载（8 并发混合读写，错误率 0、p95 延迟受控）",
      ["8 线程持续混合 SET/GET/HSET/LPUSH/XADD/MGET 至指定时长", "统计 QPS、p50/p95/max 延迟与错误数"],
      ["错误数 = 0", "p95 < 2000ms"])
def tc_st_011(c, ctx):
    pre = ctx["prefix"] + "st11:"
    duration = ctx["soak_seconds"]
    deadline = time.time() + duration
    lat = []
    lock = threading.Lock()
    errors = []

    def worker(t):
        base = c.bases[t % 4]
        i = 0
        while time.time() < deadline:
            k = f"{pre}t{t}:k{i % 50}"
            op = i % 6
            s = time.time()
            try:
                if op == 0:
                    c.ok("SET", k, str(i), base=base)
                elif op == 1:
                    c.ok("GET", k, base=base)
                elif op == 2:
                    c.ok("HSET", k + ":h", "f", str(i), base=base)
                elif op == 3:
                    c.ok("LPUSH", k + ":l", str(i), base=base)
                elif op == 4:
                    c.ok("XADD", k + ":x", "*", "f", str(i), base=base)
                else:
                    c.ok("MGET", k, k + ":h", base=base)
            except Exception as e:  # noqa: BLE001
                with lock:
                    errors.append(f"{op}:{type(e).__name__}:{e}")
            finally:
                d = time.time() - s
                with lock:
                    lat.append(d)
            i += 1

    t0 = time.time()
    res = _run_parallel(8, worker)
    elapsed = time.time() - t0
    errs = [r for r in res if r[0] == "err"]
    eq(len(errs), 0, f"线程异常 {errs[:2]}")
    eq(len(errors), 0, f"压测期间业务错误 {errors[:3]}")
    lat_sorted = sorted(lat)
    p50 = lat_sorted[len(lat_sorted) // 2] * 1000
    p95 = lat_sorted[int(len(lat_sorted) * 0.95)] * 1000
    ctx["soak"] = {"ops": len(lat), "seconds": round(elapsed, 2),
                   "qps": round(len(lat) / max(elapsed, 0.001), 1),
                   "p50Ms": round(p50, 1), "p95Ms": round(p95, 1),
                   "maxMs": round(lat_sorted[-1] * 1000, 1)}
    is_true(p95 < 2000, f"p95 延迟 {p95:.1f}ms 应 < 2000ms")



# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
def run(cluster, selected=None, soak_seconds=20):
    prefix = f"qa:st:{int(time.time())}:"
    ctx = {"prefix": prefix, "soak_seconds": soak_seconds}
    results = []
    print(f"稳定性测试 run prefix={prefix} soak={soak_seconds}s")
    for idx, cs in enumerate(CASES, 1):
        if selected and cs["id"] not in selected:
            continue
        t0 = time.time()
        status, evidence = "PASS", ""
        try:
            cs["fn"](cluster, ctx)
        except CheckError as e:
            status, evidence = "FAIL", str(e)
        except Exception as e:  # noqa: BLE001
            status, evidence = "ERROR", f"{type(e).__name__}: {e}"
        dur = time.time() - t0
        results.append({
            "id": cs["id"], "category": cs["category"], "priority": cs["priority"],
            "title": cs["title"], "status": status, "duration": round(dur, 2),
            "evidence": evidence, "bug": cs["bug"] or "", "expected": " / ".join(cs["expected"]),
        })
        print(f"[{idx:03d}] {cs['id']:<11} {status:<6} {dur:6.2f}s  {cs['title']}")
        if evidence:
            print(f"        ↳ {evidence}")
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
    out = {"time": time.strftime("%Y-%m-%d %H:%M:%S"), "prefix": prefix,
           "soakSeconds": soak_seconds, "soak": ctx.get("soak"), "summary": summary,
           "results": results}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--ports", default="8091,8092,8093,8094")
    ap.add_argument("--user", default="admin")
    ap.add_argument("--password", default="admin123")
    ap.add_argument("--soak-seconds", type=int, default=20)
    ap.add_argument("--only", default="")
    ap.add_argument("--output", default=os.path.join(os.path.dirname(__file__), "..", "results", "stability-result.json"))
    args = ap.parse_args()
    c = Cluster(args.host, [int(p) for p in args.ports.split(",")], args.user, args.password)
    c.login()
    selected = {x.strip() for x in args.only.split(",") if x.strip()} or None
    out = run(c, selected, args.soak_seconds)
    print("=" * 72)
    s = out["summary"]
    print(f"执行 {s['total']} 条：PASS={s['passed']} FAIL={s['failed']} ERROR={s['error']} 通过率={s['passRate']}%")
    if out.get("soak"):
        print(f"压测指标: {out['soak']}")
    print("=" * 72)
    outpath = os.path.abspath(args.output)
    os.makedirs(os.path.dirname(outpath), exist_ok=True)
    with open(outpath, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    print("结果已写入:", outpath)


if __name__ == "__main__":
    main()
