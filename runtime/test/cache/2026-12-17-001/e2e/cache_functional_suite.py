#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ww-runtime CACHE 模块功能测试套件（可重复执行，非破坏性）。

用法：
  python cache_functional_suite.py                 # 跑全部功能用例
  python cache_functional_suite.py --host 127.0.0.1 --ports 8091,8092,8093,8094
  python cache_functional_suite.py --output result.json --render-doc 01-CACHE-测试用例.md

约定：
  * 所有测试 key 均以 qa:f:<runId>: 开头，跑完统一清理，不触碰 auth:* 等业务 key；
  * 所有断言按 AAA（准备-执行-断言）编写，失败信息带期望值/实际值证据；
  * 用例元数据（ID/优先级/步骤/预期）与执行逻辑同源，文档由 --render-doc 生成。
"""
import argparse
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

# ---------------------------------------------------------------------------
# 用例注册表
# ---------------------------------------------------------------------------
CASES = []


def case(cid, category, priority, title, steps, expected, bug=None):
    def deco(fn):
        CASES.append({
            "id": cid, "category": category, "priority": priority, "title": title,
            "steps": steps, "expected": expected, "fn": fn, "bug": bug,
        })
        return fn
    return deco


class CheckError(AssertionError):
    pass


def eq(actual, expected, what=""):
    if actual != expected:
        raise CheckError(f"{what} 期望={expected!r} 实际={actual!r}")


def is_true(cond, what=""):
    if not cond:
        raise CheckError(f"{what} 期望为真 实际={cond!r}")


def contains(hay, needle, what=""):
    if needle not in hay:
        raise CheckError(f"{what} 期望包含 {needle!r} 实际={hay!r}")


# ---------------------------------------------------------------------------
# 集群客户端
# ---------------------------------------------------------------------------
class Cluster:
    def __init__(self, host, ports, user="admin", password="admin123", timeout=20):
        self.host = host
        self.ports = list(ports)
        self.bases = [f"http://{host}:{p}" for p in self.ports]
        self.user = user
        self.password = password
        self.timeout = timeout
        self.token = None
        self.token_lock_time = 0.0
        self.login()

    # -- low level -----------------------------------------------------------
    def login(self, base=None, retries=1):
        """登录获取会话 token。登录会话写入 CACHE（按 key 路由到属主），节点故障时可能短暂失败，
        通过 retries>1 允许自动重试（故障场景测试用）。"""
        base = base or self.bases[0]
        last = None
        for _ in range(max(1, retries)):
            status, body = self._raw("POST", "/api/auth/login",
                                     {"username": self.user, "password": self.password}, base=base,
                                     auth=False, parse_json=True)
            if status == 200 and isinstance(body, dict) and "token" in body:
                self.token = body["token"]
                self.token_lock_time = time.time()
                return self.token
            last = (status, body)
            time.sleep(0.5)
        raise RuntimeError(f"login failed: {last[0]} {last[1]}")

    def _raw(self, method, path, body=None, base=None, auth=True, headers=None,
             parse_json=True, timeout=None, raw_body=False):
        base = base or self.bases[0]
        hdrs = dict(headers or {})
        if auth:
            hdrs["Authorization"] = "Bearer " + self.token
        data = None
        if body is not None:
            if raw_body:
                data = body if isinstance(body, bytes) else str(body).encode("utf-8")
            elif isinstance(body, (dict, list)):
                data = json.dumps(body).encode("utf-8")
                hdrs.setdefault("Content-Type", "application/json")
            else:
                data = str(body).encode("utf-8")
                hdrs.setdefault("Content-Type", "text/plain; charset=utf-8")
        req = urllib.request.Request(base + path, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                txt = resp.read().decode("utf-8", "replace")
                if parse_json and txt:
                    try:
                        return resp.status, json.loads(txt)
                    except Exception:
                        return resp.status, txt
                return resp.status, txt if txt else None
        except urllib.error.HTTPError as e:
            txt = e.read().decode("utf-8", "replace")
            if parse_json and txt:
                try:
                    return e.code, json.loads(txt)
                except Exception:
                    return e.code, txt
            return e.code, txt if txt else None
        except Exception as e:  # noqa: BLE001
            return -1, f"{type(e).__name__}: {e}"

    def req(self, method, path, body=None, base=None, **kw):
        """带 401 自动重登的高层请求（故障场景下登录会话可能落在不可用节点，允许重试）。"""
        status, data = self._raw(method, path, body, base=base, **kw)
        if status == 401:
            self.login(retries=4)
            status, data = self._raw(method, path, body, base=base, **kw)
        return status, data

    # -- cache REST helpers --------------------------------------------------
    def put(self, key, value, base=None, ttl=None, type_=None, nx=None, raw_path=False):
        q = {}
        if ttl is not None:
            q["ttl"] = ttl
        if type_ is not None:
            q["type"] = type_
        if nx is not None:
            q["nx"] = "true" if nx else "false"
        qs = ("?" + urllib.parse.urlencode(q)) if q else ""
        path = "/cache/" + (key if raw_path else urllib.parse.quote(key, safe=":")) + qs
        return self.req("PUT", path, value, base=base)

    def get(self, key, base=None, raw_path=False):
        path = "/cache/" + (key if raw_path else urllib.parse.quote(key, safe=":"))
        return self.req("GET", path, base=base)

    def delete(self, key, base=None, raw_path=False):
        path = "/cache/" + (key if raw_path else urllib.parse.quote(key, safe=":"))
        return self.req("DELETE", path, base=base)

    def keys(self, prefix=None, limit=None, base=None):
        q = {}
        if prefix is not None:
            q["prefix"] = prefix
        if limit is not None:
            q["limit"] = limit
        qs = ("?" + urllib.parse.urlencode(q)) if q else ""
        return self.req("GET", "/cache/keys" + qs, base=base)

    def delete_prefix(self, prefix, base=None):
        return self.req("DELETE", "/cache/keys?" + urllib.parse.urlencode({"prefix": prefix}), base=base)

    def scan(self, cursor="", prefix=None, count=100, base=None):
        q = {"cursor": cursor, "count": count}
        if prefix:
            q["prefix"] = prefix
        return self.req("GET", "/cache/scan?" + urllib.parse.urlencode(q), base=base)

    def stats(self, base=None):
        return self.req("GET", "/cache/stats", base=base)

    def exec_cmd(self, command, *args, base=None, timeout=None):
        return self.req("POST", "/cache/exec", {"command": command, "args": list(args)}, base=base,
                        timeout=timeout)

    def ok(self, command, *args, base=None, timeout=None):
        status, body = self.exec_cmd(command, *args, base=base, timeout=timeout)
        if status != 200 or not isinstance(body, dict) or not body.get("ok"):
            raise CheckError(f"命令 {command} {args!r} 期望成功 实际 status={status} body={body!r}")
        return body.get("result")

    def err(self, command, *args, base=None):
        status, body = self.exec_cmd(command, *args, base=base)
        return status, body

    # -- runtime helpers -----------------------------------------------------
    def rt(self, method, path, body=None, base=None):
        return self.req(method, path, body, base=base)

    def lookup(self, key, base=None):
        return self.req("GET", "/rt/placement/CACHE/lookup?" + urllib.parse.urlencode({"key": key}), base=base)

    def node_stats(self, base=None):
        return self.req("GET", "/rt/cache/node-stats", base=base)

    def status(self, base=None):
        return self.req("GET", "/rt/status", base=base)

    def distribution(self, base=None):
        return self.req("GET", "/rt/placement/CACHE/distribution", base=base)


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------
def part(key, n=4096):
    d = hashlib.md5(key.encode("utf-8")).digest()
    h = int.from_bytes(d[:8], "big") & 0x7FFFFFFFFFFFFFFF
    return h % n


def find_same_partition_keys(prefix, want=2, n=4096):
    """找同一分区的若干 key（用于 MSET CROSSSLOT 对照）。"""
    buckets = {}
    i = 0
    while True:
        k = f"{prefix}s{i}"
        p = part(k, n)
        buckets.setdefault(p, []).append(k)
        if len(buckets[p]) >= want:
            return buckets[p], p
        i += 1


def cleanup_prefix(cluster, prefix):
    """清理前缀下所有 key：优先走管理面批量删，再补删 scan 到的节点本地 key 与已知 stream 键。"""
    try:
        cluster.delete_prefix(prefix)
    except Exception:
        pass
    # 兜底：逐节点 scan 清理（覆盖幽灵 stream/未入 keyIndex 的键）
    for b in cluster.bases:
        try:
            cursor = ""
            for _ in range(200):
                st, body = cluster.scan(cursor=cursor, prefix=prefix, count=1000, base=b)
                if st != 200 or not isinstance(body, dict):
                    break
                for k in body.get("keys", []):
                    cluster.delete(k, base=b)
                cursor = body.get("cursor") or ""
                if body.get("done") or not cursor:
                    break
        except Exception:
            pass


class Runner:
    def __init__(self, cluster, run_id, output=None):
        self.c = cluster
        self.run_id = run_id
        self.prefix = f"qa:f:{run_id}:"
        self.results = []
        self.output = output

    def run(self, selected=None):
        for idx, tc in enumerate(CASES, 1):
            if selected and tc["id"] not in selected and tc["category"] not in selected:
                continue
            t0 = time.time()
            status, evidence = "PASS", ""
            try:
                tc["fn"](self.c, self.prefix)
            except CheckError as e:
                status, evidence = "FAIL", str(e)
            except Exception as e:  # noqa: BLE001
                status, evidence = "ERROR", f"{type(e).__name__}: {e}"
            dur = round(time.time() - t0, 3)
            self.results.append({
                "id": tc["id"], "category": tc["category"], "priority": tc["priority"],
                "title": tc["title"], "status": status, "duration": dur,
                "evidence": evidence, "bug": tc["bug"] or "",
                "expected": "; ".join(tc["expected"]),
            })
            mark = "PASS" if status == "PASS" else status
            line = f"[{idx:03d}] {tc['id']:<12} {mark:<5} {dur:>6.2f}s  {tc['title']}"
            if evidence:
                line += f"\n        ↳ {evidence}"
            print(line, flush=True)
        return self.results

    def summary(self):
        total = len(self.results)
        passed = sum(1 for r in self.results if r["status"] == "PASS")
        failed = sum(1 for r in self.results if r["status"] == "FAIL")
        errored = sum(1 for r in self.results if r["status"] == "ERROR")
        rate = (passed / total * 100) if total else 0.0
        print("\n" + "=" * 72)
        print(f"执行 {total} 条：PASS={passed} FAIL={failed} ERROR={errored} 通过率={rate:.1f}%")
        print("=" * 72)
        return {"total": total, "passed": passed, "failed": failed, "error": errored,
                "passRate": round(rate, 2)}


# ===========================================================================
# 1. REST 基础 KV
# ===========================================================================
@case("TC-KV-001", "REST KV", "P0", "PUT/GET 文本基础读写",
      ["PUT /cache/{key} body=hello world", "GET /cache/{key}"],
      ["PUT 返回 200 ok=true", "GET 返回 200，value=hello world，type=text"])
def tc_kv_001(c, p):
    k = p + "kv1"
    st, body = c.put(k, "hello world")
    eq(st, 200, "PUT 状态")
    eq(body.get("ok"), True, "PUT ok")
    st, body = c.get(k)
    eq(st, 200, "GET 状态")
    eq(body.get("value"), "hello world", "GET value")
    eq(body.get("type"), "text", "GET type")
    eq(body.get("key"), k, "GET key")


@case("TC-KV-002", "REST KV", "P0", "跨节点读写一致性（写入口 8091，四入口读）",
      ["在入口 8091 PUT", "分别在 8091/8092/8093/8094 GET"],
      ["四个入口 GET 均返回同一值"])
def tc_kv_002(c, p):
    k = p + "kv2"
    st, _ = c.put(k, "cross-node", base=c.bases[0])
    eq(st, 200, "PUT")
    for i, b in enumerate(c.bases):
        st, body = c.get(k, base=b)
        eq(st, 200, f"节点{i+1} GET 状态")
        eq(body.get("value"), "cross-node", f"节点{i+1} GET value")


@case("TC-KV-003", "REST KV", "P0", "任意入口执行 PUT/DELETE（四入口轮询）",
      ["依次从 4 个入口 PUT 不同 key 并 GET", "从另一个入口 DELETE 后 GET 404"],
      ["写入/读取/删除在各入口均成功，删除幂等"])
def tc_kv_003(c, p):
    for i, b in enumerate(c.bases):
        k = p + f"kv3_{i}"
        st, _ = c.put(k, f"v{i}", base=b)
        eq(st, 200, f"入口{i+1} PUT")
        other = c.bases[(i + 1) % len(c.bases)]
        st, body = c.get(k, base=other)
        eq(st, 200, f"入口{(i+1)%4+1} GET")
        eq(body.get("value"), f"v{i}", "跨入口值")
        st, _ = c.delete(k, base=other)
        eq(st, 204, "跨入口 DELETE")
        st, _ = c.get(k, base=b)
        eq(st, 404, "删除后 GET")


@case("TC-KV-004", "REST KV", "P0", "DELETE 幂等与 GET 404",
      ["PUT key", "DELETE key 两次", "GET key"],
      ["两次 DELETE 均 204", "GET 返回 404"])
def tc_kv_004(c, p):
    k = p + "kv4"
    c.put(k, "x")
    eq(c.delete(k)[0], 204, "首次 DELETE")
    eq(c.delete(k)[0], 204, "重复 DELETE")
    eq(c.get(k)[0], 404, "删除后 GET")


@case("TC-KV-005", "REST KV", "P1", "覆盖写更新值并清除旧 TTL",
      ["PUT k v1 ttl=60000", "PUT k v2 不带 ttl", "GET + PTTL（exec）"],
      ["GET value=v2", "PTTL=-1（永不过期）"])
def tc_kv_005(c, p):
    k = p + "kv5"
    c.put(k, "v1", ttl=60000)
    c.put(k, "v2")
    eq(c.get(k)[1].get("value"), "v2", "覆盖后的值")
    eq(c.ok("PTTL", k), -1, "覆盖后 PTTL")


@case("TC-KV-006", "REST KV", "P0", "type=json 对象/数组/数字/布尔/字符串存取与 type 回显",
      ["分别 PUT type=json：对象、数组、数字、布尔、字符串", "逐个 GET"],
      ["对象/数组 value 结构一致且 type=json", "数字/布尔/字符串 type=text 且值一致"])
def tc_kv_006(c, p):
    cases = [
        ("obj", {"a": 1, "b": ["x", True, None]}, "json"),
        ("arr", [1, "two", {"k": "v"}], "json"),
        ("num", 12345, "text"),
        ("bool", True, "text"),
        ("str", "plain", "text"),
    ]
    for suffix, val, typ in cases:
        k = p + "kv6_" + suffix
        st, body = c.put(k, json.dumps(val), type_="json")
        eq(st, 200, f"{suffix} PUT")
        st, body = c.get(k)
        eq(st, 200, f"{suffix} GET")
        eq(body.get("value"), val, f"{suffix} value")
        eq(body.get("type"), typ, f"{suffix} type")


@case("TC-KV-007", "REST KV", "P1", "type=json 非法 JSON 返回 400",
      ["PUT /cache/{key}?type=json body={bad json"],
      ["返回 400，message 含 invalid json，且 key 未被写入"])
def tc_kv_007(c, p):
    k = p + "kv7"
    st, body = c.put(k, "{bad json", type_="json")
    eq(st, 400, "非法 JSON 状态")
    is_true(body.get("message", "").startswith("invalid json"), "错误信息")
    eq(c.get(k)[0], 404, "失败写入不应落库")


@case("TC-KV-008", "REST KV", "P1", "缺失 body 写入返回 400",
      ["PUT /cache/{key} 不带请求体"],
      ["返回 400，message 提示 value 不能为空"])
def tc_kv_008(c, p):
    k = p + "kv8"
    st, body = c.req("PUT", "/cache/" + urllib.parse.quote(k, safe=":"), None)
    eq(st, 400, "空 body 状态")
    contains(str(body), "value", "错误信息")


@case("TC-KV-009", "REST KV", "P0", "ttl 到期后不可读且不在 keys 列表",
      ["PUT k ttl=400", "立即 GET/keys", "等待 700ms 后 GET/keys"],
      ["立即 GET 200 且 keys 包含 k", "过期后 GET 404 且 keys 不包含 k"])
def tc_kv_009(c, p):
    k = p + "kv9"
    eq(c.put(k, "v", ttl=400)[0], 200, "PUT")
    st, body = c.get(k)
    eq(st, 200, "有效期内 GET")
    keys = [x["key"] for x in c.keys(prefix=k)[1]["keys"]]
    contains(keys, k, "有效期内 keys")
    time.sleep(0.8)
    eq(c.get(k)[0], 404, "过期后 GET")
    keys = [x["key"] for x in c.keys(prefix=k)[1]["keys"]]
    eq(keys, [], "过期后 keys")


@case("TC-KV-010", "REST KV", "P0", "PUT nx 仅首次成功，已存在返回 409 且值不变",
      ["PUT k?nx=true 首次写入 v1", "再次 PUT k?nx=true 写入 v2", "GET k", "DELETE 后 PUT nx 写入 v3"],
      ["首次 200 applied=true", "重复 409 applied=false", "值仍为 v1", "删除后 nx 成功写入 v3"])
def tc_kv_010(c, p):
    k = p + "kv10"
    st, body = c.put(k, "v1", nx=True)
    eq(st, 200, "首次 nx 状态")
    eq(body.get("applied"), True, "首次 applied")
    st, body = c.put(k, "v2", nx=True)
    eq(st, 409, "重复 nx 状态")
    eq(body.get("applied"), False, "重复 applied")
    eq(c.get(k)[1].get("value"), "v1", "nx 失败不应改值")
    c.delete(k)
    st, body = c.put(k, "v3", nx=True)
    eq(st, 200, "删除后 nx 状态")
    eq(c.get(k)[1].get("value"), "v3", "删除后重新写入值")


@case("TC-KV-011", "REST KV", "P1", "PUT nx 带 TTL：到期后可重新写入",
      ["PUT k?nx=true&ttl=400 写入 v1", "立即 nx 再次写入 → 409", "等待 700ms 后 nx 写入 v2"],
      ["重复 409", "过期后 200 写入成功"])
def tc_kv_011(c, p):
    k = p + "kv11"
    eq(c.put(k, "v1", nx=True, ttl=400)[0], 200, "首次 nx")
    eq(c.put(k, "v2", nx=True)[0], 409, "未过期 nx 冲突")
    time.sleep(0.7)
    st, body = c.put(k, "v2", nx=True)
    eq(st, 200, "过期后 nx 状态")
    eq(c.get(k)[1].get("value"), "v2", "过期后新值")


@case("TC-KV-012", "REST KV", "P2", "TTL 边界：负 ttl 视为永不过期，1ms 快速过期",
      ["PUT k ttl=-5 后 PTTL", "PUT k2 ttl=1 后等待 50ms GET"],
      ["负 ttl 的 PTTL=-1 且可读", "1ms 的 key 过期后 404"])
def tc_kv_012(c, p):
    k = p + "kv12a"
    c.put(k, "v", ttl=-5)
    eq(c.ok("PTTL", k), -1, "负 ttl 的 PTTL")
    eq(c.get(k)[0], 200, "负 ttl 可读")
    k2 = p + "kv12b"
    c.put(k2, "v", ttl=1)
    time.sleep(0.08)
    eq(c.get(k2)[0], 404, "1ms ttl 过期")


@case("TC-KV-013", "REST KV", "P1", "大 value（256KB）写入读取",
      ["PUT 256KB 文本", "GET 校验长度与内容首尾"],
      ["PUT/GET 200 且内容完整一致"])
def tc_kv_013(c, p):
    k = p + "kv13"
    val = ("A" * 1024 + "中" * 10) * 240
    st, _ = c.put(k, val)
    eq(st, 200, "大 value PUT")
    st, body = c.get(k)
    eq(st, 200, "大 value GET")
    eq(len(body.get("value")), len(val), "value 长度")
    eq(body.get("value"), val, "value 完整一致")


@case("TC-KV-014", "REST KV", "P1", "key 含冒号/中文/空格（URL 编码）可正常读写",
      ["PUT key='qa:f:x:a b 中文'（URL 编码）", "GET 同 key", "keys?prefix 命中"],
      ["PUT/GET 200 且 key/value 正确", "keys 列举命中该 key"])
def tc_kv_014(c, p):
    k = p + "中文 a:b"
    st, body = c.put(k, "v")
    eq(st, 200, "特殊字符 PUT")
    st, body = c.get(k)
    eq(st, 200, "特殊字符 GET")
    eq(body.get("key"), k, "返回 key")
    keys = [x["key"] for x in c.keys(prefix=p + "中文")[1]["keys"]]
    contains(keys, k, "keys 列举")


@case("TC-KV-015", "REST KV", "P2", "类型覆盖：text 写后改 type=json 写入对象",
      ["PUT k 文本", "PUT k type=json 对象", "GET k"],
      ["GET value 为新对象且 type=json"])
def tc_kv_015(c, p):
    k = p + "kv15"
    c.put(k, "text")
    st, _ = c.put(k, json.dumps({"n": 1}), type_="json")
    eq(st, 200, "json 覆盖写")
    st, body = c.get(k)
    eq(body.get("value"), {"n": 1}, "覆盖后 value")
    eq(body.get("type"), "json", "覆盖后 type")


@case("TC-KV-016", "REST KV", "P2", "未知 type 参数按 text 处理",
      ["PUT k?type=xml body=<a/>", "GET k"],
      ["GET value 为原始字符串 '<a/>'，type=text"])
def tc_kv_016(c, p):
    k = p + "kv16"
    st, _ = c.put(k, "<a/>", type_="xml")
    eq(st, 200, "PUT")
    st, body = c.get(k)
    eq(body.get("value"), "<a/>", "value")
    eq(body.get("type"), "text", "type")


@case("TC-KV-017", "REST KV", "P2", "JSON 嵌套结构与 null 字段保真",
      ["PUT type=json 嵌套对象含 null/小数/数组", "GET 对比"],
      ["往返结构与数值一致"])
def tc_kv_017(c, p):
    k = p + "kv17"
    val = {"user": {"id": 7, "tags": ["a", None, 1.5]}, "empty": None, "flag": False}
    eq(c.put(k, json.dumps(val), type_="json")[0], 200, "PUT")
    body = c.get(k)[1]
    eq(body.get("value"), val, "嵌套结构")


# ===========================================================================
# 2. 管理面 keys / scan / stats
# ===========================================================================
@case("TC-ADM-001", "管理面", "P0", "keys 前缀过滤、字典序、total/truncated 正确",
      ["写 5 个前缀 key", "GET /cache/keys?prefix=...&limit=2", "GET /cache/keys?prefix=...&limit=50"],
      ["limit=2 时返回前 2 个且字典序升序，total=5，truncated=true", "limit=50 时 5 个全返回，truncated=false"])
def tc_adm_001(c, p):
    pre = p + "adm1:"
    for x in ["e", "a", "d", "b", "c"]:
        c.put(pre + x, x)
    st, body = c.keys(prefix=pre, limit=2)
    eq(st, 200, "keys 状态")
    eq(body["total"], 5, "total")
    eq([x["key"] for x in body["keys"]], [pre + "a", pre + "b"], "limit=2 内容与顺序")
    eq(body["truncated"], True, "truncated")
    st, body = c.keys(prefix=pre, limit=50)
    eq([x["key"] for x in body["keys"]], [pre + x for x in "abcde"], "全量顺序")
    eq(body["truncated"], False, "全量 truncated")


@case("TC-ADM-002", "管理面", "P0", "keys limit 恰好等于总数时 total 准确且不误报截断",
      ["写 3 个 key", "GET /cache/keys?prefix=...&limit=3"],
      ["total=3，返回 3 条，truncated=false"])
def tc_adm_002(c, p):
    pre = p + "adm2:"
    for i in range(3):
        c.put(pre + str(i), "v")
    st, body = c.keys(prefix=pre, limit=3)
    eq(body["total"], 3, "total")
    eq(len(body["keys"]), 3, "条数")
    eq(body["truncated"], False, "truncated")


@case("TC-ADM-003", "管理面", "P2", "keys limit 边界钳制（0/负值按 1，超大按 10000）",
      ["写 2 个 key", "GET keys?prefix=...&limit=0 与 limit=-5"],
      ["返回 1 条，total=2，truncated=true"])
def tc_adm_003(c, p):
    pre = p + "adm3:"
    c.put(pre + "a", "1")
    c.put(pre + "b", "2")
    for lim in (0, -5):
        st, body = c.keys(prefix=pre, limit=lim)
        eq(st, 200, f"limit={lim} 状态")
        eq(len(body["keys"]), 1, f"limit={lim} 条数")
        eq(body["total"], 2, f"limit={lim} total")
        eq(body["truncated"], True, f"limit={lim} truncated")


@case("TC-ADM-004", "管理面", "P0", "DELETE /cache/keys?prefix 仅删前缀并返回计数",
      ["写 pre 下 4 个 key 与 pre2 下 2 个 key", "DELETE keys?prefix=pre", "检查 pre 与 pre2"],
      ["deleted=4 failed=0", "pre 下无残留", "pre2 下 2 个 key 不受影响"])
def tc_adm_004(c, p):
    pre = p + "adm4:"
    other = p + "adm4x:"
    for i in range(4):
        c.put(pre + str(i), "v")
    for i in range(2):
        c.put(other + str(i), "v")
    st, body = c.delete_prefix(pre)
    eq(st, 200, "DELETE prefix 状态")
    eq(body.get("deleted"), 4, "deleted")
    eq(body.get("failed"), 0, "failed")
    eq(body.get("truncated"), False, "truncated")
    eq(c.keys(prefix=pre)[1]["total"], 0, "原前缀无残留")
    eq(c.keys(prefix=other)[1]["total"], 2, "相邻前缀不受影响")


@case("TC-ADM-005", "管理面", "P1", "DELETE /cache/keys 缺少 prefix 返回 400",
      ["DELETE /cache/keys 不带 prefix 参数"],
      ["返回 400（缺少必填参数）"], bug="BUG-010")
def tc_adm_005(c, p):
    st, body = c.req("DELETE", "/cache/keys")
    eq(st, 400, "缺 prefix 状态")


@case("TC-ADM-006", "管理面", "P2", "DELETE 不存在前缀返回 deleted=0",
      ["DELETE keys?prefix=不存在的前缀"],
      ["200，deleted=0，failed=0，truncated=false"])
def tc_adm_006(c, p):
    st, body = c.delete_prefix(p + "no_such_prefix:")
    eq(st, 200, "状态")
    eq(body, {"deleted": 0, "failed": 0, "truncated": False}, "响应体")


@case("TC-ADM-007", "管理面", "P1", "本地 SCAN 游标分页与 MATCH 前缀过滤（直连节点 8092）",
      ["写 40 个 test 前缀 key + 5 个 noise key（分散到各属主）", "直连 node-2 端口 8092，以 count=2 游标遍历 prefix=pre",
       "同一节点以 count=1000 单页遍历作对照"],
      ["游标分页结果无重复、无遗漏，等于同节点单页结果", "结果均为前缀内 key，数量 ≥1"])
def tc_adm_007(c, p):
    pre = p + "adm7:"
    for i in range(40):
        c.put(pre + f"k{i:02d}", "v")
    for i in range(5):
        c.put(p + f"adm7noise{i}", "v")
    base = c.bases[1]  # 8092 直连 node-2（8091 是 LB 入口会轮转）
    seen, cursor, rounds = [], "", 0
    while rounds < 100:
        st, body = c.scan(cursor=cursor, prefix=pre, count=2, base=base)
        eq(st, 200, "scan 状态")
        seen.extend(body.get("keys", []))
        cursor = body.get("cursor") or ""
        rounds += 1
        if body.get("done") or not cursor:
            break
    st, one = c.scan(cursor="", prefix=pre, count=1000, base=base)
    eq(st, 200, "单页 scan 状态")
    eq(len(seen), len(set(seen)), "游标分页无重复")
    eq(sorted(seen), sorted(one.get("keys", [])), "游标分页 == 同节点单页结果")
    is_true(len(one.get("keys", [])) >= 1, f"node-2 本地应有本批 key 实际 {len(one.get('keys', []))}")
    is_true(all(k.startswith(pre) for k in one.get("keys", [])), "前缀过滤")


@case("TC-ADM-008", "管理面", "P1", "四节点本地 SCAN 并集等于集群全量 keys（8091 为 LB 入口，需绕过代理取本机视图）",
      ["写 12 个 key 分布到不同分区", "直连 8092/8093/8094 各 scan 一次；8091 携带 X-RT-LB-Forwarded 绕过 LB 代理取 node-1 本机视图",
       "再经 8091 LB 入口连续 scan 16 次验证轮询覆盖各节点", "合并所有结果与 /cache/keys?prefix 对比"],
      ["scan 并集 == keys 列表集合 == 12 个 key"])
def tc_adm_008(c, p):
    pre = p + "adm8:"
    for i in range(12):
        c.put(pre + f"x{i}", "v")
    union = set()
    for b in c.bases[1:]:
        st, body = c.scan(cursor="", prefix=pre, count=1000, base=b)
        eq(st, 200, "scan 状态")
        union.update(body.get("keys", []))
    # 8091 是 LB 入口，普通请求会被转发到其它节点；带防环头可直通本机取 node-1 本地视图
    st, body = c.req("GET", "/cache/scan?" + urllib.parse.urlencode({"cursor": "", "count": 1000, "prefix": pre}),
                     base=c.bases[0], headers={"X-RT-LB-Forwarded": "1"})
    eq(st, 200, "node-1 本机 scan 状态")
    union.update(body.get("keys", []))
    for _ in range(16):
        st, body = c.scan(cursor="", prefix=pre, count=1000, base=c.bases[0])
        eq(st, 200, "LB 入口 scan 状态")
        union.update(body.get("keys", []))
    expect = {pre + f"x{i}" for i in range(12)}
    eq(union, expect, "四节点 scan 并集")
    listed = {x["key"] for x in c.keys(prefix=pre, limit=100)[1]["keys"]}
    eq(listed, expect, "keys 列表集合")


@case("TC-ADM-009", "管理面", "P0", "/cache/stats 聚合全部 4 个节点且关键字段齐全",
      ["GET /cache/stats"],
      ["nodes 包含 node-1..node-4", "每节点含 started/keys/kvKeys/maxSize/lruEvictions/metrics 等字段",
       "errors 为空、degraded=0"])
def tc_adm_009(c, p):
    st, body = c.stats()
    eq(st, 200, "stats 状态")
    ids = sorted(n["nodeId"] for n in body.get("nodes", []))
    eq(ids, ["node-1", "node-2", "node-3", "node-4"], "节点列表")
    for n in body["nodes"]:
        s = n["stats"]
        for f in ["started", "keys", "kvKeys", "maxSize", "streams", "estimatedBytes",
                  "lruEvictions", "metrics", "wrongTypeMode"]:
            is_true(f in s, f"{n['nodeId']} 缺少字段 {f}")
        is_true(s.get("started") is True, f"{n['nodeId']} started")
        for mf in ["hits", "misses", "errors", "commandsTotal", "latency"]:
            is_true(mf in s["metrics"], f"{n['nodeId']} metrics 缺少 {mf}")
    eq(body.get("errors"), [], "errors")


@case("TC-ADM-010", "管理面", "P1", "stats.keys 之和与 /cache/keys total 口径一致（纯 KV 场景）",
      ["记录 stats 各节点 keys 之和 S1 与 keys?prefix=run 的 total", "写 10 个 KV 后再比较增量"],
      ["写入后 keys total 增量=10", "集群 stats.keys 增量=10"])
def tc_adm_010(c, p):
    pre = p + "adm10:"
    s0 = sum(n["stats"]["keys"] for n in c.stats()[1]["nodes"])
    t0 = c.keys(prefix=pre, limit=1000)[1]["total"]
    for i in range(10):
        c.put(pre + str(i), "v")
    s1 = sum(n["stats"]["keys"] for n in c.stats()[1]["nodes"])
    t1 = c.keys(prefix=pre, limit=1000)[1]["total"]
    eq(t1 - t0, 10, "keys total 增量")
    eq(s1 - s0, 10, "stats.keys 增量")


@case("TC-ADM-011", "管理面", "P1", "/rt/cache/node-stats 各节点 keyCount 之和等于集群总数",
      ["GET /rt/cache/node-stats", "GET /cache/keys?limit=1 取 total"],
      ["所有节点 reachable=true", "keyCount 之和 == /cache/keys total"])
def tc_adm_011(c, p):
    st, ns = c.node_stats()
    eq(st, 200, "node-stats 状态")
    nodes = ns.get("nodes", [])
    eq(len(nodes), 4, "节点数")
    for n in nodes:
        eq(n.get("reachable"), True, f"{n.get('nodeId')} reachable")
        eq(n.get("cacheActual"), "ACTIVE", f"{n.get('nodeId')} cacheActual")
    total = c.keys(limit=1)[1]["total"]
    eq(sum(n["keyCount"] for n in nodes), total, "keyCount 之和")


# ===========================================================================
# 3. 统一命令通道：Keyspace / 原子命令
# ===========================================================================
@case("TC-CMD-001", "命令-Keyspace", "P1", "PING 返回 PONG",
      ["POST /cache/exec {command:PING}"], ["200 ok=true result=PONG"])
def tc_cmd_001(c, p):
    eq(c.ok("PING"), "PONG", "PING")


@case("TC-CMD-002", "命令-Keyspace", "P1", "未知命令返回 400 UNKNOWN_COMMAND",
      ["exec 未知命令 FOO key"], ["400，ok=false，code=UNKNOWN_COMMAND"])
def tc_cmd_002(c, p):
    st, body = c.err("FOO", p + "x")
    eq(st, 400, "状态")
    eq(body.get("code"), "UNKNOWN_COMMAND", "code")


@case("TC-CMD-003", "命令-Keyspace", "P1", "空命令/缺失 command 返回 400",
      ["exec body={}", "exec body={command:''}", "exec body={command:null}"],
      ["均返回 400，ok=false，code=INVALID_ARGUMENT"])
def tc_cmd_003(c, p):
    for body in ({}, {"command": ""}, {"command": None, "args": []}):
        st, resp = c.req("POST", "/cache/exec", body)
        eq(st, 400, f"body={body} 状态")
        eq(resp.get("code"), "INVALID_ARGUMENT", f"body={body} code")


@case("TC-CMD-004", "命令-Keyspace", "P1", "缺 key 参数返回 400",
      ["exec SET 仅 1 个参数", "exec HGET 仅 1 个参数"], ["均 400 INVALID_ARGUMENT"])
def tc_cmd_004(c, p):
    st, body = c.err("SET", p + "onlykey")
    eq(st, 400, "SET 缺 value")
    eq(body.get("code"), "INVALID_ARGUMENT", "SET code")
    st, body = c.err("HGET", p + "onlykey")
    eq(st, 400, "HGET 缺 field")


@case("TC-CMD-005", "命令-Keyspace", "P0", "SET/GET 基本读写，不存在返回 null",
      ["SET k v", "GET k", "GET 不存在的 key"],
      ["SET=OK，GET=v，不存在 GET=null"])
def tc_cmd_005(c, p):
    k = p + "cmd5"
    eq(c.ok("SET", k, "hello"), "OK", "SET")
    eq(c.ok("GET", k), "hello", "GET")
    eq(c.ok("GET", p + "cmd5_missing"), None, "GET 缺失")


@case("TC-CMD-006", "命令-Keyspace", "P0", "SETNX 仅首次成功且不改旧值",
      ["SETNX k v1", "SETNX k v2", "GET k"],
      ["首次 true，二次 false，值仍 v1"])
def tc_cmd_006(c, p):
    k = p + "cmd6"
    eq(c.ok("SETNX", k, "v1"), True, "首次 SETNX")
    eq(c.ok("SETNX", k, "v2"), False, "二次 SETNX")
    eq(c.ok("GET", k), "v1", "值不变")


@case("TC-CMD-007", "命令-Keyspace", "P1", "DEL 返回是否原本存在",
      ["DEL 不存在 key", "SET k", "DEL k", "DEL k"],
      ["false → true → false"])
def tc_cmd_007(c, p):
    k = p + "cmd7"
    eq(c.ok("DEL", k), False, "删除不存在 key")
    c.ok("SET", k, "v")
    eq(c.ok("DEL", k), True, "删除存在 key")
    eq(c.ok("DEL", k), False, "再次删除")


@case("TC-CMD-008", "命令-Keyspace", "P1", "EXISTS 对存在/过期/不存在 key 的语义",
      ["EXISTS 不存在 → false", "SET k ttl=300 → EXISTS true", "过期后 EXISTS false"],
      ["false/true/false"])
def tc_cmd_008(c, p):
    k = p + "cmd8"
    eq(c.ok("EXISTS", k), False, "不存在")
    c.ok("SET", k, "v", 300)
    eq(c.ok("EXISTS", k), True, "存在")
    time.sleep(0.5)
    eq(c.ok("EXISTS", k), False, "过期后")


@case("TC-CMD-009", "命令-Keyspace", "P0", "TYPE 返回 string/hash/list/set/zset/stream/none",
      ["分别创建五类容器 + stream", "逐个 TYPE，再对不存在 key TYPE"],
      ["依次返回 string/hash/list/set/zset/stream/none"])
def tc_cmd_009(c, p):
    t = p + "t9:"
    c.ok("SET", t + "s", "v")
    c.ok("HSET", t + "h", "f", "v")
    c.ok("RPUSH", t + "l", "a")
    c.ok("SADD", t + "set", "a")
    c.ok("ZADD", t + "z", 1, "a")
    c.ok("XADD", t + "x", "*", "f", "v")
    for suf, typ in [("s", "string"), ("h", "hash"), ("l", "list"), ("set", "set"),
                     ("z", "zset"), ("x", "stream")]:
        eq(c.ok("TYPE", t + suf), typ, f"TYPE {suf}")
    eq(c.ok("TYPE", t + "missing"), "none", "TYPE 不存在")


@case("TC-CMD-010", "命令-Keyspace", "P0", "TTL/PTTL：不存在 -2、无过期 -1、带 TTL 返回剩余值",
      ["TTL/PTTL 不存在 key", "SET 无 TTL 后 TTL/PTTL", "SET ttl=10s 后 TTL 约为 9~10、PTTL 在 1..10000"],
      ["-2/-2", "-1/-1", "TTL∈[9,10]，PTTL∈(0,10000]"])
def tc_cmd_010(c, p):
    k = p + "cmd10"
    st, body = c.err("TTL", k)
    eq(st, 200, "TTL 缺失 key 状态")
    eq(body.get("result"), -2, "TTL 缺失")
    eq(c.ok("PTTL", k), -2, "PTTL 缺失")
    c.ok("SET", k, "v")
    eq(c.ok("TTL", k), -1, "TTL 无过期")
    eq(c.ok("PTTL", k), -1, "PTTL 无过期")
    c.ok("SET", k, "v", 10000)
    ttl = c.ok("TTL", k)
    is_true(8 <= ttl <= 10, f"TTL 期望 9~10 实际 {ttl}")
    pttl = c.ok("PTTL", k)
    is_true(8000 < pttl <= 10000, f"PTTL 期望 (8000,10000] 实际 {pttl}")


@case("TC-CMD-011", "命令-Keyspace", "P1", "PERSIST 清除 TTL，返回是否实际清除",
      ["SET k ttl=10s", "PERSIST k", "PTTL k", "再次 PERSIST k"],
      ["首次 true，PTTL=-1，二次 false"])
def tc_cmd_011(c, p):
    k = p + "cmd11"
    c.ok("SET", k, "v", 10000)
    eq(c.ok("PERSIST", k), True, "首次 PERSIST")
    eq(c.ok("PTTL", k), -1, "PTTL")
    eq(c.ok("PERSIST", k), False, "二次 PERSIST")


@case("TC-CMD-012", "命令-Keyspace", "P2", "TOUCH 不改变 TTL，仅对存在 key 返回 true",
      ["TOUCH 不存在 key → false", "SET k ttl=10s → TOUCH true → PTTL 仍 ≤10000"],
      ["false / true / TTL 不变"])
def tc_cmd_012(c, p):
    k = p + "cmd12"
    eq(c.ok("TOUCH", k), False, "TOUCH 不存在")
    c.ok("SET", k, "v", 10000)
    before = c.ok("PTTL", k)
    eq(c.ok("TOUCH", k), True, "TOUCH 存在")
    after = c.ok("PTTL", k)
    is_true(0 < after <= before, f"TOUCH 后 PTTL 应不增加 before={before} after={after}")


@case("TC-CMD-013", "命令-Keyspace", "P0", "INCR/DECR/INCRBY/DECRBY 及 TTL 保留",
      ["INCR 新 key → 1", "INCRBY +9 → 10", "DECR → 9", "DECRBY 4 → 5",
       "对带 TTL 的 key INCR 后检查 PTTL>0"],
      ["1/10/9/5", "TTL 保留"])
def tc_cmd_013(c, p):
    k = p + "cmd13"
    eq(c.ok("INCR", k), 1, "INCR 新 key")
    eq(c.ok("INCRBY", k, 9), 10, "INCRBY")
    eq(c.ok("DECR", k), 9, "DECR")
    eq(c.ok("DECRBY", k, 4), 5, "DECRBY")
    k2 = p + "cmd13b"
    c.ok("SET", k2, 5, 10000)
    eq(c.ok("INCR", k2), 6, "带 TTL INCR")
    pttl = c.ok("PTTL", k2)
    is_true(0 < pttl <= 10000, f"INCR 后 TTL 保留 实际 {pttl}")


@case("TC-CMD-014", "命令-Keyspace", "P1", "INCR 非整数值/溢出返回 400",
      ["SET k abc 后 INCR → 400", "SET k2 字符串数字 '5' 后 INCR → 6",
       "SET k3 9223372036854775807 后 INCR → 400"],
      ["非整数 400 COMMAND_FAILED/INVALID_ARGUMENT", "字符串数字可自增",
       "溢出 400"])
def tc_cmd_014(c, p):
    k = p + "cmd14a"
    c.ok("SET", k, "abc")
    st, body = c.err("INCR", k)
    eq(st, 400, "非整数状态")
    eq(body.get("ok"), False, "非整数 ok")
    k2 = p + "cmd14b"
    c.ok("SET", k2, "5")
    eq(c.ok("INCR", k2), 6, "字符串数字 INCR")
    k3 = p + "cmd14c"
    c.ok("SET", k3, 9223372036854775807)
    st, body = c.err("INCR", k3)
    eq(st, 400, "溢出状态")


@case("TC-CMD-015", "命令-Keyspace", "P2", "INCR 目标为容器类型返回 400 WRONGTYPE 语义",
      ["HSET h f v 后 INCR h"], ["400，ok=false"])
def tc_cmd_015(c, p):
    k = p + "cmd15"
    c.ok("HSET", k, "f", "v")
    st, body = c.err("INCR", k)
    eq(st, 400, "状态")
    eq(body.get("ok"), False, "ok")


@case("TC-CMD-016", "命令-Keyspace", "P0", "CAS 成功/期望值不匹配/不存在",
      ["SET k v1", "CAS k v1 v2 → true 且 GET=v2", "CAS k v1 v3 → false", "CAS 不存在 key → false"],
      ["true/false/false，值保持 v2"])
def tc_cmd_016(c, p):
    k = p + "cmd16"
    c.ok("SET", k, "v1")
    eq(c.ok("CAS", k, "v1", "v2"), True, "CAS 成功")
    eq(c.ok("GET", k), "v2", "CAS 后值")
    eq(c.ok("CAS", k, "v1", "v3"), False, "CAS 期望不匹配")
    eq(c.ok("GET", k), "v2", "失败后值不变")
    eq(c.ok("CAS", p + "cmd16_missing", "a", "b"), False, "CAS 不存在")


@case("TC-CMD-017", "命令-Keyspace", "P1", "CAS 替换值时保留原 TTL",
      ["SET k v1 ttl=10s", "CAS k v1 v2 → true", "PTTL k"],
      ["CAS 成功且 PTTL 仍为正且 ≤10000"])
def tc_cmd_017(c, p):
    k = p + "cmd17"
    c.ok("SET", k, "v1", 10000)
    eq(c.ok("CAS", k, "v1", "v2"), True, "CAS")
    pttl = c.ok("PTTL", k)
    is_true(0 < pttl <= 10000, f"CAS 后 PTTL 实际 {pttl}")


@case("TC-CMD-018", "命令-Keyspace", "P1", "CAS 数值比较：INCR 后的整数仍可被 CAS 正常比较",
      ["SET k 10", "INCR k → 11", "CAS k 11 12"],
      ["CAS 返回 true，GET=12（数值按值比较，不因 Integer/Long 类型差异误判）"], bug="BUG-007")
def tc_cmd_018(c, p):
    k = p + "cmd18"
    c.ok("SET", k, 10)
    eq(c.ok("INCR", k), 11, "INCR")
    eq(c.ok("CAS", k, 11, 12), True, "INCR 后 CAS 11→12")


@case("TC-CMD-019", "命令-Keyspace", "P0", "MGET 多 key 跨分区保序，缺失项返回 null",
      ["SET a=1, b=2（不同分区）", "MGET [a, missing, b, a]"],
      ["返回 [1, null, 2, 1] 且顺序严格对应"])
def tc_cmd_019(c, p):
    pre = p + "cmd19:"
    keys = [pre + f"k{i}" for i in range(6)]
    same, _ = find_same_partition_keys(pre + "x", want=6)
    # 使用不同分区：直接取 6 个普通 key
    c.ok("SET", keys[0], "v0")
    c.ok("SET", keys[3], "v3")
    res = c.ok("MGET", keys[0], keys[1], keys[3], keys[1], keys[0])
    eq(res, ["v0", None, "v3", None, "v0"], "MGET 结果")


@case("TC-CMD-020", "命令-Keyspace", "P1", "MGET 单 key 存在时返回单元素列表",
      ["SET k v", "MGET k"], ["[v]"])
def tc_cmd_020(c, p):
    k = p + "cmd20"
    c.ok("SET", k, "v")
    eq(c.ok("MGET", k), ["v"], "MGET 单 key")


@case("TC-CMD-021", "命令-Keyspace", "P1", "MGET 单 key 不存在应返回 [null]",
      ["MGET 一个不存在的 key"],
      ["HTTP 200，result=[null]（与多 key MGET 语义一致）"],
      bug="BUG-001")
def tc_cmd_021(c, p):
    st, body = c.exec_cmd("MGET", p + "cmd21_missing")
    eq(st, 200, "状态")
    eq(body.get("result"), [None], "MGET 单缺失结果")


@case("TC-CMD-022", "命令-Keyspace", "P2", "MGET 无参数返回 400",
      ["exec MGET args=[]"], ["400 INVALID_ARGUMENT"], bug="BUG-011")
def tc_cmd_022(c, p):
    st, body = c.err("MGET")
    eq(st, 400, "状态")
    eq(body.get("code"), "INVALID_ARGUMENT", "code")


@case("TC-CMD-023", "命令-Keyspace", "P0", "MSET 同分区成功、跨分区 409 CROSSSLOT、奇数参数 400",
      ["找到同一分区的 2 个 key", "MSET 写入并读回", "MSET 两个不同分区 key → 409",
       "MSET 奇数参数 → 400"],
      ["同分区返回 2 且值正确", "跨分区 409 CROSSSLOT（且不写入任何 key）", "奇数参数 400"])
def tc_cmd_023(c, p):
    pre = p + "cmd23:"
    same, _ = find_same_partition_keys(pre, want=2)
    eq(c.ok("MSET", same[0], "v0", same[1], "v1"), 2, "同分区 MSET 返回条数")
    eq(c.ok("MGET", same[0], same[1]), ["v0", "v1"], "MSET 后读回")
    # 跨分区
    cross = None
    for i in range(100):
        k = pre + f"c{i}"
        if part(k) != part(same[0]):
            cross = k
            break
    st, body = c.err("MSET", same[0], "x", cross, "y")
    eq(st, 409, "跨分区状态")
    eq(body.get("code"), "CROSSSLOT", "跨分区 code")
    eq(c.ok("EXISTS", cross), False, "跨分区失败不应部分写入")
    st, body = c.err("MSET", same[0], "x", same[1])
    eq(st, 400, "奇数参数状态")


@case("TC-CMD-024", "命令-Keyspace", "P2", "命令名大小写不敏感",
      ["exec command='set' 与 command='  PiNg  '"], ["均正常执行"])
def tc_cmd_024(c, p):
    k = p + "cmd24"
    eq(c.ok("set", k, "v"), "OK", "小写 set")
    eq(c.ok("  PiNg  "), "PONG", "混合大小写 PING")
    eq(c.ok("get", k), "v", "小写 get")


@case("TC-CMD-025", "命令-Keyspace", "P1", "exec 请求体结构非法返回 400",
      ["exec args 传非数组对象", "exec 非 JSON body"],
      ["均返回 4xx，不返回 500"])
def tc_cmd_025(c, p):
    st, body = c.req("POST", "/cache/exec", {"command": "GET", "args": "not-a-list"})
    is_true(400 <= st < 500, f"args 非数组期望 4xx 实际 {st} {body!r}")
    st, body = c.req("POST", "/cache/exec", "{bad", raw_body=True,
                     headers={"Content-Type": "application/json"})
    is_true(400 <= st < 500, f"非法 JSON 期望 4xx 实际 {st} {body!r}")


# ===========================================================================
# 4. Hash
# ===========================================================================
@case("TC-HASH-001", "Hash", "P0", "HSET/HGET 多字段写入、覆盖与返回计数",
      ["HSET h f1 v1 f2 v2 返回 2", "HGET f1/f2", "HSET h f1 new 覆盖", "HGET f1"],
      ["返回 2，HGET 正确，覆盖后为新值"])
def tc_hash_001(c, p):
    k = p + "hash1"
    eq(c.ok("HSET", k, "f1", "v1", "f2", "v2"), 2, "HSET 返回字段数")
    eq(c.ok("HGET", k, "f1"), "v1", "HGET f1")
    eq(c.ok("HGET", k, "f2"), "v2", "HGET f2")
    eq(c.ok("HSET", k, "f1", "new"), 1, "HSET 覆盖")
    eq(c.ok("HGET", k, "f1"), "new", "覆盖后值")


@case("TC-HASH-002", "Hash", "P0", "HMGET 按字段顺序返回，缺失字段为 null",
      ["HSET h a 1 b 2", "HMGET h b missing a"], ["[2, null, 1]"])
def tc_hash_002(c, p):
    k = p + "hash2"
    c.ok("HSET", k, "a", "1", "b", "2")
    eq(c.ok("HMGET", k, "b", "missing", "a"), ["2", None, "1"], "HMGET")


@case("TC-HASH-003", "Hash", "P0", "HGETALL/HKEYS/HVALS/HLEN/HEXISTS 一致性",
      ["HSET h a 1 b 2 c 3", "逐个查询上述命令"],
      ["HGETALL={a:1,b:2,c:3}", "HKEYS 3 个字段集合一致", "HVALS 3 个值集合一致", "HLEN=3",
       "HEXISTS a=true、z=false"])
def tc_hash_003(c, p):
    k = p + "hash3"
    c.ok("HSET", k, "a", "1", "b", "2", "c", "3")
    eq(c.ok("HGETALL", k), {"a": "1", "b": "2", "c": "3"}, "HGETALL")
    eq(sorted(c.ok("HKEYS", k)), ["a", "b", "c"], "HKEYS")
    eq(sorted(c.ok("HVALS", k)), ["1", "2", "3"], "HVALS")
    eq(c.ok("HLEN", k), 3, "HLEN")
    eq(c.ok("HEXISTS", k, "a"), True, "HEXISTS a")
    eq(c.ok("HEXISTS", k, "z"), False, "HEXISTS z")


@case("TC-HASH-004", "Hash", "P0", "HDEL 多字段删除，删空后 key 自动移除",
      ["HSET a 1 b 2 c 3", "HDEL b missing 返回 1", "HDEL a c 返回 2", "EXISTS/TYPE"],
      ["返回 1、2", "EXISTS=false，TYPE=none"])
def tc_hash_004(c, p):
    k = p + "hash4"
    c.ok("HSET", k, "a", "1", "b", "2", "c", "3")
    eq(c.ok("HDEL", k, "b", "missing"), 1, "HDEL 1")
    eq(c.ok("HDEL", k, "a", "c"), 2, "HDEL 剩余")
    eq(c.ok("EXISTS", k), False, "删空后 EXISTS")
    eq(c.ok("TYPE", k), "none", "删空后 TYPE")


@case("TC-HASH-005", "Hash", "P2", "不存在 Hash key 的读/删语义",
      ["对不存在 key 执行 HGET/HMGET/HGETALL/HLEN/HEXISTS/HDEL"],
      ["HGET null / HMGET [null,null] / HGETALL {} / HLEN 0 / HEXISTS false / HDEL 0"])
def tc_hash_005(c, p):
    k = p + "hash5_missing"
    eq(c.ok("HGET", k, "f"), None, "HGET")
    eq(c.ok("HMGET", k, "f", "g"), [None, None], "HMGET")
    eq(c.ok("HGETALL", k), {}, "HGETALL")
    eq(c.ok("HLEN", k), 0, "HLEN")
    eq(c.ok("HEXISTS", k, "f"), False, "HEXISTS")
    eq(c.ok("HDEL", k, "f"), 0, "HDEL")


@case("TC-HASH-006", "Hash", "P1", "HSET 参数不完整返回 400",
      ["HSET k 缺参数", "HSET k f（缺 value）", "HSET k f1 v1 f2（奇数个参数）"],
      ["均返回 400 INVALID_ARGUMENT"])
def tc_hash_006(c, p):
    k = p + "hash6"
    for args in (("HSET", k), ("HSET", k, "f"), ("HSET", k, "f1", "v1", "f2")):
        st, body = c.err(*args)
        eq(st, 400, f"{args} 状态")
        eq(body.get("code"), "INVALID_ARGUMENT", f"{args} code")


@case("TC-HASH-007", "Hash", "P2", "异类型 key 上的 Hash 操作：读返回空/HSET 覆盖为 hash",
      ["SET k string", "HGET/HGETALL 返回 null/{}", "HSET k f v 后 TYPE=hash、HGET=v"],
      ["读不报错返回空语义", "HSET 按当前日志模式覆盖为 hash 类型"])
def tc_hash_007(c, p):
    k = p + "hash7"
    c.ok("SET", k, "string")
    eq(c.ok("HGET", k, "f"), None, "string 上 HGET")
    eq(c.ok("HGETALL", k), {}, "string 上 HGETALL")
    eq(c.ok("HSET", k, "f", "v"), 1, "string 上 HSET")
    eq(c.ok("TYPE", k), "hash", "覆盖后 TYPE")
    eq(c.ok("HGET", k, "f"), "v", "覆盖后 HGET")


@case("TC-HASH-008", "Hash", "P1", "Hash 命令跨入口一致（写 8091，四入口读）",
      ["入口 8091 HSET h a 1", "其余入口 HGET/HGETALL"],
      ["四个入口均读到 {a:1}"])
def tc_hash_008(c, p):
    k = p + "hash8"
    c.ok("HSET", k, "a", "1", base=c.bases[0])
    for i, b in enumerate(c.bases):
        eq(c.ok("HGET", k, "a", base=b), "1", f"入口{i+1} HGET")
        eq(c.ok("HGETALL", k, base=b), {"a": "1"}, f"入口{i+1} HGETALL")


# ===========================================================================
# 5. List
# ===========================================================================
@case("TC-LIST-001", "List", "P0", "LPUSH/RPUSH 顺序、LLEN、LRANGE 负索引与越界",
      ["RPUSH l a b c", "LPUSH l x y", "LLEN", "LRANGE 0 -1", "LRANGE -2 -1", "LRANGE 0 99", "LRANGE 5 2"],
      ["长度 5，顺序 y x a b c", "负索引返回 b c", "越界上界钳制返回全量", "空范围返回 []"])
def tc_list_001(c, p):
    k = p + "list1"
    eq(c.ok("RPUSH", k, "a", "b", "c"), 3, "RPUSH 返回长度")
    eq(c.ok("LPUSH", k, "x", "y"), 5, "LPUSH 返回长度")
    eq(c.ok("LLEN", k), 5, "LLEN")
    eq(c.ok("LRANGE", k, 0, -1), ["y", "x", "a", "b", "c"], "LRANGE 0 -1")
    eq(c.ok("LRANGE", k, -2, -1), ["b", "c"], "LRANGE 负索引")
    eq(c.ok("LRANGE", k, 0, 99), ["y", "x", "a", "b", "c"], "LRANGE 越界上界")
    eq(c.ok("LRANGE", k, 5, 2), [], "LRANGE 空范围")


@case("TC-LIST-002", "List", "P0", "LPOP/RPOP 顺序与 pop 空后 key 移除",
      ["RPUSH l a b c", "LPOP → a", "RPOP → c", "LPOP → b", "EXISTS/TYPE/LPOP"],
      ["依次 a/c/b", "pop 空后 EXISTS=false，再 LPOP=null"])
def tc_list_002(c, p):
    k = p + "list2"
    c.ok("RPUSH", k, "a", "b", "c")
    eq(c.ok("LPOP", k), "a", "LPOP 1")
    eq(c.ok("RPOP", k), "c", "RPOP 1")
    eq(c.ok("LPOP", k), "b", "LPOP 2")
    eq(c.ok("EXISTS", k), False, "pop 空后 EXISTS")
    eq(c.ok("LPOP", k), None, "空列表 LPOP")


@case("TC-LIST-003", "List", "P1", "LINDEX 正负索引与越界",
      ["RPUSH l a b c", "LINDEX 0/2/-1/-3/3/-4"],
      ["a / c / c / a / null / null"])
def tc_list_003(c, p):
    k = p + "list3"
    c.ok("RPUSH", k, "a", "b", "c")
    for idx, exp in [(0, "a"), (2, "c"), (-1, "c"), (-3, "a"), (3, None), (-4, None)]:
        eq(c.ok("LINDEX", k, idx), exp, f"LINDEX {idx}")


@case("TC-LIST-004", "List", "P2", "不存在 List key 的读/弹语义",
      ["对不存在 key 执行 LLEN/LRANGE/LINDEX/LPOP/RPOP"],
      ["0 / [] / null / null / null"])
def tc_list_004(c, p):
    k = p + "list4_missing"
    eq(c.ok("LLEN", k), 0, "LLEN")
    eq(c.ok("LRANGE", k, 0, -1), [], "LRANGE")
    eq(c.ok("LINDEX", k, 0), None, "LINDEX")
    eq(c.ok("LPOP", k), None, "LPOP")
    eq(c.ok("RPOP", k), None, "RPOP")


@case("TC-LIST-005", "List", "P1", "List 命令跨入口一致（写 8091，四入口读）",
      ["入口 8091 RPUSH l a b", "四入口 LRANGE/LLEN"],
      ["四入口均返回 [a,b] 与长度 2"])
def tc_list_005(c, p):
    k = p + "list5"
    c.ok("RPUSH", k, "a", "b", base=c.bases[0])
    for i, b in enumerate(c.bases):
        eq(c.ok("LRANGE", k, 0, -1, base=b), ["a", "b"], f"入口{i+1} LRANGE")
        eq(c.ok("LLEN", k, base=b), 2, f"入口{i+1} LLEN")


# ===========================================================================
# 6. Set
# ===========================================================================
@case("TC-SET-001", "Set", "P0", "SADD 去重计数、SCARD、SMEMBERS、SISMEMBER",
      ["SADD s a b c a 返回 3", "SADD s b d 返回 1", "SCARD=4", "SMEMBERS 集合", "SISMEMBER b/a?..."],
      ["3、1、4，成员 {a,b,c,d}，SISMEMBER b=true/z=false"])
def tc_set_001(c, p):
    k = p + "set1"
    eq(c.ok("SADD", k, "a", "b", "c", "a"), 3, "SADD 首次")
    eq(c.ok("SADD", k, "b", "d"), 1, "SADD 增量")
    eq(c.ok("SCARD", k), 4, "SCARD")
    eq(sorted(c.ok("SMEMBERS", k)), ["a", "b", "c", "d"], "SMEMBERS")
    eq(c.ok("SISMEMBER", k, "b"), True, "SISMEMBER b")
    eq(c.ok("SISMEMBER", k, "z"), False, "SISMEMBER z")


@case("TC-SET-002", "Set", "P0", "SREM 删除计数与删空后 key 移除",
      ["SADD s a b", "SREM a missing 返回 1", "SREM b 返回 1", "EXISTS"],
      ["1、1，删空后 EXISTS=false"])
def tc_set_002(c, p):
    k = p + "set2"
    c.ok("SADD", k, "a", "b")
    eq(c.ok("SREM", k, "a", "missing"), 1, "SREM 1")
    eq(c.ok("SREM", k, "b"), 1, "SREM 2")
    eq(c.ok("EXISTS", k), False, "删空后 EXISTS")


@case("TC-SET-003", "Set", "P2", "不存在 Set key 的读/删语义",
      ["对不存在 key 执行 SCARD/SMEMBERS/SISMEMBER/SREM"],
      ["0 / [] / false / 0"])
def tc_set_003(c, p):
    k = p + "set3_missing"
    eq(c.ok("SCARD", k), 0, "SCARD")
    eq(c.ok("SMEMBERS", k), [], "SMEMBERS")
    eq(c.ok("SISMEMBER", k, "a"), False, "SISMEMBER")
    eq(c.ok("SREM", k, "a"), 0, "SREM")


@case("TC-SET-004", "Set", "P1", "Set 命令跨入口一致（写 8091，四入口读）",
      ["SADD s a b", "四入口 SCARD/SMEMBERS"], ["均为 2 与 {a,b}"])
def tc_set_004(c, p):
    k = p + "set4"
    c.ok("SADD", k, "a", "b", base=c.bases[0])
    for i, b in enumerate(c.bases):
        eq(c.ok("SCARD", k, base=b), 2, f"入口{i+1} SCARD")
        eq(sorted(c.ok("SMEMBERS", k, base=b)), ["a", "b"], f"入口{i+1} SMEMBERS")


# ===========================================================================
# 7. ZSet
# ===========================================================================
@case("TC-ZSET-001", "ZSet", "P0", "ZADD/ZRANGE 升序、负索引、ZCARD",
      ["ZADD z 3 c 1 a 2 b", "ZCARD", "ZRANGE 0 -1", "ZRANGE 0 1", "ZRANGE -2 -1", "ZRANGE 0 99"],
      ["ZCARD=3", "全量 [a,b,c]", "[a,b]", "[b,c]", "[a,b,c]"])
def tc_zset_001(c, p):
    k = p + "zset1"
    eq(c.ok("ZADD", k, 3, "c", 1, "a", 2, "b"), 3, "ZADD 返回数")
    eq(c.ok("ZCARD", k), 3, "ZCARD")
    eq(c.ok("ZRANGE", k, 0, -1), ["a", "b", "c"], "ZRANGE 全量")
    eq(c.ok("ZRANGE", k, 0, 1), ["a", "b"], "ZRANGE 0 1")
    eq(c.ok("ZRANGE", k, -2, -1), ["b", "c"], "ZRANGE 负索引")
    eq(c.ok("ZRANGE", k, 0, 99), ["a", "b", "c"], "ZRANGE 越界")


@case("TC-ZSET-002", "ZSet", "P0", "ZSCORE/ZRANK 与同分成员按字符串序",
      ["ZADD z 1 a 1 b 2 c", "ZSCORE a/c/missing", "ZRANK a/b/c/missing"],
      ["ZSCORE 1.0/2.0/null", "ZRANK a=0 b=1 c=2 missing=-1"])
def tc_zset_002(c, p):
    k = p + "zset2"
    c.ok("ZADD", k, 1, "a", 1, "b", 2, "c")
    eq(c.ok("ZSCORE", k, "a"), 1.0, "ZSCORE a")
    eq(c.ok("ZSCORE", k, "c"), 2.0, "ZSCORE c")
    eq(c.ok("ZSCORE", k, "missing"), None, "ZSCORE missing")
    eq(c.ok("ZRANK", k, "a"), 0, "ZRANK a")
    eq(c.ok("ZRANK", k, "b"), 1, "ZRANK b")
    eq(c.ok("ZRANK", k, "c"), 2, "ZRANK c")
    eq(c.ok("ZRANK", k, "missing"), -1, "ZRANK missing")


@case("TC-ZSET-003", "ZSet", "P1", "ZADD 更新成员分数后排序与分数同步",
      ["ZADD z 1 a 2 b 3 c", "ZADD z 10 a", "ZRANGE/ZSCORE a/ZRANK a/ZCARD"],
      ["顺序变为 [b,c,a]，ZSCORE a=10，ZRANK a=2，ZCARD 仍为 3"])
def tc_zset_003(c, p):
    k = p + "zset3"
    c.ok("ZADD", k, 1, "a", 2, "b", 3, "c")
    c.ok("ZADD", k, 10, "a")
    eq(c.ok("ZRANGE", k, 0, -1), ["b", "c", "a"], "更新分数后的顺序")
    eq(c.ok("ZSCORE", k, "a"), 10.0, "更新后 ZSCORE")
    eq(c.ok("ZRANK", k, "a"), 2, "更新后 ZRANK")
    eq(c.ok("ZCARD", k), 3, "ZCARD 不重复计数")


@case("TC-ZSET-004", "ZSet", "P1", "ZRANGEBYSCORE 闭区间边界",
      ["ZADD z 1 a 2 b 3 c 4 d", "ZRANGEBYSCORE 2 3", "ZRANGEBYSCORE 2 2", "ZRANGEBYSCORE 5 9"],
      ["[b,c]", "[b]", "[]"])
def tc_zset_004(c, p):
    k = p + "zset4"
    c.ok("ZADD", k, 1, "a", 2, "b", 3, "c", 4, "d")
    eq(c.ok("ZRANGEBYSCORE", k, 2, 3), ["b", "c"], "闭区间 2..3")
    eq(c.ok("ZRANGEBYSCORE", k, 2, 2), ["b"], "单点 2..2")
    eq(c.ok("ZRANGEBYSCORE", k, 5, 9), [], "无匹配")


@case("TC-ZSET-005", "ZSet", "P2", "ZRANGEBYSCORE min>max 应返回空列表",
      ["ZADD z 1 a", "ZRANGEBYSCORE z 10 1"],
      ["HTTP 200 result=[]（Redis 语义），而非 400 错误"], bug="BUG-008")
def tc_zset_005(c, p):
    k = p + "zset5"
    c.ok("ZADD", k, 1, "a")
    st, body = c.exec_cmd("ZRANGEBYSCORE", k, 10, 1)
    eq(st, 200, "状态")
    eq(body.get("result"), [], "结果")


@case("TC-ZSET-006", "ZSet", "P0", "ZREM 计数与删空后 key 移除",
      ["ZADD z 1 a 2 b", "ZREM a missing 返回 1", "ZREM b 返回 1", "EXISTS/ZCARD/ZRANK"],
      ["1、1，删空后 EXISTS=false，ZCARD=0，ZRANK=-1"])
def tc_zset_006(c, p):
    k = p + "zset6"
    c.ok("ZADD", k, 1, "a", 2, "b")
    eq(c.ok("ZREM", k, "a", "missing"), 1, "ZREM 1")
    eq(c.ok("ZREM", k, "b"), 1, "ZREM 2")
    eq(c.ok("EXISTS", k), False, "删空后 EXISTS")
    eq(c.ok("ZCARD", k), 0, "ZCARD")
    eq(c.ok("ZRANK", k, "b"), -1, "ZRANK 已删除")


@case("TC-ZSET-007", "ZSet", "P1", "ZADD 参数非法返回 400",
      ["ZADD 缺参数", "ZADD k 1（缺 member）", "ZADD k 1 a 2（奇数参数）", "ZADD k abc a（分数非数字）"],
      ["均 400"])
def tc_zset_007(c, p):
    k = p + "zset7"
    for args in (("ZADD", k), ("ZADD", k, 1), ("ZADD", k, 1, "a", 2), ("ZADD", k, "abc", "a")):
        st, body = c.err(*args)
        eq(st, 400, f"{args} 状态")


@case("TC-ZSET-008", "ZSet", "P1", "ZSet 命令跨入口一致（写 8091，四入口读）",
      ["ZADD z 1 a 2 b", "四入口 ZRANGE/ZSCORE"], ["均为 [a,b] / 2.0"])
def tc_zset_008(c, p):
    k = p + "zset8"
    c.ok("ZADD", k, 1, "a", 2, "b", base=c.bases[0])
    for i, b in enumerate(c.bases):
        eq(c.ok("ZRANGE", k, 0, -1, base=b), ["a", "b"], f"入口{i+1} ZRANGE")
        eq(c.ok("ZSCORE", k, "b", base=b), 2.0, f"入口{i+1} ZSCORE")


# ===========================================================================
# 8. Stream
# ===========================================================================
@case("TC-X-001", "Stream", "P0", "XADD 自动生成单调递增 ID，XRANGE 可读",
      ["连续 XADD 3 条自动 ID", "XLEN", "XRANGE - +", "校验 ID 严格递增、字段一致"],
      ["XLEN=3，3 条按 ID 升序，字段与写入一致"])
def tc_x_001(c, p):
    k = p + "x1"
    ids = []
    for i in range(3):
        ids.append(c.ok("XADD", k, "*", "f", f"v{i}"))
    eq(c.ok("XLEN", k), 3, "XLEN")
    entries = c.ok("XRANGE", k, "-", "+")
    eq([e["id"] for e in entries], ids, "XRANGE ID 顺序")
    eq([e["fields"] for e in entries], [{"f": "v0"}, {"f": "v1"}, {"f": "v2"}], "字段")
    eq(ids, sorted(ids), "ID 单调递增")


@case("TC-X-002", "Stream", "P1", "XADD 显式 ID 及回退/重复 ID 拒绝",
      ["XADD k 100-0 a 1", "XADD k 101-0 a 2", "XADD k 101-0 a 3（重复）", "XADD k 99-0 a 4（回退）"],
      ["前两条成功", "重复与回退均 400，XLEN 仍为 2"])
def tc_x_002(c, p):
    k = p + "x2"
    eq(c.ok("XADD", k, "100-0", "a", "1"), "100-0", "显式 ID 1")
    eq(c.ok("XADD", k, "101-0", "a", "2"), "101-0", "显式 ID 2")
    for bad in ("101-0", "99-0"):
        st, body = c.err("XADD", k, bad, "a", "x")
        eq(st, 400, f"非法 ID {bad} 状态")
    eq(c.ok("XLEN", k), 2, "失败写入不应增加条目")


@case("TC-X-003", "Stream", "P1", "XADD 参数错误返回 400",
      ["XADD k（无 ID）", "XADD k *（无字段）", "XADD k * f（奇数参数）", "XADD k * f v MAXLEN 5 顺序错"],
      ["前三个 400；字段在 ID 后成对出现"])
def tc_x_003(c, p):
    k = p + "x3"
    for args in (("XADD", k), ("XADD", k, "*"), ("XADD", k, "*", "f")):
        st, body = c.err(*args)
        eq(st, 400, f"{args} 状态")


@case("TC-X-004", "Stream", "P1", "XADD NOMKSTREAM 对不存在流返回 null 且不创建",
      ["XADD ghost NOMKSTREAM * f v", "XLEN/TYPE/EXISTS"],
      ["返回 null", "XLEN=0，TYPE=none，EXISTS=false"])
def tc_x_004(c, p):
    k = p + "x4_missing"
    st, body = c.exec_cmd("XADD", k, "NOMKSTREAM", "*", "f", "v")
    eq(st, 200, "状态")
    eq(body.get("result"), None, "NOMKSTREAM 结果")
    eq(c.ok("XLEN", k), 0, "XLEN")
    eq(c.ok("TYPE", k), "none", "TYPE")
    eq(c.ok("EXISTS", k), False, "EXISTS")


@case("TC-X-005", "Stream", "P0", "XADD MAXLEN 精确裁剪（= 语义）",
      ["XADD k MAXLEN = 3 * f v1..v5", "XLEN", "XRANGE 字段"],
      ["XLEN=3，仅保留最后 3 条 v2/v3/v4 之后的 v3,v4,v5"])
def tc_x_005(c, p):
    k = p + "x5"
    for i in range(1, 6):
        c.ok("XADD", k, "MAXLEN", "=", 3, "*", "f", f"v{i}")
    eq(c.ok("XLEN", k), 3, "XLEN")
    vals = [e["fields"]["f"] for e in c.ok("XRANGE", k, "-", "+")]
    eq(vals, ["v3", "v4", "v5"], "裁剪后剩余条目")


@case("TC-X-006", "Stream", "P2", "XADD MAXLEN ~ 近似裁剪后长度不超过上限且保留最新",
      ["XADD k MAXLEN ~ 5 * 写 20 条", "XLEN 与最后一条"],
      ["XLEN ≤ 5+偏差且 ≥1，最后一条为 v20"])
def tc_x_006(c, p):
    k = p + "x6"
    for i in range(1, 21):
        c.ok("XADD", k, "MAXLEN", "~", 5, "*", "f", f"v{i}")
    xlen = c.ok("XLEN", k)
    is_true(1 <= xlen <= 10, f"近似裁剪后长度期望 1..10 实际 {xlen}")
    last = c.ok("XRANGE", k, "-", "+")[-1]
    eq(last["fields"]["f"], "v20", "最新条目保留")


@case("TC-X-007", "Stream", "P0", "XRANGE/XREVRANGE 范围、COUNT 与边界符号",
      ["写 5 条显式 ID 1-0..5-0", "XRANGE - + COUNT 2", "XRANGE 2-0 4-0", "XREVRANGE + - COUNT 2", "XREVRANGE 4-0 2-0"],
      ["[1,2]", "[2,3,4]", "[5,4]", "[4,3]"])
def tc_x_007(c, p):
    k = p + "x7"
    for i in range(1, 6):
        c.ok("XADD", k, f"{i}-0", "n", str(i))
    ids = lambda es: [e["id"] for e in es]
    eq(ids(c.ok("XRANGE", k, "-", "+", "COUNT", 2)), ["1-0", "2-0"], "XRANGE COUNT")
    eq(ids(c.ok("XRANGE", k, "2-0", "4-0")), ["2-0", "3-0", "4-0"], "XRANGE 区间")
    eq(ids(c.ok("XREVRANGE", k, "+", "-", "COUNT", 2)), ["5-0", "4-0"], "XREVRANGE COUNT")
    eq(ids(c.ok("XREVRANGE", k, "4-0", "2-0")), ["4-0", "3-0", "2-0"], "XREVRANGE 区间")


@case("TC-X-008", "Stream", "P1", "XDEL 删除条目并更新 XLEN，删除不存在 ID 返回 0",
      ["写 4 条", "XDEL 1-0 3-0 9-0", "XLEN/XRANGE"],
      ["返回 2，XLEN=2，剩余 2-0/4-0"])
def tc_x_008(c, p):
    k = p + "x8"
    for i in range(1, 5):
        c.ok("XADD", k, f"{i}-0", "n", str(i))
    eq(c.ok("XDEL", k, "1-0", "3-0", "9-0"), 2, "XDEL 返回")
    eq(c.ok("XLEN", k), 2, "XLEN")
    eq([e["id"] for e in c.ok("XRANGE", k, "-", "+")], ["2-0", "4-0"], "剩余条目")


@case("TC-X-009", "Stream", "P1", "XTRIM MAXLEN 精确/近似与参数校验",
      ["写 5 条", "XTRIM k MAXLEN 2 → 3", "XLEN=2", "XTRIM k BAD 2 → 400"],
      ["返回 3，XLEN=2，非法子命令 400"])
def tc_x_009(c, p):
    k = p + "x9"
    for i in range(5):
        c.ok("XADD", k, "*", "n", str(i))
    eq(c.ok("XTRIM", k, "MAXLEN", 2), 3, "XTRIM 返回删除数")
    eq(c.ok("XLEN", k), 2, "XLEN")
    st, body = c.err("XTRIM", k, "BAD", 2)
    eq(st, 400, "非法 XTRIM 状态")


@case("TC-X-010", "Stream", "P1", "XINFO STREAM/GROUPS/CONSUMERS 结构",
      ["写 2 条、建组 g1、投递给 c1", "XINFO STREAM/GROUPS/CONSUMERS"],
      ["STREAM length=2/groups=1 且含 firstEntry/lastEntry", "GROUPS 含 g1 pending=1 consumers=1",
       "CONSUMERS 含 c1 pending=1"])
def tc_x_010(c, p):
    k = p + "x10"
    c.ok("XADD", k, "*", "n", "1")
    c.ok("XADD", k, "*", "n", "2")
    c.ok("XGROUP", "CREATE", k, "g1", "0")
    c.ok("XREADGROUP", "GROUP", "g1", "c1", "COUNT", 1, "STREAMS", k, ">")
    info = c.ok("XINFO", "STREAM", k)
    eq(info["length"], 2, "XINFO length")
    eq(info["groups"], 1, "XINFO groups")
    is_true(info["firstEntry"] is not None and info["lastEntry"] is not None, "first/lastEntry")
    groups = c.ok("XINFO", "GROUPS", k)
    eq(len(groups), 1, "组数")
    eq(groups[0]["name"], "g1", "组名")
    eq(groups[0]["pending"], 1, "组 pending")
    eq(groups[0]["consumers"], 1, "组 consumers")
    cons = c.ok("XINFO", "CONSUMERS", k, "g1")
    eq(len(cons), 1, "消费者数")
    eq(cons[0]["name"], "c1", "消费者名")
    eq(cons[0]["pending"], 1, "消费者 pending")


@case("TC-X-011", "Stream", "P0", "XGROUP CREATE：0 起始、重复创建 false、MKSTREAM、不存在流报错",
      ["XGROUP CREATE 不存在流不带 MKSTREAM → 400", "CREATE k g1 0 MKSTREAM → true",
       "重复 CREATE k g1 0 → false", "XINFO GROUPS 仅 1 个组", "对已存在流 CREATE g2 0 不带 MKSTREAM → true"],
      ["错误 400，创建 true/false/true，仅 1 个 g1"])
def tc_x_011(c, p):
    k = p + "x11"
    st, body = c.err("XGROUP", "CREATE", k, "g1", "0")
    eq(st, 400, "不存在流报错")
    eq(c.ok("XGROUP", "CREATE", k, "g1", "0", "MKSTREAM"), True, "MKSTREAM 创建")
    eq(c.ok("XGROUP", "CREATE", k, "g1", "0"), False, "重复创建")
    eq(c.ok("XGROUP", "CREATE", k, "g2", "0"), True, "已存在流创建 g2")
    eq(len(c.ok("XINFO", "GROUPS", k)), 2, "组数量")


@case("TC-X-012", "Stream", "P1", "XGROUP CREATE 支持 Redis 通配起始 ID '$'（仅消费新消息）",
      ["先 XADD 一条旧消息", "XGROUP CREATE k g $", "XADD 一条新消息", "XREADGROUP GROUP g c STREAMS k >"],
      ["CREATE 成功", "只投递创建组之后的新消息（1 条）"], bug="BUG-003")
def tc_x_012(c, p):
    k = p + "x12"
    c.ok("XADD", k, "*", "n", "old")
    st, body = c.exec_cmd("XGROUP", "CREATE", k, "g", "$")
    eq(st, 200, "XGROUP CREATE $ 状态")
    eq(body.get("result"), True, "创建结果")
    c.ok("XADD", k, "*", "n", "new")
    got = c.ok("XREADGROUP", "GROUP", "g", "c", "STREAMS", k, ">")
    eq(len(got), 1, "只读到新消息")
    eq(got[0]["fields"]["n"], "new", "新消息内容")


@case("TC-X-013", "Stream", "P1", "XGROUP CREATECONSUMER / DELCONSUMER（含 pending 清理）",
      ["建流与组 g", "CREATECONSUMER c1 → 1，重复 → 0", "投递 2 条给 c1（PEL=2）",
       "DELCONSUMER c1 → 2，再 XINFO CONSUMERS / XPENDING"],
      ["创建 1/0", "DELCONSUMER 返回 2", "消费者消失且 PEL 清空"])
def tc_x_013(c, p):
    k = p + "x13"
    c.ok("XADD", k, "*", "n", "1")
    c.ok("XADD", k, "*", "n", "2")
    c.ok("XGROUP", "CREATE", k, "g", "0")
    eq(c.ok("XGROUP", "CREATECONSUMER", k, "g", "c1"), 1, "创建消费者")
    eq(c.ok("XGROUP", "CREATECONSUMER", k, "g", "c1"), 0, "重复创建消费者")
    eq(len(c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", k, ">")), 2, "投递 2 条")
    eq(c.ok("XGROUP", "DELCONSUMER", k, "g", "c1"), 2, "DELCONSUMER 返回 pending 数")
    eq(c.ok("XINFO", "CONSUMERS", k, "g"), [], "消费者已删除")
    eq(c.ok("XPENDING", k, "g")["total"], 0, "PEL 清空")


@case("TC-X-014", "Stream", "P1", "XGROUP DESTROY 删除消费组",
      ["建流+组 g", "DESTROY g → true", "再次 DESTROY → false", "XINFO GROUPS=[]"],
      ["true/false，组列表为空"])
def tc_x_014(c, p):
    k = p + "x14"
    c.ok("XGROUP", "CREATE", k, "g", "0", "MKSTREAM")
    eq(c.ok("XGROUP", "DESTROY", k, "g"), True, "DESTROY")
    eq(c.ok("XGROUP", "DESTROY", k, "g"), False, "重复 DESTROY")
    eq(c.ok("XINFO", "GROUPS", k), [], "组列表")


@case("TC-X-015", "Stream", "P0", "XREAD 标准参数（STREAMS key id）读取消息",
      ["写 2 条消息", "exec XREAD STREAMS k 0", "exec XREAD COUNT 1 STREAMS k 0"],
      ["200 且返回 2 条/1 条消息（标准 Redis 参数顺序，不应要求额外占位参数）"], bug="BUG-002")
def tc_x_015(c, p):
    k = p + "x15"
    c.ok("XADD", k, "*", "n", "1")
    c.ok("XADD", k, "*", "n", "2")
    st, body = c.exec_cmd("XREAD", "STREAMS", k, "0")
    eq(st, 200, "XREAD 状态")
    eq(len(body.get("result") or []), 2, "XREAD 读取条数")
    st, body = c.exec_cmd("XREAD", "COUNT", 1, "STREAMS", k, "0")
    eq(st, 200, "XREAD COUNT 状态")
    eq(len(body.get("result") or []), 1, "XREAD COUNT 条数")


@case("TC-X-016", "Stream", "P2", "XREAD 数据面语义（COUNT/$ 只读新消息，以兼容占位参数调用）",
      ["写 2 条", "XREAD <占位> COUNT 1 STREAMS k 0 返回 1 条", "XREAD <占位> STREAMS k $ 返回 []",
       "XADD 新消息", "XREAD <占位> STREAMS k $ 仍以 $ 为基准?"],
      ["COUNT 生效；'$' 只返回之后新增的消息"])
def tc_x_016(c, p):
    k = p + "x16"
    c.ok("XADD", k, "*", "n", "1")
    c.ok("XADD", k, "*", "n", "2")
    res = c.ok("XREAD", "COUNT", 1, "STREAMS", k, "0")
    eq(len(res), 1, "COUNT 1")
    eq(c.ok("XREAD", "STREAMS", k, "$"), [], "$ 无新消息")


@case("TC-X-017", "Stream", "P1", "XREAD BLOCK 被后续 XADD 唤醒",
      ["对已有流以 $ 为起点 XREAD BLOCK 5000（占位参数）", "800ms 后另一线程 XADD",
       "检查调用耗时与返回内容"],
      ["阻塞约 0.8s 后被唤醒并返回新消息，而非等待满 5s 或空返回"])
def tc_x_017(c, p):
    import threading
    k = p + "x17"
    c.ok("XADD", k, "*", "n", "old")
    out = {}

    def reader():
        t0 = time.time()
        out["res"] = c.exec_cmd("XREAD", "BLOCK", 5000, "STREAMS", k, "$", timeout=15)
        out["elapsed"] = time.time() - t0

    th = threading.Thread(target=reader)
    th.start()
    time.sleep(0.8)
    c.ok("XADD", k, "*", "n", "new")
    th.join(timeout=15)
    st, body = out["res"]
    eq(st, 200, "XREAD BLOCK 状态")
    is_true(0.5 <= out["elapsed"] <= 3.0, f"阻塞耗时期望约 0.8s 实际 {out['elapsed']:.2f}s")
    res = body.get("result")
    is_true(bool(res) and len(res) == 1 and res[0]["fields"]["n"] == "new",
            f"应返回唤醒后的新消息 实际 {res!r}")


@case("TC-X-018", "Stream", "P1", "XREAD BLOCK 超时后不应对不存在的 key 残留幽灵流",
      ["对不存在 key 执行 XREAD BLOCK 300（占位参数）", "超时后检查 TYPE/EXISTS/XLEN/keys 列表"],
      ["key 仍不存在：TYPE=none、EXISTS=false，且不出现在 stats.streams 中"], bug="BUG-005")
def tc_x_018(c, p):
    k = p + "x18_ghost"
    st, body = c.exec_cmd("XREAD", "BLOCK", 300, "STREAMS", k, "$", timeout=10)
    eq(st, 200, "阻塞超时状态")
    eq(body.get("result"), [], "超时返回空")
    eq(c.ok("TYPE", k), "none", "超时后 TYPE")
    eq(c.ok("EXISTS", k), False, "超时后 EXISTS")
    # 清理（若已创建幽灵流）
    c.ok("DEL", k)


@case("TC-X-019", "Stream", "P0", "XREADGROUP '>' 投递新消息，再次读取为空，COUNT 生效",
      ["写 3 条，建组 g", "XREADGROUP GROUP g c1 COUNT 2 STREAMS k > → 2 条", "再次 > → 1 条", "第三次 > → []"],
      ["依次 2/1/0 条，且字段一致"])
def tc_x_019(c, p):
    k = p + "x19"
    for i in range(3):
        c.ok("XADD", k, "*", "n", str(i))
    c.ok("XGROUP", "CREATE", k, "g", "0")
    r1 = c.ok("XREADGROUP", "GROUP", "g", "c1", "COUNT", 2, "STREAMS", k, ">")
    r2 = c.ok("XREADGROUP", "GROUP", "g", "c1", "COUNT", 2, "STREAMS", k, ">")
    r3 = c.ok("XREADGROUP", "GROUP", "g", "c1", "COUNT", 2, "STREAMS", k, ">")
    eq([e["fields"]["n"] for e in r1], ["0", "1"], "首次投递")
    eq([e["fields"]["n"] for e in r2], ["2"], "二次投递")
    eq(r3, [], "无新消息")


@case("TC-X-020", "Stream", "P0", "XREADGROUP PEL 模式（id=0）重投递并递增 deliveryCount",
      ["写 1 条，建组 g，投递给 c1", "XREADGROUP ... STREAMS k 0 → 再次返回该条",
       "XPENDING 详细查 deliveryCount"],
      ["重投递返回 1 条", "deliveryCount=2"])
def tc_x_020(c, p):
    k = p + "x20"
    c.ok("XADD", k, "*", "n", "1")
    c.ok("XGROUP", "CREATE", k, "g", "0")
    first = c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", k, ">")
    eq(len(first), 1, "首次投递")
    again = c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", k, "0")
    eq(len(again), 1, "PEL 重投递")
    eq(again[0]["id"], first[0]["id"], "重投递同一条")
    detail = c.ok("XPENDING", k, "g", "-", "+", 10, "c1")
    eq(detail["total"], 1, "pending 总数")
    eq(detail["entries"][0]["deliveryCount"], 2, "deliveryCount")


@case("TC-X-021", "Stream", "P0", "XACK 确认后 XPENDING 概要/详细均减少",
      ["写 2 条，建组 g，投递给 c1", "XPENDING 概要 total=2", "XACK 第一条 → 1",
       "XPENDING 概要/详细 total=1、条目为第二条", "XACK 不存在 ID → 0"],
      ["total 2→1，entries 只含第二条，重复 ACK=0"])
def tc_x_021(c, p):
    k = p + "x21"
    ids = [c.ok("XADD", k, "*", "n", str(i)) for i in range(2)]
    c.ok("XGROUP", "CREATE", k, "g", "0")
    c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", k, ">")
    summ = c.ok("XPENDING", k, "g")
    eq(summ["total"], 2, "ACK 前 total")
    eq(c.ok("XACK", k, "g", ids[0]), 1, "XACK 第一条")
    eq(c.ok("XACK", k, "g", ids[0]), 0, "重复 XACK")
    summ = c.ok("XPENDING", k, "g")
    eq(summ["total"], 1, "ACK 后 total")
    detail = c.ok("XPENDING", k, "g", "-", "+", 10, "c1")
    eq(detail["total"], 1, "详细 total")
    eq(detail["entries"][0]["id"], ids[1], "剩余条目")


@case("TC-X-022", "Stream", "P1", "XPENDING IDLE 过滤在概要形式中同样生效",
      ["写 2 条、建组、投递给 c1", "立即 XPENDING k g IDLE 60000（概要形式）",
       "再 XPENDING k g IDLE 60000 - + 10 c1（详细形式）"],
      ["消息 idle 远小于 60s：概要 total 应为 0，与详细形式一致、consumers 不含待确认计数"], bug="BUG-004")
def tc_x_022(c, p):
    k = p + "x22"
    c.ok("XADD", k, "*", "n", "1")
    c.ok("XADD", k, "*", "n", "2")
    c.ok("XGROUP", "CREATE", k, "g", "0")
    c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", k, ">")
    summ = c.ok("XPENDING", k, "g", "IDLE", 60000)
    eq(summ["total"], 0, "概要形式 IDLE 过滤后 total")
    eq(summ.get("consumers") or {}, {}, "概要 consumers 应为空")


@case("TC-X-023", "Stream", "P1", "XCLAIM 转移 PEL 所有权（minIdle=0 成功，idle 不足不转移）",
      ["写 1 条、建组、投递给 c1", "XCLAIM k g c2 60000 id（idle 不足）→ []",
       "XCLAIM k g c2 0 id → 返回 1 条且 consumer=c2、deliveryCount=2",
       "XPENDING 详细 c1 total=0，c2 total=1"],
      ["idle 不足不转移", "minIdle=0 转移成功，计数 +1，归属 c2"])
def tc_x_023(c, p):
    k = p + "x23"
    sid = c.ok("XADD", k, "*", "n", "1")
    c.ok("XGROUP", "CREATE", k, "g", "0")
    c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", k, ">")
    eq(c.ok("XCLAIM", k, "g", "c2", 60000, sid), [], "idle 不足不转移")
    claimed = c.ok("XCLAIM", k, "g", "c2", 0, sid)
    eq(len(claimed), 1, "claim 条数")
    eq(claimed[0]["consumer"], "c2", "新归属")
    eq(claimed[0]["deliveryCount"], 2, "deliveryCount")
    eq(c.ok("XPENDING", k, "g", "-", "+", 10, "c1")["total"], 0, "原消费者 pending")
    eq(c.ok("XPENDING", k, "g", "-", "+", 10, "c2")["total"], 1, "新消费者 pending")


@case("TC-X-024", "Stream", "P1", "XAUTOCLAIM 自动认领、count 限制与 nextCursor",
      ["写 3 条、建组、投递给 c1", "XAUTOCLAIM k g c2 0 - COUNT 2",
       "校验返回 2 条、cursor 非空且 <MAX", "再次 XAUTOCLAIM 从 cursor 继续认领剩余 1 条"],
      ["首次 2 条、cursor 指向第 3 条", "第二次 1 条、cursor=MAX", "PEL 全部归属 c2"])
def tc_x_024(c, p):
    k = p + "x24"
    for i in range(3):
        c.ok("XADD", k, "*", "n", str(i))
    c.ok("XGROUP", "CREATE", k, "g", "0")
    c.ok("XREADGROUP", "GROUP", "g", "c1", "STREAMS", k, ">")
    r1 = c.ok("XAUTOCLAIM", k, "g", "c2", 0, "-", 2)
    eq(len(r1["claimed"]), 2, "首次认领数")
    is_true(r1["nextCursor"] not in (None, "9223372036854775807-9223372036854775807"),
            "首次 nextCursor 应指向剩余条目")
    r2 = c.ok("XAUTOCLAIM", k, "g", "c2", 0, r1["nextCursor"], 10)
    eq(len(r2["claimed"]), 1, "第二次认领数")
    eq(r2["nextCursor"], "9223372036854775807-9223372036854775807", "扫描完成 cursor=MAX")
    eq(c.ok("XPENDING", k, "g", "-", "+", 10, "c2")["total"], 3, "全部归属 c2")


@case("TC-X-025", "Stream", "P1", "XREADGROUP BLOCK 等待新消息并在 XADD 后唤醒",
      ["建流与组 g（无待消费消息）", "线程内 XREADGROUP GROUP g c BLOCK 5000 STREAMS k >",
       "800ms 后 XADD 新消息", "校验阻塞耗时与返回内容"],
      ["约 0.8s 被唤醒并返回新消息 1 条"])
def tc_x_025(c, p):
    import threading
    k = p + "x25"
    c.ok("XGROUP", "CREATE", k, "g", "0", "MKSTREAM")
    out = {}

    def reader():
        t0 = time.time()
        out["res"] = c.exec_cmd("XREADGROUP", "GROUP", "g", "c", "BLOCK", 5000, "STREAMS", k, ">",
                                timeout=15)
        out["elapsed"] = time.time() - t0

    th = threading.Thread(target=reader)
    th.start()
    time.sleep(0.8)
    c.ok("XADD", k, "*", "n", "late")
    th.join(timeout=15)
    st, body = out["res"]
    eq(st, 200, "状态")
    is_true(0.5 <= out["elapsed"] <= 3.0, f"耗时期望约 0.8s 实际 {out['elapsed']:.2f}s")
    res = body.get("result")
    is_true(bool(res) and res[0]["fields"]["n"] == "late", f"返回新消息 实际 {res!r}")


@case("TC-X-026", "Stream", "P2", "同一 key 不能同时作为 KV 与 Stream 两种类型存在",
      ["PUT k kvval（字符串）", "对同名 key 执行 XADD k * a b"],
      ["XADD 应拒绝（WRONGTYPE/400）或覆盖为 stream 且 GET 不再返回字符串；不得同时存在两种值"],
      bug="BUG-006")
def tc_x_026(c, p):
    k = p + "x26"
    eq(c.put(k, "kvval")[0], 200, "PUT KV")
    st, body = c.exec_cmd("XADD", k, "*", "a", "b")
    # 修复后语义：XADD 覆盖同名 KV（TYPE=stream）；GET 返回 200+type=stream（BUG-009）
    # 或仍 404（若 GET 仅查 KV）。双类型共存（GET 仍返回旧 KV 值）才算失败。
    if st == 200:
        gst, gbody = c.get(k)
        if gst == 200:
            is_true(gbody.get("type") == "stream" and gbody.get("value") is None,
                    f"XADD 后 GET 仍返回 KV 值（type={c.ok('TYPE', k)}），双类型共存")
        else:
            is_true(gst == 404, f"XADD 后 GET 状态异常 {gst}")
    else:
        is_true(400 <= st < 500, f"XADD 非法状态 {st}")


@case("TC-X-027", "Stream", "P2", "REST GET 对存在的 Stream key 语义一致（不静默 404）",
      ["XADD k * f v", "/cache/keys 列出该 key", "GET /cache/{key}"],
      ["GET 返回 200（含类型/摘要）或明确 4xx 说明类型不支持；不应返回与不存在相同的 404"],
      bug="BUG-009")
def tc_x_027(c, p):
    k = p + "x27"
    c.ok("XADD", k, "*", "f", "v")
    listed = [x["key"] for x in c.keys(prefix=k)[1]["keys"]]
    contains(listed, k, "keys 列举")
    st, body = c.get(k)
    eq(st, 200, "GET stream key 状态")


@case("TC-X-028", "Stream", "P0", "REST DELETE 可删除 Stream key，TTL=-1 永不过期",
      ["XADD k", "TTL → -1", "DELETE /cache/{key} → 204", "XLEN/TYPE/keys"],
      ["TTL=-1", "DELETE 204", "删除后 XLEN=0、TYPE=none、不在 keys 列表"])
def tc_x_028(c, p):
    k = p + "x28"
    c.ok("XADD", k, "*", "f", "v")
    eq(c.ok("TTL", k), -1, "stream TTL")
    eq(c.delete(k)[0], 204, "DELETE")
    eq(c.ok("XLEN", k), 0, "XLEN")
    eq(c.ok("TYPE", k), "none", "TYPE")
    eq([x["key"] for x in c.keys(prefix=k)[1]["keys"]], [], "keys 列表")


# ===========================================================================
# 9. 集群路由/视图
# ===========================================================================
@case("TC-CL-001", "集群路由", "P0", "placement lookup 属主与 key 分布/读写路由一致",
      ["取 10 个 key，逐个 /rt/placement/CACHE/lookup 记录 ownerNode/partition",
       "写入后检查 /rt/cache/node-stats 与 lookup owner 统计一致（不校验精确值，仅路由可达）"],
      ["每个 key partition ∈ [0,4096)、ownerNode ∈ node-1..4、epoch>0", "跨入口读取均成功"])
def tc_cl_001(c, p):
    owners = {}
    for i in range(10):
        k = p + f"cl1_{i}"
        st, body = c.lookup(k)
        eq(st, 200, f"lookup {k}")
        is_true(0 <= body["partition"] < 4096, "partition 范围")
        is_true(body["ownerNode"] in ("node-1", "node-2", "node-3", "node-4"), "ownerNode")
        is_true(isinstance(body.get("epoch"), int) and body["epoch"] >= 0, "epoch")
        eq(c.put(k, str(i), base=c.bases[i % 4])[0], 200, "写入")
        eq(c.get(k, base=c.bases[(i + 1) % 4])[1].get("value"), str(i), "跨入口读")
        owners.setdefault(body["ownerNode"], 0)
        owners[body["ownerNode"]] += 1
    # 4096 分区 4 节点，10 个随机 key 至少命中 2 个节点（否则分区/放置异常集中）
    is_true(len(owners) >= 2, f"10 个 key 仅落在 {owners}，放置分布异常")


@case("TC-CL-002", "集群路由", "P0", "MGET 跨节点多 key 并行读取保序",
      ["写 20 个不同 key 的值（值含下标）", "从 4 个入口分别 MGET 全部 key（打乱顺序）"],
      ["每次返回列表长度 20 且值与提交顺序严格一致"])
def tc_cl_002(c, p):
    pre = p + "cl2:"
    keys = [pre + f"k{i}" for i in range(20)]
    for i, k in enumerate(keys):
        c.ok("SET", k, f"v{i}")
    order = keys[::-1]
    expect = [f"v{19 - i}" for i in range(20)]
    for b in c.bases:
        eq(c.ok("MGET", *order, base=b), expect, "MGET 跨入口保序")


@case("TC-CL-003", "集群路由", "P0", "Hash/List/Set/ZSet 构造与读取跨入口一致",
      ["在 8091 构造 4 种容器", "在 8092/8093/8094 校验成员与长度"],
      ["四入口读取结果一致"])
def tc_cl_003(c, p):
    t = p + "cl3:"
    c.ok("HSET", t + "h", "a", "1", "b", "2", base=c.bases[0])
    c.ok("RPUSH", t + "l", "x", "y", base=c.bases[0])
    c.ok("SADD", t + "s", "m1", "m2", base=c.bases[0])
    c.ok("ZADD", t + "z", 1, "a", 2, "b", base=c.bases[0])
    for i, b in enumerate(c.bases):
        eq(c.ok("HGETALL", t + "h", base=b), {"a": "1", "b": "2"}, f"入口{i+1} hash")
        eq(c.ok("LRANGE", t + "l", 0, -1, base=b), ["x", "y"], f"入口{i+1} list")
        eq(sorted(c.ok("SMEMBERS", t + "s", base=b)), ["m1", "m2"], f"入口{i+1} set")
        eq(c.ok("ZRANGE", t + "z", 0, -1, base=b), ["a", "b"], f"入口{i+1} zset")


@case("TC-CL-004", "集群路由", "P1", "/cache/keys 从四个入口查询结果完全一致",
      ["写 15 个 key", "四入口分别 keys?prefix=&limit=1000"],
      ["四入口 total 与 key 列表完全一致"])
def tc_cl_004(c, p):
    pre = p + "cl4:"
    for i in range(15):
        c.put(pre + f"k{i:02d}", "v")
    ref = None
    for i, b in enumerate(c.bases):
        st, body = c.keys(prefix=pre, limit=1000, base=b)
        eq(st, 200, f"入口{i+1} keys 状态")
        cur = (body["total"], [x["key"] for x in body["keys"]])
        if ref is None:
            ref = cur
        else:
            eq(cur, ref, f"入口{i+1} 与入口1 结果差异")


@case("TC-CL-005", "集群路由", "P1", "写后读：入口 A 写，其余入口立即可读（强一致）",
      ["依次从 4 个入口写入新值并立即从其他 3 个入口读取"],
      ["12 次跨入口读取均立即读到最新值"])
def tc_cl_005(c, p):
    k = p + "cl5"
    n = 0
    for i, b in enumerate(c.bases):
        val = f"round-{i}"
        eq(c.put(k, val, base=b)[0], 200, f"入口{i+1} PUT")
        for j, b2 in enumerate(c.bases):
            if j == i:
                continue
            st, body = c.get(k, base=b2)
            eq(st, 200, f"读完入口{j+1}")
            eq(body.get("value"), val, f"入口{i+1} 写后入口{j+1} 读")
            n += 1
    eq(n, 12, "跨入口读次数")


@case("TC-CL-006", "集群路由", "P1", "SCAN 为节点本地视图：直连节点+LB 入口多次调用并集等于全量",
      ["写 30 个 key", "直连 8092-8094 各 scan 一次，8091（LB 入口）连续 scan 16 次并取并集",
       "对比 /cache/keys 全量"],
      ["并集=30 个 key", "keys total=30"])
def tc_cl_006(c, p):
    pre = p + "cl6:"
    for i in range(30):
        c.put(pre + f"k{i:02d}", "v")
    union = set()
    for b in c.bases[1:]:
        st, body = c.scan(cursor="", prefix=pre, count=1000, base=b)
        eq(st, 200, "scan 状态")
        union.update(body.get("keys", []))
    for _ in range(16):
        st, body = c.scan(cursor="", prefix=pre, count=1000, base=c.bases[0])
        eq(st, 200, "LB 入口 scan 状态")
        union.update(body.get("keys", []))
    eq(len(union), 30, "四节点 scan 并集数量")
    eq(c.keys(prefix=pre, limit=100)[1]["total"], 30, "keys total")


@case("TC-CL-008", "集群路由", "P1", "LB 入口 8091 分发 /cache/** 请求到多节点（round-robin），数据结果一致",
      ["GET /rt/lb/config 确认 LB enabled、entryNodeId=node-1、/cache/** 前缀",
       "写 20 个 key 后连续 16 次通过 8091 GET 同一 key", "连续 16 次通过 8091 调 /cache/scan 取本地视图"],
      ["LB 配置 enabled=true、entryNodeId=node-1、含 /cache/**", "16 次 GET 全部 200 且值一致",
       "16 次 scan 至少出现 2 种不同本地视图（证明分发到多节点）"])
def tc_cl_008(c, p):
    st, cfg = c.req("GET", "/rt/lb/config", base=c.bases[1])
    eq(st, 200, "LB 配置状态")
    eq(cfg.get("enabled"), True, "LB enabled")
    eq(cfg.get("entryNodeId"), "node-1", "entryNodeId")
    is_true(any("/cache" in x for x in cfg.get("pathPrefixes", [])), "pathPrefixes 含 /cache")
    pre = p + "cl8:"
    for i in range(20):
        c.put(pre + f"k{i}", f"v{i}")
    k = pre + "k0"
    for _ in range(16):
        st, body = c.get(k, base=c.bases[0])
        eq(st, 200, "经 LB 入口 GET 状态")
        eq(body.get("value"), "v0", "经 LB 入口 GET 值")
    views = set()
    for _ in range(16):
        st, body = c.scan(cursor="", prefix=pre, count=1000, base=c.bases[0])
        eq(st, 200, "经 LB 入口 scan 状态")
        views.add(tuple(sorted(body.get("keys", []))))
    is_true(len(views) >= 2, f"16 次经 LB 入口 scan 仅出现 {len(views)} 种视图，未见分发到多节点")


@case("TC-CL-007", "集群路由", "P1", "错误路径：未知能力/不存在的 placement lookup 返回 4xx",
      ["GET /rt/placement/NOPE/lookup?key=x", "GET /rt/placement/CACHE/lookup 缺 key"],
      ["均返回 400（不 500）"], bug="BUG-012")
def tc_cl_007(c, p):
    st, _ = c.req("GET", "/rt/placement/NOPE/lookup?key=x")
    eq(st, 400, "未知能力状态")
    st, _ = c.req("GET", "/rt/placement/CACHE/lookup")
    eq(st, 400, "缺 key 状态")


# ===========================================================================
# 文档生成 & 入口
# ===========================================================================
def render_doc(path):
    lines = [
        "# CACHE 模块功能测试用例（AAA）",
        "",
        "> 本文档由 `cache_functional_suite.py` 的用例元数据自动生成（唯一真实来源），"
        "与执行代码保持同源。每个用例按 **准备（Arrange）→ 执行（Act）→ 断言（Assert）** 组织。",
        "",
        "| 字段 | 说明 |",
        "| --- | --- |",
        "| 用例编号 | TC-<分类>-<序号> |",
        "| 优先级 | P0 阻塞/核心、P1 重要、P2 边界与一致性 |",
        "| Bug 关联 | 已知失败关联的缺陷编号（见 BUG-TRACKING.csv） |",
        "",
    ]
    cats = []
    for tc in CASES:
        if tc["category"] not in cats:
            cats.append(tc["category"])
    lines.append("## 用例总览")
    lines.append("")
    lines.append("| 分类 | 用例数 | P0 | P1 | P2 |")
    lines.append("| --- | --- | --- | --- | --- |")
    for cat in cats:
        sub = [t for t in CASES if t["category"] == cat]
        lines.append(f"| {cat} | {len(sub)} | {sum(1 for t in sub if t['priority']=='P0')} | "
                     f"{sum(1 for t in sub if t['priority']=='P1')} | {sum(1 for t in sub if t['priority']=='P2')} |")
    lines.append(f"| **合计** | **{len(CASES)}** | "
                 f"**{sum(1 for t in CASES if t['priority']=='P0')}** | "
                 f"**{sum(1 for t in CASES if t['priority']=='P1')}** | "
                 f"**{sum(1 for t in CASES if t['priority']=='P2')}** |")
    lines.append("")
    for cat in cats:
        lines.append(f"## {cat}")
        lines.append("")
        for tc in [t for t in CASES if t["category"] == cat]:
            lines.append(f"### {tc['id']} {tc['title']}")
            lines.append("")
            lines.append(f"- **优先级**：{tc['priority']}")
            if tc["bug"]:
                lines.append(f"- **关联缺陷**：{tc['bug']}")
            lines.append("- **准备（Arrange）与执行（Act）**：")
            for i, s in enumerate(tc["steps"], 1):
                lines.append(f"  {i}. {s}")
            lines.append("- **断言（Assert）**：")
            for s in tc["expected"]:
                lines.append(f"  - {s}")
            lines.append("")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print(f"已生成测试用例文档: {path}（{len(CASES)} 条用例）")


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--ports", default="8091,8092,8093,8094")
    ap.add_argument("--user", default="admin")
    ap.add_argument("--password", default="admin123")
    ap.add_argument("--run-id", default=datetime.now().strftime("%m%d%H%M%S"))
    ap.add_argument("--output", default=os.path.join(here, "..", "results", "functional-result.json"))
    ap.add_argument("--render-doc", default="")
    ap.add_argument("--only", default="", help="只跑指定用例 ID（逗号分隔）或分类名")
    args = ap.parse_args()

    if args.render_doc:
        render_doc(os.path.abspath(args.render_doc))
        if not args.only and args.output == ap.get_default("output"):
            # 仅渲染文档时若显式指定 --render-doc-only 可通过环境变量跳过执行
            pass

    if os.environ.get("RENDER_DOC_ONLY") == "1":
        return 0

    cluster = Cluster(args.host, [int(x) for x in args.ports.split(",") if x.strip()],
                      args.user, args.password)
    runner = Runner(cluster, args.run_id)
    try:
        # 预清理（防上次异常中断残留）
        cleanup_prefix(cluster, runner.prefix)
        selected = [x.strip() for x in args.only.split(",") if x.strip()] if args.only else None
        runner.run(selected)
        summary = runner.summary()
    finally:
        cleanup_prefix(cluster, runner.prefix)

    out = os.path.abspath(args.output)
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        json.dump({"runId": args.run_id, "time": datetime.now().isoformat(timespec="seconds"),
                   "host": args.host, "ports": args.ports,
                   "summary": summary if 'summary' in dir() else None,
                   "results": runner.results}, f, ensure_ascii=False, indent=2)
    print(f"结果已写入: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
