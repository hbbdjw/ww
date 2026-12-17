#!/usr/bin/env python3
"""CACHE key 数上限修复 —— 三台 VMware VM 集群验收脚本（仅标准库，无第三方依赖）。

验证目标（关键是第 1 条必须打到「单节点」）：
  1. VM_CACHE_MAX_SIZE=0（不做 key 数淘汰）时，**单个节点** key 数可越过旧的 100000 上限；
  2. 三台节点的 /cache/stats 都显示 maxSizeEnabled=false，写入期间 lruEvictions 不增长；
  3. 写入的 key 全部可读，不出现「写成功但被静默淘汰」。

写入策略：按 Partitioner 算法（MD5 前 8 字节 % partitionCount）本地预计算分区，
把同分区 key 合并成一次 MSET（/cache/exec 要求 MSET 同分区，否则 CROSSSLOT）。
这样 20 万 key 只需 ~4096 次请求，且能真实压到三台节点。

用法：
  python verify_cache_capacity.py --count 200000
  python verify_cache_capacity.py --count 200000 --cleanup   # 验收后按前缀删除

默认入口 192.168.137.50:8091（node-1），由 CacheGateway 按 placement 转发到 51/52。
"""

import argparse
import hashlib
import json
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

DEFAULT_ENTRY = "http://192.168.137.50:8091"
PARTITION_COUNT = 4096
ADMIN_USER = "admin"
ADMIN_PASSWORD = "admin123"

_token_lock = threading.Lock()
_token = {"value": None}


def http(method, url, body=None, token=None, timeout=30, content_type="application/json"):
    headers = {}
    data = None
    if token:
        headers["Authorization"] = "Bearer " + token
    if body is not None:
        data = body.encode("utf-8") if isinstance(body, str) else body
        headers["Content-Type"] = content_type
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read().decode("utf-8")


def login(entry):
    payload = json.dumps({"username": ADMIN_USER, "password": ADMIN_PASSWORD}).encode("utf-8")
    req = urllib.request.Request(entry + "/api/auth/login", data=payload,
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=15) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    token = body.get("token")
    if not token:
        raise RuntimeError("登录未返回 token: " + str(body)[:300])
    return token


def get_token(entry, force_refresh=False):
    with _token_lock:
        if force_refresh or not _token["value"]:
            _token["value"] = login(entry)
        return _token["value"]


def request_json(entry, method, path, body=None, timeout=30):
    last = None
    for attempt in range(3):
        tk = get_token(entry, force_refresh=(attempt > 0))
        try:
            status, raw = http(method, entry + path, body=body, token=tk, timeout=timeout)
            if status in (200, 204):
                return json.loads(raw) if raw else {}
            last = RuntimeError("HTTP %s: %s" % (status, raw[:200]))
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 401:
                continue
        except Exception as e:  # noqa: BLE001 - 验收脚本需容忍网络抖动
            last = e
        time.sleep(0.3 * (attempt + 1))
    raise RuntimeError("%s %s 失败: %s" % (method, path, last))


def total_keys(entry, prefix):
    path = "/cache/keys?limit=1&prefix=" + urllib.parse.quote(prefix or "")
    return int(request_json(entry, "GET", path)["total"])


def node_rows(entry):
    body = request_json(entry, "GET", "/cache/stats")
    rows = []
    for node in body.get("nodes", []):
        s = node.get("stats") or {}
        if isinstance(s, dict) and s.get("started") is not False:
            rows.append((node.get("nodeId", "?"), s))
    return rows


def partition_of(key):
    """与 com.ww.runtime.placement.Partitioner 完全一致：MD5 前 8 字节大端 long，清符号位后取模。"""
    digest = hashlib.md5(key.encode("utf-8")).digest()
    h = int.from_bytes(digest[:8], "big") & 0x7FFFFFFFFFFFFFFF
    return h % PARTITION_COUNT


def mset_group(entry, pairs):
    args = []
    for key, value in pairs:
        args.extend([key, value])
    last = None
    for attempt in range(3):
        tk = get_token(entry, force_refresh=(attempt > 0))
        try:
            status, raw = http("POST", entry + "/cache/exec",
                              body=json.dumps({"command": "MSET", "args": args}),
                              token=tk, timeout=60)
            if status == 200 and json.loads(raw).get("ok") is True:
                return len(pairs), None
            last = RuntimeError("HTTP %s: %s" % (status, raw[:200]))
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 401:
                continue
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(0.3 * (attempt + 1))
    return 0, str(last)


def main():
    ap = argparse.ArgumentParser(description="CACHE 容量上限三 VM 验收")
    ap.add_argument("--entry", default=DEFAULT_ENTRY)
    ap.add_argument("--count", type=int, default=200_000,
                    help="写入 key 数；需足够大以让最大节点越过 100000（默认 20 万）")
    ap.add_argument("--workers", type=int, default=32)
    ap.add_argument("--prefix", default="capfix" + time.strftime("%m%d%H%M%S") + "_")
    ap.add_argument("--cleanup", action="store_true", help="验收后按前缀删除写入的 key")
    args = ap.parse_args()

    entry = args.entry.rstrip("/")
    prefix = args.prefix
    print("[INFO] 入口: %s  写入数: %d  并发: %d  前缀: %s" %
          (entry, args.count, args.workers, prefix), flush=True)

    baseline_all = total_keys(entry, "")
    before = node_rows(entry)
    print("[INFO] 起始集群 key 总数(全部前缀): %d" % baseline_all, flush=True)
    print("[INFO] 写入前节点状态:")
    for node_id, s in before:
        print("       %-8s keys=%-8s maxSize=%-8s enabled=%-6s lruEvictions=%s" %
              (node_id, s.get("keys"), s.get("maxSize"),
               s.get("maxSizeEnabled"), s.get("lruEvictions")), flush=True)
    evict_before = sum(int(s.get("lruEvictions") or 0) for _, s in before)

    # 本地按分区分组，保证每条 MSET 的 key 落在同一分区（服务端 CROSSSLOT 校验）
    print("[INFO] 计算 %d 个 key 的分区并分组 ..." % args.count, flush=True)
    groups = {}
    for i in range(args.count):
        key = "%s%07d" % (prefix, i)
        groups.setdefault(partition_of(key), []).append((key, "v%d" % i))
    print("[INFO] 分组完成：%d 个分区 / %d 个 key" %
          (len(groups), sum(len(v) for v in groups.values())), flush=True)

    written = 0
    failures = []
    started = time.time()
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(mset_group, entry, pairs): part
                   for part, pairs in groups.items()}
        done = 0
        for fut in as_completed(futures):
            n, err = fut.result()
            written += n
            done += 1
            if err and len(failures) < 10:
                failures.append("partition=%s %s" % (futures[fut], err))
            if done % 1000 == 0:
                print("[INFO] MSET 完成 %d/%d 组，写入 key %d，耗时 %.1fs" %
                      (done, len(futures), written, time.time() - started), flush=True)

    elapsed = time.time() - started
    print("[INFO] 写入完成：%d/%d key，失败 %d，耗时 %.1fs" %
          (written, args.count, args.count - written, elapsed), flush=True)
    for err in failures:
        print("[WARN] 失败样本: %s" % err, flush=True)

    final_prefix = total_keys(entry, prefix)
    final_all = total_keys(entry, "")
    after = node_rows(entry)
    print("[INFO] 验收结果（写入后）:")
    print("       本前缀 key 数 = %d / 期望 %d；集群全量 key 数 = %d (起始 %d)" %
          (final_prefix, args.count, final_all, baseline_all), flush=True)
    max_node_keys = 0
    for node_id, s in after:
        keys = int(s.get("keys") or 0)
        max_node_keys = max(max_node_keys, keys)
        print("       %-8s keys=%-8s maxSize=%-8s enabled=%-6s lruEvictions=%s" %
              (node_id, keys, s.get("maxSize"),
               s.get("maxSizeEnabled"), s.get("lruEvictions")), flush=True)
    print("       单节点最大 key 数 = %d（旧实现上限 100000）" % max_node_keys, flush=True)
    evict_after = sum(int(s.get("lruEvictions") or 0) for _, s in after)

    # 抽样回读：确认写入的 key 真实可读，而不是「写成功却被静默淘汰」
    sample = [0, args.count // 2, args.count - 1]
    read_ok = 0
    for i in sample:
        key = "%s%07d" % (prefix, i)
        try:
            body = request_json(entry, "GET", "/cache/" + urllib.parse.quote(key))
            if body.get("value") == "v%d" % i:
                read_ok += 1
        except Exception as e:  # noqa: BLE001
            print("[WARN] 回读 %s 失败: %s" % (key, e), flush=True)

    checks = {
        "MSET 全部成功": written == args.count,
        "前缀 key 数等于写入数（零淘汰）": final_prefix == args.count,
        "单节点 key 数突破旧上限 100000": max_node_keys > 100_000,
        "三节点 maxSizeEnabled=false": len(after) == 3 and
                                        all(s.get("maxSizeEnabled") is False for _, s in after),
        "写入期间无 LRU 驱逐": evict_after == evict_before,
        "抽样回读一致": read_ok == len(sample),
    }
    print("[INFO] 判定:", flush=True)
    for name, passed in checks.items():
        print("       %s  %s" % ("PASS" if passed else "FAIL", name), flush=True)

    if args.cleanup:
        print("[INFO] 按前缀清理 %d 个 key ..." % final_prefix, flush=True)
        try:
            result = request_json(entry, "DELETE",
                                   "/cache/keys?prefix=" + urllib.parse.quote(prefix), timeout=600)
            print("[INFO] 清理结果: %s" % json.dumps(result, ensure_ascii=False), flush=True)
        except Exception as e:  # noqa: BLE001
            print("[WARN] 清理失败（可稍后手工执行 DELETE /cache/keys?prefix=%s）: %s" %
                  (prefix, e), flush=True)

    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
