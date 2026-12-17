# -*- coding: utf-8 -*-
"""CACHE 拒绝策略并发探针（替代 JMeter 的轻量等效验证）。

目的：BUG-013 阶段一把 gRPC 线程池队列从 LinkedBlockingQueue(1024) 改为
SynchronousQueue 后，线程数达到 maxPoolSize(64) 且无空闲线程时任务会被直接拒绝。
本探针用高并发把属主节点的 gRPC 线程池打满，验证：
  1. 拒绝不会以 5xx 泄漏到 REST 调用方（跨节点命令被拒绝时应快速失败但语义可控）；
  2. 控制面 /rt/health 全程 UP，不被数据面挤死；
  3. 无连接超时/挂起。

用法：
  python cache_reject_probe.py --threads 256 --seconds 45
  python cache_reject_probe.py --threads 64,128,256 --seconds 30   # 阶梯压测
"""
from __future__ import annotations

import argparse
import http.client
import json
import random
import threading
import time
import uuid

ENTRIES = ["127.0.0.1:8091", "127.0.0.1:8092", "127.0.0.1:8093", "127.0.0.1:8094"]


class Client:
    """每线程持有 4 条长连接（keep-alive），避免 TCP 建连开销扭曲并发度。"""

    def __init__(self, token):
        self.token = token
        self.conns = {e: http.client.HTTPConnection(e.split(":")[0], int(e.split(":")[1]), timeout=10)
                      for e in ENTRIES}

    def request(self, entry, method, path, body=None, timeout=10):
        conn = self.conns[entry]
        headers = {"Authorization": "Bearer " + self.token, "Content-Type": "application/json"}
        # str 直接作为原始 body 发送（PUT /cache/{key} 的 value），其余对象按 JSON 序列化
        payload = body if isinstance(body, str) else (json.dumps(body) if body is not None else None)
        try:
            conn.request(method, path, body=payload, headers=headers)
            r = conn.getresponse()
            raw = r.read()
            return r.status, raw
        except (http.client.HTTPException, OSError):
            # 连接已坏：重建一条，避免后续请求全部误判
            try:
                conn.close()
            except Exception:
                pass
            self.conns[entry] = http.client.HTTPConnection(
                entry.split(":")[0], int(entry.split(":")[1]), timeout=timeout)
            raise


def login(entry, user, password):
    host, port = entry.split(":")
    for _ in range(5):
        try:
            c = http.client.HTTPConnection(host, int(port), timeout=10)
            c.request("POST", "/api/auth/login",
                      body=json.dumps({"username": user, "password": password}),
                      headers={"Content-Type": "application/json"})
            r = c.getresponse()
            body = json.loads(r.read())
            if r.status == 200 and "token" in body:
                return body["token"]
        except Exception:
            pass
        time.sleep(1)
    raise RuntimeError("login failed")


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.total = 0
        self.by_status = {}
        self.errors = {}          # 异常类型 -> 次数
        self.lat = []
        self.stop = False

    def add(self, status, ms, err=None):
        with self.lock:
            self.total += 1
            if err:
                self.errors[err] = self.errors.get(err, 0) + 1
            else:
                self.by_status[status] = self.by_status.get(status, 0) + 1
                self.lat.append(ms)

    def snapshot(self):
        with self.lock:
            lat = sorted(self.lat)
            n = len(lat)

            def p(q):
                return round(lat[min(n - 1, int(n * q))] if n else 0.0, 1)
            return {"total": self.total, "byStatus": dict(sorted(self.by_status.items())),
                    "errors": dict(self.errors),
                    "p50Ms": p(0.50), "p95Ms": p(0.95), "p99Ms": p(0.99),
                    "maxMs": round(lat[-1], 1) if n else 0.0}


def run_load(stats, token, keys, stream_key, threads, seconds, read_ratio=0.8):
    """每个线程：读本地/远程 key（单 key GET 与跨节点 MGET 混合），持续 seconds 秒。"""
    deadline = time.time() + seconds

    def worker(idx):
        c = Client(token)
        rnd = random.Random(idx)
        while time.time() < deadline:
            entry = rnd.choice(ENTRIES)
            t0 = time.time()
            try:
                if rnd.random() < read_ratio:
                    # 单 key GET：约 3/4 概率路由到远端属主（走 gRPC）
                    st, _ = c.request(entry, "GET", "/cache/" + rnd.choice(keys))
                else:
                    # 跨节点 fan-out MGET：一次请求占用多个属主的 gRPC 线程
                    body = {"command": "MGET", "args": rnd.sample(keys, 8)}
                    st, _ = c.request(entry, "POST", "/cache/exec", body)
                stats.add(st, (time.time() - t0) * 1000)
            except Exception as e:  # noqa: BLE001
                stats.add(None, 0, type(e).__name__)
            time.sleep(0.001)

    ts = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(threads)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()


def health_watch(stats, seconds, result):
    host, port = ENTRIES[0].split(":")
    end = time.time() + seconds
    down = 0
    samples = 0
    while time.time() < end:
        samples += 1
        try:
            c = http.client.HTTPConnection(host, int(port), timeout=5)
            c.request("GET", "/rt/health")
            r = c.getresponse()
            if b'"UP"' not in r.read():
                down += 1
        except Exception:
            down += 1
        time.sleep(0.5)
    result.update({"healthSamples": samples, "healthDown": down})


def seed(token, keys, stream_key):
    c = Client(token)
    for k in keys:
        # PUT /cache/{key}：body 为原始值，ttl 走 query（不是 JSON 包装）
        c.request(ENTRIES[0], "PUT", f"/cache/{k}?ttl=600000", "v-" + k[-6:])
    c.request(ENTRIES[0], "POST", "/cache/exec",
              {"command": "XADD", "args": [stream_key, "*", "f", "v"]})


def cleanup(token, keys, stream_key):
    c = Client(token)
    for k in keys + [stream_key]:
        try:
            c.request(ENTRIES[0], "DELETE", "/cache/" + k)
        except Exception:
            pass


def one_round(token, threads, seconds, prefix):
    keys = [f"{prefix}:k{i:03d}" for i in range(60)]
    stream_key = f"{prefix}:st"
    seed(token, keys, stream_key)
    stats = Stats()
    health = {}
    hw = threading.Thread(target=health_watch, args=(stats, seconds, health), daemon=True)
    hw.start()
    t0 = time.time()
    run_load(stats, token, keys, stream_key, threads, seconds)
    dur = time.time() - t0
    hw.join(timeout=10)
    snap = stats.snapshot()
    cleanup(token, keys, stream_key)
    snap.update({"threads": threads, "seconds": round(dur, 1),
                 "qps": round(snap["total"] / dur, 1), **health})
    fivexx = sum(v for k, v in snap["byStatus"].items() if k and int(k) >= 500)
    snap["serverError"] = fivexx
    snap["connErrors"] = sum(snap["errors"].values())
    snap["verdict"] = "PASS" if fivexx == 0 and snap["connErrors"] == 0 and snap["healthDown"] == 0 else "FAIL"
    return snap


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--threads", default="64,128,256", help="并发阶梯，逗号分隔")
    ap.add_argument("--seconds", type=int, default=30, help="每档持续秒数")
    ap.add_argument("--user", default="admin")
    ap.add_argument("--password", default="admin123")
    ap.add_argument("--output", default=None)
    args = ap.parse_args()

    token = login(ENTRIES[0], args.user, args.password)
    prefix = "qa:rej:" + uuid.uuid4().hex[:8]
    results = []
    print(f"拒绝策略并发探针 prefix={prefix} 档位={args.threads} 每档={args.seconds}s")
    for i, step in enumerate(args.threads.split(","), 1):
        snap = one_round(token, int(step), args.seconds, prefix)
        results.append(snap)
        print(f"[{i}] threads={snap['threads']:>4} total={snap['total']:>6} qps={snap['qps']:>7} "
              f"2xx={snap['byStatus'].get(200, 0):>6} 5xx={snap['serverError']:>3} "
              f"connErr={snap['connErrors']:>3} healthDown={snap['healthDown']} "
              f"p95={snap['p95Ms']}ms p99={snap['p99Ms']}ms -> {snap['verdict']}")
        if snap["byStatus"]:
            print(f"      status分布={snap['byStatus']} errors={snap['errors']}")
        time.sleep(3)

    print("=" * 78)
    ok = all(r["verdict"] == "PASS" for r in results)
    print("总判定:", "PASS（无线程池拒绝泄漏为 5xx，控制面全程可用）" if ok else "FAIL")
    if args.output:
        with open(args.output, "w", encoding="utf-8") as f:
            json.dump({"prefix": prefix, "results": results}, f, ensure_ascii=False, indent=2)
        print("结果已写入:", args.output)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
