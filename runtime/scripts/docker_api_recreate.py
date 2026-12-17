"""通过 Docker HTTP API 用新镜像重建 4 节点容器（保留原有 Config/Env/挂载/端口）。

用法：python scripts/docker_api_recreate.py
前提：Docker Engine 暴露在 127.0.0.1:2375，镜像 ww-runtime:latest 已更新。
"""
import json
import sys
import urllib.request

BASE = "http://127.0.0.1:2375/v1.44"
NAMES = ["ww-rt-node1", "ww-rt-node2", "ww-rt-node3", "ww-rt-node4"]

# inspect 返回、但 create 不接受或会导致语义变化的字段
DROP_HOSTCFG = {"ContainerIDFile", "AutoRemove", "ConsoleSize", "Annotations"}
DROP_CONFIG = {"Hostname", "Domainname", "Image", "Labels"}


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method)
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            raw = r.read().decode()
            return r.status, (json.loads(raw) if raw.strip() else {})
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def main():
    for name in NAMES:
        code, info = call("GET", f"/containers/{name}/json")
        if code != 200:
            print(f"[skip] {name}: inspect {code} {info}")
            continue
        cfg = {k: v for k, v in info["Config"].items() if k not in DROP_CONFIG}
        cfg["Image"] = "ww-runtime:latest"
        host = {k: v for k, v in info["HostConfig"].items() if k not in DROP_HOSTCFG}

        code, msg = call("DELETE", f"/containers/{name}?force=1&v=0")
        print(f"[rm] {name} -> {code} {msg if code >= 400 else ''}")

        # create 接口要求 Config 字段平铺在 body 顶层，HostConfig 作为子对象
        body = dict(cfg)
        body["HostConfig"] = host
        code, res = call("POST", f"/containers/create?name={name}", body)
        if code not in (200, 201):
            print(f"[FAIL] create {name}: {code} {res}")
            sys.exit(1)
        cid = res["Id"]

        code, msg = call("POST", f"/containers/{cid}/start")
        print(f"[start] {name} ({cid[:12]}) -> {code} {msg if code >= 400 else 'ok'}")


if __name__ == "__main__":
    main()
