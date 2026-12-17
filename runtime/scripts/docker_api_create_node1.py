"""以 ww-rt-node2 为模板重建 ww-rt-node1（容器已被删除，配置按 docker-compose.yml 推导）。"""
import json
import urllib.request

BASE = "http://127.0.0.1:2375/v1.44"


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


code, tpl = call("GET", "/containers/ww-rt-node2/json")
assert code == 200, (code, tpl)

DROP = {"ContainerIDFile", "AutoRemove", "ConsoleSize", "Annotations"}
cfg = {k: v for k, v in tpl["Config"].items()
       if k not in {"Hostname", "Domainname", "Image", "Labels", "Env"}}
cfg["Image"] = "ww-runtime:latest"

env = []
for kv in tpl["Config"]["Env"]:
    k, v = kv.split("=", 1)
    if k == "RUNTIME_NODE_ID":
        v = "node-1"
    elif k == "RUNTIME_NODE_GRPC_PORT":
        v = "9101"
    elif k == "SERVER_PORT":
        v = "8091"
    env.append(f"{k}={v}")
cfg["Env"] = env

host = {k: v for k, v in tpl["HostConfig"].items() if k not in DROP}
host["PortBindings"] = {"8091/tcp": [{"HostIp": "", "HostPort": "8091"}],
                        "9101/tcp": [{"HostIp": "", "HostPort": "9101"}]}
host["Binds"] = ["ww-runtime_ww-storage-node1:/app/data/storage:rw",
                 "ww-runtime_ww-cache-node1:/app/data/cache:rw"]
host["Links"] = None

body = dict(cfg)
body["HostConfig"] = host
code, res = call("POST", "/containers/create?name=ww-rt-node1", body)
print("create:", code, res if code >= 300 else res["Id"][:12])
if code in (200, 201):
    print("start:", *call("POST", f"/containers/{res['Id']}/start")[:1])
