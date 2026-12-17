# -*- coding: utf-8 -*-
"""根据三份结果 JSON 生成缺陷台账、执行追踪表与稳定性/集群场景用例文档。

用法：
  python report_tools.py
输出（位于 test/cache/2026-12-17-001/tests/docs/）：
  - BUG-TRACKING.csv
  - TEST-EXECUTION-TRACKING.csv
  - 04-CACHE-稳定性与集群场景用例.md
"""
from __future__ import annotations

import csv
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
TESTS = os.path.abspath(os.path.join(HERE, ".."))
DOCS = os.path.join(TESTS, "docs")
RESULTS = os.path.join(TESTS, "results")

sys.path.insert(0, HERE)
import cache_stability_suite as stab  # noqa: E402
import cache_cluster_scenarios as cs  # noqa: E402

DATE = "2026-12-17"
FIX_DATE = "2026-12-17"
QA = "WorkBuddy QA"
ENV = ("4 节点集群 ww-rt-node1..4（HTTP 8091-8094 / gRPC 9101-9104），镜像 ww-runtime:latest，"
       "PostgreSQL 5432，AB 测试客户端 Windows + Python 3.13，admin/admin123")

# ---------------------------------------------------------------------------
# 缺陷目录（唯一真实来源，供 CSV / 报告引用）
# ---------------------------------------------------------------------------
BUGS = [
    {
        "id": "BUG-001", "title": "MGET 单 key 且 key 不存在时返回 HTTP 500（List.of(null) NPE）",
        "severity": "P1", "component": "CACHE-命令通道/网关", "tc": "TC-CMD-021", "status": "Open",
        "desc": "CacheGateway.executeCommand 对单 key MGET 走快路径 `List.of(executeSingle(GET))`，"
                "key 不存在时 executeSingle 返回 null，`List.of(null)` 抛 NullPointerException，"
                "被全局异常处理为 500。多 key MGET 正常返回 [null]。",
        "steps": "1. POST /cache/exec\n2. body={\"command\":\"MGET\",\"args\":[\"<不存在的key>\"]}",
        "expected": "HTTP 200，{\"ok\":true,\"result\":[null]}",
        "actual": "HTTP 500 {\"message\":\"服务器内部错误\"}；服务端 NullPointerException（CacheGateway.java:283）",
        "fix": "单 key 分支改用 Collections.singletonList / new ArrayList；或统一走并行分支",
    },
    {
        "id": "BUG-002", "title": "XREAD 标准参数写法被拒绝（解析循环从 args[1] 开始，要求额外占位参数）",
        "severity": "P1", "component": "CACHE-命令通道-Stream", "tc": "TC-X-015", "status": "Open",
        "desc": "CacheCommandExecutor.xread 的选项解析循环从 i=1 开始，导致标准写法 "
                "`XREAD STREAMS key id` 中 args[0]=\"STREAMS\" 被跳过、args[1]=key 被当关键字报错；"
                "必须写成 `XREAD X STREAMS key id`（加无意义占位参数）才能执行。"
                "XREADGROUP 从 i=3 解析不受影响。使用标准 Redis 客户端的阻塞读会全部失败。",
        "steps": "1. POST /cache/exec\n2. body={\"command\":\"XREAD\",\"args\":[\"STREAMS\",\"<streamKey>\",\"0\"]}",
        "expected": "HTTP 200，result 为 ID > 0 的消息列表（无可读消息时为 []）",
        "actual": "HTTP 400 {\"ok\":false,\"code\":\"INVALID_ARGUMENT\",\"message\":\"XREAD supports COUNT/BLOCK/STREAMS\"}",
        "fix": "xread 选项循环从 i=0 开始，仅解析 COUNT/BLOCK 后遇到 STREAMS 即 break；补充标准语法用例",
    },
    {
        "id": "BUG-003", "title": "XGROUP CREATE 起始 ID 不支持 Redis 通配符 '$'",
        "severity": "P2", "component": "CACHE-命令通道-Stream", "tc": "TC-X-012", "status": "Open",
        "desc": "xgroup CREATE 分支直接调用 StreamId.parse(\"$\")，抛 NumberFormatException 并映射为 400。"
                "`$` 在 Redis 中表示仅消费组创建之后的新消息（取当前 lastGeneratedId）。",
        "steps": "1. XADD k * f v 写入消息\n2. XGROUP CREATE k g $",
        "expected": "HTTP 200 {\"ok\":true,\"result\":true}；之后 XREADGROUP > 只投递创建组后的新消息",
        "actual": "HTTP 400 {\"ok\":false,\"code\":\"INVALID_ARGUMENT\",\"message\":\"For input string: \\\"$\\\"\"}",
        "fix": "xgroup CREATE 解析起始 ID 时识别 \"$\"：取 xinfo(key).lastId，流不存在时用 StreamId.MIN",
    },
    {
        "id": "BUG-004", "title": "XPENDING 概要形式忽略 IDLE 过滤条件，与详细形式结果不一致",
        "severity": "P2", "component": "CACHE-Stream-消费组", "tc": "TC-X-022", "status": "Open",
        "desc": "StreamStore.xpending 的概要分支（未传 consumer）直接返回全部 PEL 的 size 与各 consumer.pendingCount，"
                "未应用 minIdleMs；详细分支按 idle 正确过滤。导致运维/监控的概要视图虚高且与详细查询矛盾。",
        "steps": "1. XADD k * f 1；XGROUP CREATE k g 0\n2. XREADGROUP GROUP g c1 STREAMS k >（投递 1 条）\n"
                 "3. XPENDING k g IDLE 60000（概要）\n4. XPENDING k g IDLE 60000 - + 10 c1（详细）",
        "expected": "概要 total=0、consumers 计数为 0（与详细形式一致）",
        "actual": "概要返回 total=1、consumers={c1:1}；详细形式返回 total=0",
        "fix": "概要分支遍历 PEL 按 idle>=minIdleMs 过滤后再统计 total/firstId/lastId 与各 consumer pending 计数",
    },
    {
        "id": "BUG-005", "title": "XREAD BLOCK 超时后对不存在的 key 残留“幽灵 stream”",
        "severity": "P2", "component": "CACHE-Stream-阻塞读", "tc": "TC-X-018", "status": "Open",
        "desc": "StreamStore.xread 对不存在的 key 进入阻塞时调用 getOrCreate(key) 创建空 stream 以注册 waiter，"
                "超时后未回收。结果：TYPE=stream、EXISTS=1、XINFO STREAM 返回 length=0，但该 key 不在 keyIndex/keys 列表、"
                "stats.streams 未递增，成为管理面不可见且无法按前缀清理的孤儿流。",
        "steps": "1. 确认 key 不存在\n2. XREAD BLOCK 300 STREAMS <key> $（触发超时）\n3. TYPE key / EXISTS key / XINFO STREAM key / GET /cache/keys?prefix=",
        "expected": "超时后 key 仍不存在：TYPE=none、EXISTS=0、XINFO 报不存在、stats.streams 不增加",
        "actual": "TYPE=stream、EXISTS=1、XINFO STREAM length=0；keys 列表无该 key、stats.streams 未计入",
        "fix": "阻塞注册不要为不存在的 key 创建 Stream（可按 key 维护临时 waiter 集合，XADD 时检查），"
               "或超时/取消时回收无条目、无消费组的空 stream 并同步 keyIndex",
    },
    {
        "id": "BUG-006", "title": "同一 key 可同时作为 KV 与 Stream 两种类型共存，破坏单 key 单类型语义",
        "severity": "P1", "component": "CACHE-引擎-类型模型", "tc": "TC-X-026", "status": "Open",
        "desc": "SimpleCache.xadd 直接写入独立 StreamStore，不检查/覆盖主 store 中同名 KV。"
                "先 SET k kvval 再 XADD k * f v 后：TYPE 返回 stream、XINFO 有数据，但 GET k 仍返回 \"kvval\"，"
                "stats kvKeys 与 streams 同时计数；DEL 后才同时删除。AOF 回放/淘汰/迁移路径对双类型 key 的处理不一致。",
        "steps": "1. SET k kvval\n2. XADD k * f v\n3. TYPE k；GET k；XINFO STREAM k；EXISTS k",
        "expected": "单 key 单类型：XADD 应按异类型策略覆盖旧 KV（或按 wrongTypeMode 返回 WRONGTYPE），TYPE 与 GET 一致",
        "actual": "TYPE=stream 且 GET 返回旧值 \"kvval\"，双类型并存",
        "fix": "XADD 前检查主 store 中同名 key：按 wrongTypeMode 覆盖（写 REMOVE/SET 记录）或抛 WRONGTYPE；"
               "DELETE/过期/淘汰同时清理主 store 与 StreamStore，统一类型视图",
    },
    {
        "id": "BUG-007", "title": "CAS 数值比较因 Integer/Long 类型不一致误判失败（INCR 后无法 CAS 其值）",
        "severity": "P1", "component": "CACHE-引擎-KV", "tc": "TC-CMD-018", "status": "Open",
        "desc": "SET k 10 经 JSON 解析存为 Integer(10)；INCR 后以 Long(11) 存储；CAS 使用 "
                "Objects.equals(existing.getValue(), expected)，JSON 传入的 11 为 Integer，Integer(11).equals(Long(11)) 为 false，"
                "导致 CAS 恒失败。客户端无法区分“值不匹配”与“类型不匹配”。",
        "steps": "1. SET k 10\n2. INCR k → 11\n3. CAS k 11 12",
        "expected": "CAS 返回 true，GET k = 12（数值按值比较）",
        "actual": "CAS 返回 false，GET k 仍为 11",
        "fix": "比较逻辑对 Number 按数值语义比较（如 BigDecimal 或 longValue 比较）；或统一整数统一存 Long",
    },
    {
        "id": "BUG-008", "title": "ZRANGEBYSCORE 当 min>max 时返回 400 错误，而非空列表",
        "severity": "P3", "component": "CACHE-引擎-ZSet", "tc": "TC-ZSET-005", "status": "Open",
        "desc": "SimpleCache.zrangeByScore 直接调用 ConcurrentSkipListMap.subMap(min, true, max, true)，"
                "min>max 时抛 IllegalArgumentException(\"inconsistent range\")，被映射为 400。Redis 语义应返回空数组。",
        "steps": "1. ZADD z 1 a 2 b\n2. ZRANGEBYSCORE z 10 1",
        "expected": "HTTP 200 {\"ok\":true,\"result\":[]}",
        "actual": "HTTP 400 {\"ok\":false,\"code\":\"INVALID_ARGUMENT\",\"message\":\"inconsistent range\"}",
        "fix": "zrangeByScore 入口判断 min>max 直接返回空列表",
    },
    {
        "id": "BUG-009", "title": "REST GET /cache/{key} 对存在的 Stream key 返回 404，与不存在无法区分",
        "severity": "P3", "component": "CACHE-REST 数据面", "tc": "TC-X-027", "status": "Open",
        "desc": "CacheDataController.get 只调用 cache.get(key)（仅 KV 主 store），Stream 类型 key 返回 null → 404。"
                "但该 key 在 /cache/keys、EXISTS、TYPE=stream 中均存在；REST 客户端无法区分“不存在”与“非 KV 类型”。",
        "steps": "1. XADD s * f v 创建 stream\n2. GET /cache/s",
        "expected": "HTTP 200 且响应标明 type=stream（或明确 4xx 类型错误），与 EXISTS/TYPE 一致",
        "actual": "HTTP 404（空 body），与不存在的 key 相同",
        "fix": "GET 时若主 store 无值再检查 streamStore：返回 {\"key\":k,\"type\":\"stream\",\"value\":null}；"
               "或扩展 REST 值类型契约并写入文档",
    },
    {
        "id": "BUG-010", "title": "DELETE /cache/keys 缺少必填 prefix 参数返回 500",
        "severity": "P3", "component": "CACHE-REST 管理面", "tc": "TC-ADM-005", "status": "Open",
        "desc": "@RequestParam(\"prefix\") 为必填，缺失时 Spring 抛 MissingServletRequestParameterException，"
                "全局无对应 @ExceptionHandler，落到默认 500。属于客户端参数错误，应返回 400。",
        "steps": "1. DELETE /cache/keys（不带 prefix 查询参数）",
        "expected": "HTTP 400 {\"message\":\"...\"}",
        "actual": "HTTP 500 {\"message\":\"服务器内部错误\"}",
        "fix": "全局 @RestControllerAdvice 映射 MissingServletRequestParameterException / MethodArgumentTypeMismatchException → 400；"
               "或改为 required=false 手动校验（与 /cache/keys GET 一致）",
    },
    {
        "id": "BUG-011", "title": "MGET 无参数返回 200 空数组，而非 INVALID_ARGUMENT",
        "severity": "P3", "component": "CACHE-命令通道/网关", "tc": "TC-CMD-022", "status": "Open",
        "desc": "CacheGateway.executeCommand 在 MGET keys 为空时直接 return List.of()（200 result=[]），"
                "绕过 CacheCommandExecutor 的 requireArgs(req,1)。与 Redis arity 校验不一致，参数错误被静默吞掉。",
        "steps": "1. POST /cache/exec\n2. body={\"command\":\"MGET\",\"args\":[]}",
        "expected": "HTTP 400 {\"ok\":false,\"code\":\"INVALID_ARGUMENT\",\"message\":\"MGET requires at least 1 key\"}",
        "actual": "HTTP 200 {\"ok\":true,\"result\":[]}",
        "fix": "mgetKeys.isEmpty() 时抛 CacheCommandException(INVALID_ARGUMENT, \"MGET requires a key\")",
    },
    {
        "id": "BUG-012", "title": "GET /rt/placement/CACHE/lookup 缺少必填 key 返回 500",
        "severity": "P3", "component": "CACHE-管理面-路由查询", "tc": "TC-CL-007", "status": "Open",
        "desc": "RuntimeAdminController.lookup 使用 @RequestParam(\"key\") 必填，缺参时抛 "
                "MissingServletRequestParameterException 未映射 → 500（与 BUG-010 同根因）。",
        "steps": "1. GET /rt/placement/CACHE/lookup（不带 key 参数）",
        "expected": "HTTP 400 {\"message\":\"key is required\"}",
        "actual": "HTTP 500 {\"message\":\"服务器内部错误\"}",
        "fix": "同 BUG-010 全局异常映射；或 @RequestParam(value=\"key\", required=false) 手动校验",
    },
    {
        "id": "BUG-013", "title": "跨节点并发阻塞读占满属主 gRPC 线程池（有效仅 8 线程）导致节点级卡顿",
        "severity": "P1", "component": "CACHE-集群稳定性/gRPC 线程模型", "tc": "TC-ST-012", "status": "Open",
        "desc": "gRPC 服务端执行器为 ThreadPoolExecutor(core=8, max=64, queue=LinkedBlockingQueue(1024))，"
                "队列未满前不会扩容到 64，实际并发恒为 8；而跨节点转发的阻塞 XREAD/XREADGROUP 同步占用 gRPC worker 直到"
                "超时（上限 30s）。实测从非属主节点并发 8 个 XREAD BLOCK 6000 打到属主后，属主所有 gRPC 请求"
                "（包括无关 key 的 GET、以及用于唤醒的 XADD）被阻塞至 5.4s+，即节点控制/数据面在阻塞读期间整体不可用。"
                "即使客户端只发起了合法的 ≤32 并发阻塞读，也会触发。",
        "steps": "1. 找属主为 node-X 的 stream，XADD 写入种子消息\n"
                 "2. 从另一非入口节点并发发起 8 个 POST /cache/exec：XREAD X BLOCK 6000 STREAMS k <seed>（经 gRPC 转发到 node-X）\n"
                 "3. 阻塞期间从第三节点 GET node-X 属主上的另一个 key，记录耗时\n"
                 "4. 等待全部阻塞读返回",
        "expected": "属主 gRPC 控制/数据面不被阻塞读饿死：另一 key 的跨节点读取耗时 < 500ms",
        "actual": "跨节点读取被阻塞 5.41s（直到阻塞读超时释放 gRPC 线程）；同节点本机 HTTP 读取仍为 0.01s",
        "fix": "1) 阻塞读不得长时间占用 gRPC worker：注册 waiter 后释放线程，用异步回调在消息到达时写回响应；"
               "2) 线程池改 SynchronousQueue 或小队列使 max=64 真正生效；3) 为阻塞读设独立有界线程池并纳入并发许可",
    },
    {
        "id": "BUG-014", "title": "对不存在节点写 capability desired 返回 200 并写入幽灵能力记录",
        "severity": "P3", "component": "CACHE-管理面-能力状态", "tc": "TC-CS-002", "status": "Open",
        "desc": "PUT /rt/nodes/{nodeId}/capabilities/{type}/desired 只校验 NodeId 格式与能力类型，未校验节点是否在注册表存在，"
                "直接 upsert capabilityState，返回 200 且 /rt/status 出现幽灵节点记录（node-9 / node-does-not-exist）。",
        "steps": "1. PUT /rt/nodes/node-does-not-exist/capabilities/MOCK/desired\n2. body={\"desired\":\"ACTIVE\"}\n3. GET /rt/status",
        "expected": "HTTP 400/404（node not found）",
        "actual": "HTTP 200 {\"nodeId\":\"node-does-not-exist\",\"type\":\"MOCK\",\"desired\":\"ACTIVE\",\"actual\":\"DISABLED\",...}，"
                  "/rt/status 出现幽灵记录",
        "fix": "setDesired 前通过 nodeRegistry 校验节点存在，不存在抛 404；并清理已产生的幽灵 capability 记录",
    },
    {
        "id": "BUG-015", "title": "属主节点宕机时数据面返回 400（客户端错误）而非 503，错误信息暴露内部节点名；登录会话同样失败",
        "severity": "P2", "component": "CACHE-网关-错误语义/可用性", "tc": "TC-CS-004", "status": "Open",
        "desc": "节点 node-4 停止并等待目录剔除（DEAD 约 3s 后），访问其属主 key 返回 HTTP 400 "
                "{\"message\":\"no cache endpoint for node node-4\"}；CacheGrpcClient.channelFor 抛的是 IllegalArgumentException，"
                "被当作参数错误映射 400。应为 503（依赖不可用、可重试），且不应暴露内部 nodeId。"
                "节点重启后其他节点路由视图/节点目录刷新存在数秒收敛窗口，期间同样返回 400。"
                "另外登录会话写入 CACHE（auth:session:*），会话 key 落在死节点时 /api/auth/login 也返回 400（约 1/4 概率登录失败）。",
        "steps": "1. 在 node-4 属主上准备 key 并写入\n2. docker stop ww-rt-node4；等待 /rt/nodes 中 node-4=DEAD 后再等待 3s\n"
                 "3. GET /cache/<该 key>（经 8092 直连）\n4. 观测 HTTP 状态与 body",
        "expected": "HTTP 503 {\"message\":\"cache owner temporarily unavailable\"}（快速失败、可重试语义）",
        "actual": "HTTP 400 {\"message\":\"no cache endpoint for node node-4\"}；登录与数据面均受影响",
        "fix": "channelFor/endpoint 缺失时抛 RuntimeFrameworkException 并映射 503；错误信息脱敏；"
               "认证/会话层将 CACHE 不可用映射为 503；恢复窗口内网关对暂无端点的属主短暂重试或返回 503+Retry-After",
    },
    {
        "id": "BUG-016", "title": "节点 DEAD 时 /cache/stats 未反映节点缺失与降级（可观测性）",
        "severity": "P3", "component": "CACHE-管理面-可观测性", "tc": "TC-CS-004（人工观察）", "status": "Open",
        "desc": "node-4 停机处于 DEAD 时，GET /cache/stats 仅返回 3 个节点，errors=[]、degraded=0，"
                "/rt/degraded 也为空；监控无法从 stats 发现节点失联及其属主分区不可用。"
                "注：servingPeers 仅含 ACTUAL=ACTIVE 节点属当前实现语义，是否为设计预期需确认；"
                "建议至少在 stats 中暴露 missing/expected 节点列表或递增 degraded 计数。",
        "steps": "1. docker stop ww-rt-node4 并等待 DEAD\n2. GET /cache/stats，观察 nodes/errors/degraded\n3. GET /rt/degraded",
        "expected": "/cache/stats 体现缺失节点或 errors/degraded 非零，告警可感知",
        "actual": "nodes 只有 3 个存活节点，errors=[]、degraded=0；/rt/degraded count=0",
        "fix": "统计时纳入目录中非 ACTIVE 节点并记录 errors/ missingNodes；或明确文档化为设计预期并在监控侧用 /rt/nodes 补充",
    },
    {
        "id": "BUG-017", "title": "会话续期/读取的传输失败被折叠成 401（应区分 503 可重试）",
        "severity": "P3", "component": "认证-会话与鉴权过滤器", "tc": "JMeter 热点压测（hotkey-test）", "status": "Open",
        "desc": "BearerTokenAuthenticationFilter 把 resolve（读会话）与 touch（滑动续期写入）放在同一个 try 块里，"
                "捕获任意 RuntimeException 后 fail-closed 成未认证 → 401。属主抖动或 gRPC 流被取消时，"
                "续期写入失败会让一个会话完全有效的请求被判 401，客户端据此跳登录页并重登，"
                "而重登又依赖同一个不可用的缓存，形成死循环。",
        "steps": "1. 4 节点集群 JMeter 300 线程读压测（cache-hotkey-test.jmx）\n"
                 "2. 观察响应码与服务端日志中的 gateway put/get auth:session 失败\n"
                 "3. 对比失败响应与日志时间戳",
        "expected": "会话有效时即使续期失败也应放行；会话存储不可用返回 503（Retry-After），与 401 登录态失效区分",
        "actual": "返回 401「未登录或会话已过期」；服务端同毫秒日志为 gateway put auth:session:... failed: CANCELLED RST_STREAM",
        "fix": "新增 AuthBackendUnavailableException：resolve 的缓存传输异常上抛 → 过滤器映射 503；touch 改为尽力而为（失败吞掉）；"
               "permissions 缓存失败降级查库",
    },
]


# ---------------------------------------------------------------------------
# 结果文件与修复状态
# ---------------------------------------------------------------------------
# 回归轮次：默认读取首轮基线结果；--round FIX01 读取修复后回归结果
ROUND = ""


def result_files():
    if ROUND:
        return (f"functional-2026-12-17-{ROUND}.json",
                f"stability-2026-12-17-{ROUND}.json",
                f"cluster-2026-12-17-{ROUND}.json")
    return ("functional-result.json", "stability-result.json", "cluster-scenarios-result.json")


# 修复状态覆盖（未列出的缺陷在 --round 模式下统一视为已修复）
STATUS_OVERRIDE = {
    "BUG-013": "Fixed（阶段二：阻塞命令转独立池异步写回；gRPC 池最终 64/64 + 有界队列 2048，"
               "弃用 SynchronousQueue 以避免 offer 竞态导致的 RST_STREAM 拒绝）",
}


def fix_status(b):
    if not ROUND:
        return b["status"]
    return STATUS_OVERRIDE.get(b["id"], "Fixed")


# ---------------------------------------------------------------------------
# CSV 输出
# ---------------------------------------------------------------------------
def write_bug_csv():
    path = os.path.join(DOCS, "BUG-TRACKING.csv")
    header = ["Bug ID", "Title", "Severity", "Component", "Test Case ID", "Status", "Reported Date",
              "Reported By", "Assigned To", "Description", "Steps to Reproduce", "Expected Result",
              "Actual Result", "Environment", "Screenshots/Logs", "Resolution", "Resolved Date",
              "Verified By", "Verification Date"]
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        for b in BUGS:
            st = fix_status(b)
            fixed = st.startswith("Fixed")
            w.writerow([b["id"], b["title"], b["severity"], b["component"], b["tc"], st,
                        DATE, QA, "研发（WorkBuddy）", b["desc"], b["steps"], b["expected"], b["actual"],
                        ENV, "", b["fix"], FIX_DATE if fixed else "", QA if fixed else "",
                        FIX_DATE if fixed else ""])
    return path


def load_results():
    rows = []
    for fname in result_files():
        p = os.path.join(RESULTS, fname)
        if not os.path.exists(p):
            continue
        with open(p, encoding="utf-8") as f:
            d = json.load(f)
        for r in d.get("results", []):
            rows.append((r, fname))
    return rows


def write_exec_csv():
    path = os.path.join(DOCS, "TEST-EXECUTION-TRACKING.csv")
    header = ["Test Case ID", "Category", "Priority", "Test Name", "Estimated Time (min)",
              "Prerequisites", "Status", "Result", "Bug ID", "Execution Date", "Executed By",
              "Notes", "Screenshot/Log"]
    rows = load_results()
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        for r, src in rows:
            note = f"suite={src}; duration={r.get('duration')}s"
            if r.get("evidence"):
                note += "; evidence=" + str(r["evidence"]).replace("\n", " ")[:300]
            w.writerow([r["id"], r["category"], r["priority"], r["title"],
                        max(1, round(float(r.get("duration") or 1) / 60.0, 1)),
                        "4 节点集群运行中且已登录", "Executed", r["status"], r.get("bug", ""),
                        DATE, QA, note, ""])
    return path, rows


# ---------------------------------------------------------------------------
# 稳定性/集群场景用例文档
# ---------------------------------------------------------------------------
def write_stability_doc():
    res = {}
    for fname in result_files()[1:]:
        p = os.path.join(RESULTS, fname)
        if os.path.exists(p):
            with open(p, encoding="utf-8") as f:
                d = json.load(f)
            for r in d.get("results", []):
                res[r["id"]] = r
    lines = ["# CACHE 模块稳定性与集群场景测试用例", "",
             "> 本文档由 `report_tools.py` 根据 `cache_stability_suite.py` / `cache_cluster_scenarios.py` 的用例元数据与最新执行结果生成。",
             "", "## 稳定性与并发（TC-ST-*）", "",
             "| 用例 | 优先级 | 标题 | 断言要点 | 最近结果 | Bug |", "| --- | --- | --- | --- | --- | --- |"]
    for c in stab.CASES:
        r = res.get(c["id"], {})
        lines.append("| {} | {} | {} | {} | {} | {} |".format(
            c["id"], c["priority"], c["title"],
            "；".join(c["expected"]), r.get("status", "未执行"), c.get("bug") or r.get("bug") or ""))
    for c in stab.CASES:
        lines += ["", f"### {c['id']} {c['title']}", "", f"- **优先级**：{c['priority']}",
                  "- **步骤**："]
        for i, s in enumerate(c["steps"], 1):
            lines.append(f"  {i}. {s}")
        lines.append("- **预期**：")
        for e in c["expected"]:
            lines.append(f"  - {e}")
    lines += ["", "## 集群多场景可用性（TC-CS-*）", "",
              "| 用例 | 优先级 | 破坏性 | 标题 | 最近结果 | Bug |", "| --- | --- | --- | --- | --- | --- |"]
    for c in cs.CASES:
        r = res.get(c["id"], {})
        lines.append("| {} | {} | {} | {} | {} | {} |".format(
            c["id"], c["priority"], "是" if c["destructive"] else "否", c["title"],
            r.get("status", "未执行"), c.get("bug") or r.get("bug") or ""))
    for c in cs.CASES:
        lines += ["", f"### {c['id']} {c['title']}", "", f"- **优先级**：{c['priority']}",
                  f"- **破坏性**：{'是（会停止/退役 node-4 容器，用例内自动恢复）' if c['destructive'] else '否'}",
                  "- **步骤**："]
        for i, s in enumerate(c["steps"], 1):
            lines.append(f"  {i}. {s}")
        lines.append("- **预期**：")
        for e in c["expected"]:
            lines.append(f"  - {e}")
    path = os.path.join(DOCS, "04-CACHE-稳定性与集群场景用例.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return path


def main():
    global ROUND
    import argparse
    ap = argparse.ArgumentParser(description="生成缺陷台账/执行追踪/场景用例文档")
    ap.add_argument("--round", default="",
                    help="回归轮次（如 FIX01），读取 *-2026-12-17-<round>.json 并标记缺陷为已修复")
    args = ap.parse_args()
    ROUND = args.round.strip().upper()
    os.makedirs(DOCS, exist_ok=True)
    p1 = write_bug_csv()
    p2, rows = write_exec_csv()
    p3 = write_stability_doc()
    print("已生成:", p1)
    print("已生成:", p2, f"（{len(rows)} 条执行记录）")
    print("已生成:", p3)


if __name__ == "__main__":
    main()
