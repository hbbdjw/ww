# CACHE 模块缺陷报告

> 执行日期：2026-12-17　测试对象：CACHE 数据面（4 节点集群）　缺陷总数：16（P1=5 / P2=4 / P3=7，P0=0）

- 环境：4 节点集群 ww-rt-node1..4（HTTP 8091-8094 / gRPC 9101-9104），镜像 ww-runtime:latest，PostgreSQL 5432，AB 测试客户端 Windows + Python 3.13，admin/admin123
- 台账：`BUG-TRACKING.csv`（同源生成）

## 缺陷分布总览

| 缺陷 | 严重级 | 模块 | 关联用例 | 状态 | 标题 |
| --- | --- | --- | --- | --- | --- |
| BUG-001 | P1 | CACHE-命令通道/网关 | TC-CMD-021 | Open | MGET 单 key 且 key 不存在时返回 HTTP 500（List.of(null) NPE） |
| BUG-002 | P1 | CACHE-命令通道-Stream | TC-X-015 | Open | XREAD 标准参数写法被拒绝（解析循环从 args[1] 开始，要求额外占位参数） |
| BUG-003 | P2 | CACHE-命令通道-Stream | TC-X-012 | Open | XGROUP CREATE 起始 ID 不支持 Redis 通配符 '$' |
| BUG-004 | P2 | CACHE-Stream-消费组 | TC-X-022 | Open | XPENDING 概要形式忽略 IDLE 过滤条件，与详细形式结果不一致 |
| BUG-005 | P2 | CACHE-Stream-阻塞读 | TC-X-018 | Open | XREAD BLOCK 超时后对不存在的 key 残留“幽灵 stream” |
| BUG-006 | P1 | CACHE-引擎-类型模型 | TC-X-026 | Open | 同一 key 可同时作为 KV 与 Stream 两种类型共存，破坏单 key 单类型语义 |
| BUG-007 | P1 | CACHE-引擎-KV | TC-CMD-018 | Open | CAS 数值比较因 Integer/Long 类型不一致误判失败（INCR 后无法 CAS 其值） |
| BUG-008 | P3 | CACHE-引擎-ZSet | TC-ZSET-005 | Open | ZRANGEBYSCORE 当 min>max 时返回 400 错误，而非空列表 |
| BUG-009 | P3 | CACHE-REST 数据面 | TC-X-027 | Open | REST GET /cache/{key} 对存在的 Stream key 返回 404，与不存在无法区分 |
| BUG-010 | P3 | CACHE-REST 管理面 | TC-ADM-005 | Open | DELETE /cache/keys 缺少必填 prefix 参数返回 500 |
| BUG-011 | P3 | CACHE-命令通道/网关 | TC-CMD-022 | Open | MGET 无参数返回 200 空数组，而非 INVALID_ARGUMENT |
| BUG-012 | P3 | CACHE-管理面-路由查询 | TC-CL-007 | Open | GET /rt/placement/CACHE/lookup 缺少必填 key 返回 500 |
| BUG-013 | P1 | CACHE-集群稳定性/gRPC 线程模型 | TC-ST-012 | Open | 跨节点并发阻塞读占满属主 gRPC 线程池（有效仅 8 线程）导致节点级卡顿 |
| BUG-014 | P3 | CACHE-管理面-能力状态 | TC-CS-002 | Open | 对不存在节点写 capability desired 返回 200 并写入幽灵能力记录 |
| BUG-015 | P2 | CACHE-网关-错误语义/可用性 | TC-CS-004 | Open | 属主节点宕机时数据面返回 400（客户端错误）而非 503，错误信息暴露内部节点名；登录会话同样失败 |
| BUG-016 | P3 | CACHE-管理面-可观测性 | TC-CS-004（人工观察） | Open | 节点 DEAD 时 /cache/stats 未反映节点缺失与降级（可观测性） |

## 缺陷详情

### BUG-001 MGET 单 key 且 key 不存在时返回 HTTP 500（List.of(null) NPE）

- **严重级**：P1
- **模块**：CACHE-命令通道/网关
- **关联用例**：TC-CMD-021
- **状态**：Open

**描述**：

CacheGateway.executeCommand 对单 key MGET 走快路径 `List.of(executeSingle(GET))`，key 不存在时 executeSingle 返回 null，`List.of(null)` 抛 NullPointerException，被全局异常处理为 500。多 key MGET 正常返回 [null]。

**复现步骤**：

1. POST /cache/exec
2. body={"command":"MGET","args":["<不存在的key>"]}

**期望结果**：

HTTP 200，{"ok":true,"result":[null]}

**实际结果**：

HTTP 500 {"message":"服务器内部错误"}；服务端 NullPointerException（CacheGateway.java:283）

**修复建议**：

单 key 分支改用 Collections.singletonList / new ArrayList；或统一走并行分支

### BUG-002 XREAD 标准参数写法被拒绝（解析循环从 args[1] 开始，要求额外占位参数）

- **严重级**：P1
- **模块**：CACHE-命令通道-Stream
- **关联用例**：TC-X-015
- **状态**：Open

**描述**：

CacheCommandExecutor.xread 的选项解析循环从 i=1 开始，导致标准写法 `XREAD STREAMS key id` 中 args[0]="STREAMS" 被跳过、args[1]=key 被当关键字报错；必须写成 `XREAD X STREAMS key id`（加无意义占位参数）才能执行。XREADGROUP 从 i=3 解析不受影响。使用标准 Redis 客户端的阻塞读会全部失败。

**复现步骤**：

1. POST /cache/exec
2. body={"command":"XREAD","args":["STREAMS","<streamKey>","0"]}

**期望结果**：

HTTP 200，result 为 ID > 0 的消息列表（无可读消息时为 []）

**实际结果**：

HTTP 400 {"ok":false,"code":"INVALID_ARGUMENT","message":"XREAD supports COUNT/BLOCK/STREAMS"}

**修复建议**：

xread 选项循环从 i=0 开始，仅解析 COUNT/BLOCK 后遇到 STREAMS 即 break；补充标准语法用例

### BUG-003 XGROUP CREATE 起始 ID 不支持 Redis 通配符 '$'

- **严重级**：P2
- **模块**：CACHE-命令通道-Stream
- **关联用例**：TC-X-012
- **状态**：Open

**描述**：

xgroup CREATE 分支直接调用 StreamId.parse("$")，抛 NumberFormatException 并映射为 400。`$` 在 Redis 中表示仅消费组创建之后的新消息（取当前 lastGeneratedId）。

**复现步骤**：

1. XADD k * f v 写入消息
2. XGROUP CREATE k g $

**期望结果**：

HTTP 200 {"ok":true,"result":true}；之后 XREADGROUP > 只投递创建组后的新消息

**实际结果**：

HTTP 400 {"ok":false,"code":"INVALID_ARGUMENT","message":"For input string: \"$\""}

**修复建议**：

xgroup CREATE 解析起始 ID 时识别 "$"：取 xinfo(key).lastId，流不存在时用 StreamId.MIN

### BUG-004 XPENDING 概要形式忽略 IDLE 过滤条件，与详细形式结果不一致

- **严重级**：P2
- **模块**：CACHE-Stream-消费组
- **关联用例**：TC-X-022
- **状态**：Open

**描述**：

StreamStore.xpending 的概要分支（未传 consumer）直接返回全部 PEL 的 size 与各 consumer.pendingCount，未应用 minIdleMs；详细分支按 idle 正确过滤。导致运维/监控的概要视图虚高且与详细查询矛盾。

**复现步骤**：

1. XADD k * f 1；XGROUP CREATE k g 0
2. XREADGROUP GROUP g c1 STREAMS k >（投递 1 条）
3. XPENDING k g IDLE 60000（概要）
4. XPENDING k g IDLE 60000 - + 10 c1（详细）

**期望结果**：

概要 total=0、consumers 计数为 0（与详细形式一致）

**实际结果**：

概要返回 total=1、consumers={c1:1}；详细形式返回 total=0

**修复建议**：

概要分支遍历 PEL 按 idle>=minIdleMs 过滤后再统计 total/firstId/lastId 与各 consumer pending 计数

### BUG-005 XREAD BLOCK 超时后对不存在的 key 残留“幽灵 stream”

- **严重级**：P2
- **模块**：CACHE-Stream-阻塞读
- **关联用例**：TC-X-018
- **状态**：Open

**描述**：

StreamStore.xread 对不存在的 key 进入阻塞时调用 getOrCreate(key) 创建空 stream 以注册 waiter，超时后未回收。结果：TYPE=stream、EXISTS=1、XINFO STREAM 返回 length=0，但该 key 不在 keyIndex/keys 列表、stats.streams 未递增，成为管理面不可见且无法按前缀清理的孤儿流。

**复现步骤**：

1. 确认 key 不存在
2. XREAD BLOCK 300 STREAMS <key> $（触发超时）
3. TYPE key / EXISTS key / XINFO STREAM key / GET /cache/keys?prefix=

**期望结果**：

超时后 key 仍不存在：TYPE=none、EXISTS=0、XINFO 报不存在、stats.streams 不增加

**实际结果**：

TYPE=stream、EXISTS=1、XINFO STREAM length=0；keys 列表无该 key、stats.streams 未计入

**修复建议**：

阻塞注册不要为不存在的 key 创建 Stream（可按 key 维护临时 waiter 集合，XADD 时检查），或超时/取消时回收无条目、无消费组的空 stream 并同步 keyIndex

### BUG-006 同一 key 可同时作为 KV 与 Stream 两种类型共存，破坏单 key 单类型语义

- **严重级**：P1
- **模块**：CACHE-引擎-类型模型
- **关联用例**：TC-X-026
- **状态**：Open

**描述**：

SimpleCache.xadd 直接写入独立 StreamStore，不检查/覆盖主 store 中同名 KV。先 SET k kvval 再 XADD k * f v 后：TYPE 返回 stream、XINFO 有数据，但 GET k 仍返回 "kvval"，stats kvKeys 与 streams 同时计数；DEL 后才同时删除。AOF 回放/淘汰/迁移路径对双类型 key 的处理不一致。

**复现步骤**：

1. SET k kvval
2. XADD k * f v
3. TYPE k；GET k；XINFO STREAM k；EXISTS k

**期望结果**：

单 key 单类型：XADD 应按异类型策略覆盖旧 KV（或按 wrongTypeMode 返回 WRONGTYPE），TYPE 与 GET 一致

**实际结果**：

TYPE=stream 且 GET 返回旧值 "kvval"，双类型并存

**修复建议**：

XADD 前检查主 store 中同名 key：按 wrongTypeMode 覆盖（写 REMOVE/SET 记录）或抛 WRONGTYPE；DELETE/过期/淘汰同时清理主 store 与 StreamStore，统一类型视图

### BUG-007 CAS 数值比较因 Integer/Long 类型不一致误判失败（INCR 后无法 CAS 其值）

- **严重级**：P1
- **模块**：CACHE-引擎-KV
- **关联用例**：TC-CMD-018
- **状态**：Open

**描述**：

SET k 10 经 JSON 解析存为 Integer(10)；INCR 后以 Long(11) 存储；CAS 使用 Objects.equals(existing.getValue(), expected)，JSON 传入的 11 为 Integer，Integer(11).equals(Long(11)) 为 false，导致 CAS 恒失败。客户端无法区分“值不匹配”与“类型不匹配”。

**复现步骤**：

1. SET k 10
2. INCR k → 11
3. CAS k 11 12

**期望结果**：

CAS 返回 true，GET k = 12（数值按值比较）

**实际结果**：

CAS 返回 false，GET k 仍为 11

**修复建议**：

比较逻辑对 Number 按数值语义比较（如 BigDecimal 或 longValue 比较）；或统一整数统一存 Long

### BUG-008 ZRANGEBYSCORE 当 min>max 时返回 400 错误，而非空列表

- **严重级**：P3
- **模块**：CACHE-引擎-ZSet
- **关联用例**：TC-ZSET-005
- **状态**：Open

**描述**：

SimpleCache.zrangeByScore 直接调用 ConcurrentSkipListMap.subMap(min, true, max, true)，min>max 时抛 IllegalArgumentException("inconsistent range")，被映射为 400。Redis 语义应返回空数组。

**复现步骤**：

1. ZADD z 1 a 2 b
2. ZRANGEBYSCORE z 10 1

**期望结果**：

HTTP 200 {"ok":true,"result":[]}

**实际结果**：

HTTP 400 {"ok":false,"code":"INVALID_ARGUMENT","message":"inconsistent range"}

**修复建议**：

zrangeByScore 入口判断 min>max 直接返回空列表

### BUG-009 REST GET /cache/{key} 对存在的 Stream key 返回 404，与不存在无法区分

- **严重级**：P3
- **模块**：CACHE-REST 数据面
- **关联用例**：TC-X-027
- **状态**：Open

**描述**：

CacheDataController.get 只调用 cache.get(key)（仅 KV 主 store），Stream 类型 key 返回 null → 404。但该 key 在 /cache/keys、EXISTS、TYPE=stream 中均存在；REST 客户端无法区分“不存在”与“非 KV 类型”。

**复现步骤**：

1. XADD s * f v 创建 stream
2. GET /cache/s

**期望结果**：

HTTP 200 且响应标明 type=stream（或明确 4xx 类型错误），与 EXISTS/TYPE 一致

**实际结果**：

HTTP 404（空 body），与不存在的 key 相同

**修复建议**：

GET 时若主 store 无值再检查 streamStore：返回 {"key":k,"type":"stream","value":null}；或扩展 REST 值类型契约并写入文档

### BUG-010 DELETE /cache/keys 缺少必填 prefix 参数返回 500

- **严重级**：P3
- **模块**：CACHE-REST 管理面
- **关联用例**：TC-ADM-005
- **状态**：Open

**描述**：

@RequestParam("prefix") 为必填，缺失时 Spring 抛 MissingServletRequestParameterException，全局无对应 @ExceptionHandler，落到默认 500。属于客户端参数错误，应返回 400。

**复现步骤**：

1. DELETE /cache/keys（不带 prefix 查询参数）

**期望结果**：

HTTP 400 {"message":"..."}

**实际结果**：

HTTP 500 {"message":"服务器内部错误"}

**修复建议**：

全局 @RestControllerAdvice 映射 MissingServletRequestParameterException / MethodArgumentTypeMismatchException → 400；或改为 required=false 手动校验（与 /cache/keys GET 一致）

### BUG-011 MGET 无参数返回 200 空数组，而非 INVALID_ARGUMENT

- **严重级**：P3
- **模块**：CACHE-命令通道/网关
- **关联用例**：TC-CMD-022
- **状态**：Open

**描述**：

CacheGateway.executeCommand 在 MGET keys 为空时直接 return List.of()（200 result=[]），绕过 CacheCommandExecutor 的 requireArgs(req,1)。与 Redis arity 校验不一致，参数错误被静默吞掉。

**复现步骤**：

1. POST /cache/exec
2. body={"command":"MGET","args":[]}

**期望结果**：

HTTP 400 {"ok":false,"code":"INVALID_ARGUMENT","message":"MGET requires at least 1 key"}

**实际结果**：

HTTP 200 {"ok":true,"result":[]}

**修复建议**：

mgetKeys.isEmpty() 时抛 CacheCommandException(INVALID_ARGUMENT, "MGET requires a key")

### BUG-012 GET /rt/placement/CACHE/lookup 缺少必填 key 返回 500

- **严重级**：P3
- **模块**：CACHE-管理面-路由查询
- **关联用例**：TC-CL-007
- **状态**：Open

**描述**：

RuntimeAdminController.lookup 使用 @RequestParam("key") 必填，缺参时抛 MissingServletRequestParameterException 未映射 → 500（与 BUG-010 同根因）。

**复现步骤**：

1. GET /rt/placement/CACHE/lookup（不带 key 参数）

**期望结果**：

HTTP 400 {"message":"key is required"}

**实际结果**：

HTTP 500 {"message":"服务器内部错误"}

**修复建议**：

同 BUG-010 全局异常映射；或 @RequestParam(value="key", required=false) 手动校验

### BUG-013 跨节点并发阻塞读占满属主 gRPC 线程池（有效仅 8 线程）导致节点级卡顿

- **严重级**：P1
- **模块**：CACHE-集群稳定性/gRPC 线程模型
- **关联用例**：TC-ST-012
- **状态**：Open

**描述**：

gRPC 服务端执行器为 ThreadPoolExecutor(core=8, max=64, queue=LinkedBlockingQueue(1024))，队列未满前不会扩容到 64，实际并发恒为 8；而跨节点转发的阻塞 XREAD/XREADGROUP 同步占用 gRPC worker 直到超时（上限 30s）。实测从非属主节点并发 8 个 XREAD BLOCK 6000 打到属主后，属主所有 gRPC 请求（包括无关 key 的 GET、以及用于唤醒的 XADD）被阻塞至 5.4s+，即节点控制/数据面在阻塞读期间整体不可用。即使客户端只发起了合法的 ≤32 并发阻塞读，也会触发。

**复现步骤**：

1. 找属主为 node-X 的 stream，XADD 写入种子消息
2. 从另一非入口节点并发发起 8 个 POST /cache/exec：XREAD X BLOCK 6000 STREAMS k <seed>（经 gRPC 转发到 node-X）
3. 阻塞期间从第三节点 GET node-X 属主上的另一个 key，记录耗时
4. 等待全部阻塞读返回

**期望结果**：

属主 gRPC 控制/数据面不被阻塞读饿死：另一 key 的跨节点读取耗时 < 500ms

**实际结果**：

跨节点读取被阻塞 5.41s（直到阻塞读超时释放 gRPC 线程）；同节点本机 HTTP 读取仍为 0.01s

**修复建议**：

1) 阻塞读不得长时间占用 gRPC worker：注册 waiter 后释放线程，用异步回调在消息到达时写回响应；2) 线程池改 SynchronousQueue 或小队列使 max=64 真正生效；3) 为阻塞读设独立有界线程池并纳入并发许可

### BUG-014 对不存在节点写 capability desired 返回 200 并写入幽灵能力记录

- **严重级**：P3
- **模块**：CACHE-管理面-能力状态
- **关联用例**：TC-CS-002
- **状态**：Open

**描述**：

PUT /rt/nodes/{nodeId}/capabilities/{type}/desired 只校验 NodeId 格式与能力类型，未校验节点是否在注册表存在，直接 upsert capabilityState，返回 200 且 /rt/status 出现幽灵节点记录（node-9 / node-does-not-exist）。

**复现步骤**：

1. PUT /rt/nodes/node-does-not-exist/capabilities/MOCK/desired
2. body={"desired":"ACTIVE"}
3. GET /rt/status

**期望结果**：

HTTP 400/404（node not found）

**实际结果**：

HTTP 200 {"nodeId":"node-does-not-exist","type":"MOCK","desired":"ACTIVE","actual":"DISABLED",...}，/rt/status 出现幽灵记录

**修复建议**：

setDesired 前通过 nodeRegistry 校验节点存在，不存在抛 404；并清理已产生的幽灵 capability 记录

### BUG-015 属主节点宕机时数据面返回 400（客户端错误）而非 503，错误信息暴露内部节点名；登录会话同样失败

- **严重级**：P2
- **模块**：CACHE-网关-错误语义/可用性
- **关联用例**：TC-CS-004
- **状态**：Open

**描述**：

节点 node-4 停止并等待目录剔除（DEAD 约 3s 后），访问其属主 key 返回 HTTP 400 {"message":"no cache endpoint for node node-4"}；CacheGrpcClient.channelFor 抛的是 IllegalArgumentException，被当作参数错误映射 400。应为 503（依赖不可用、可重试），且不应暴露内部 nodeId。节点重启后其他节点路由视图/节点目录刷新存在数秒收敛窗口，期间同样返回 400。另外登录会话写入 CACHE（auth:session:*），会话 key 落在死节点时 /api/auth/login 也返回 400（约 1/4 概率登录失败）。

**复现步骤**：

1. 在 node-4 属主上准备 key 并写入
2. docker stop ww-rt-node4；等待 /rt/nodes 中 node-4=DEAD 后再等待 3s
3. GET /cache/<该 key>（经 8092 直连）
4. 观测 HTTP 状态与 body

**期望结果**：

HTTP 503 {"message":"cache owner temporarily unavailable"}（快速失败、可重试语义）

**实际结果**：

HTTP 400 {"message":"no cache endpoint for node node-4"}；登录与数据面均受影响

**修复建议**：

channelFor/endpoint 缺失时抛 RuntimeFrameworkException 并映射 503；错误信息脱敏；认证/会话层将 CACHE 不可用映射为 503；恢复窗口内网关对暂无端点的属主短暂重试或返回 503+Retry-After

### BUG-016 节点 DEAD 时 /cache/stats 未反映节点缺失与降级（可观测性）

- **严重级**：P3
- **模块**：CACHE-管理面-可观测性
- **关联用例**：TC-CS-004（人工观察）
- **状态**：Open

**描述**：

node-4 停机处于 DEAD 时，GET /cache/stats 仅返回 3 个节点，errors=[]、degraded=0，/rt/degraded 也为空；监控无法从 stats 发现节点失联及其属主分区不可用。注：servingPeers 仅含 ACTUAL=ACTIVE 节点属当前实现语义，是否为设计预期需确认；建议至少在 stats 中暴露 missing/expected 节点列表或递增 degraded 计数。

**复现步骤**：

1. docker stop ww-rt-node4 并等待 DEAD
2. GET /cache/stats，观察 nodes/errors/degraded
3. GET /rt/degraded

**期望结果**：

/cache/stats 体现缺失节点或 errors/degraded 非零，告警可感知

**实际结果**：

nodes 只有 3 个存活节点，errors=[]、degraded=0；/rt/degraded count=0

**修复建议**：

统计时纳入目录中非 ACTIVE 节点并记录 errors/ missingNodes；或明确文档化为设计预期并在监控侧用 /rt/nodes 补充

