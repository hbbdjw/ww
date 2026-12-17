# CACHE 模块功能测试用例（AAA）

> 本文档由 `cache_functional_suite.py` 的用例元数据自动生成（唯一真实来源），与执行代码保持同源。每个用例按 **准备（Arrange）→ 执行（Act）→ 断言（Assert）** 组织。

| 字段 | 说明 |
| --- | --- |
| 用例编号 | TC-<分类>-<序号> |
| 优先级 | P0 阻塞/核心、P1 重要、P2 边界与一致性 |
| Bug 关联 | 已知失败关联的缺陷编号（见 BUG-TRACKING.csv） |

## 用例总览

| 分类 | 用例数 | P0 | P1 | P2 |
| --- | --- | --- | --- | --- |
| REST KV | 17 | 7 | 6 | 4 |
| 管理面 | 11 | 4 | 5 | 2 |
| 命令-Keyspace | 25 | 8 | 13 | 4 |
| Hash | 8 | 4 | 2 | 2 |
| List | 5 | 2 | 2 | 1 |
| Set | 4 | 2 | 1 | 1 |
| ZSet | 8 | 3 | 4 | 1 |
| Stream | 28 | 9 | 15 | 4 |
| 集群路由 | 8 | 3 | 5 | 0 |
| **合计** | **114** | **42** | **53** | **19** |

## REST KV

### TC-KV-001 PUT/GET 文本基础读写

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. PUT /cache/{key} body=hello world
  2. GET /cache/{key}
- **断言（Assert）**：
  - PUT 返回 200 ok=true
  - GET 返回 200，value=hello world，type=text

### TC-KV-002 跨节点读写一致性（写入口 8091，四入口读）

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 在入口 8091 PUT
  2. 分别在 8091/8092/8093/8094 GET
- **断言（Assert）**：
  - 四个入口 GET 均返回同一值

### TC-KV-003 任意入口执行 PUT/DELETE（四入口轮询）

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 依次从 4 个入口 PUT 不同 key 并 GET
  2. 从另一个入口 DELETE 后 GET 404
- **断言（Assert）**：
  - 写入/读取/删除在各入口均成功，删除幂等

### TC-KV-004 DELETE 幂等与 GET 404

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. PUT key
  2. DELETE key 两次
  3. GET key
- **断言（Assert）**：
  - 两次 DELETE 均 204
  - GET 返回 404

### TC-KV-005 覆盖写更新值并清除旧 TTL

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. PUT k v1 ttl=60000
  2. PUT k v2 不带 ttl
  3. GET + PTTL（exec）
- **断言（Assert）**：
  - GET value=v2
  - PTTL=-1（永不过期）

### TC-KV-006 type=json 对象/数组/数字/布尔/字符串存取与 type 回显

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 分别 PUT type=json：对象、数组、数字、布尔、字符串
  2. 逐个 GET
- **断言（Assert）**：
  - 对象/数组 value 结构一致且 type=json
  - 数字/布尔/字符串 type=text 且值一致

### TC-KV-007 type=json 非法 JSON 返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. PUT /cache/{key}?type=json body={bad json
- **断言（Assert）**：
  - 返回 400，message 含 invalid json，且 key 未被写入

### TC-KV-008 缺失 body 写入返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. PUT /cache/{key} 不带请求体
- **断言（Assert）**：
  - 返回 400，message 提示 value 不能为空

### TC-KV-009 ttl 到期后不可读且不在 keys 列表

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. PUT k ttl=400
  2. 立即 GET/keys
  3. 等待 700ms 后 GET/keys
- **断言（Assert）**：
  - 立即 GET 200 且 keys 包含 k
  - 过期后 GET 404 且 keys 不包含 k

### TC-KV-010 PUT nx 仅首次成功，已存在返回 409 且值不变

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. PUT k?nx=true 首次写入 v1
  2. 再次 PUT k?nx=true 写入 v2
  3. GET k
  4. DELETE 后 PUT nx 写入 v3
- **断言（Assert）**：
  - 首次 200 applied=true
  - 重复 409 applied=false
  - 值仍为 v1
  - 删除后 nx 成功写入 v3

### TC-KV-011 PUT nx 带 TTL：到期后可重新写入

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. PUT k?nx=true&ttl=400 写入 v1
  2. 立即 nx 再次写入 → 409
  3. 等待 700ms 后 nx 写入 v2
- **断言（Assert）**：
  - 重复 409
  - 过期后 200 写入成功

### TC-KV-012 TTL 边界：负 ttl 视为永不过期，1ms 快速过期

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. PUT k ttl=-5 后 PTTL
  2. PUT k2 ttl=1 后等待 50ms GET
- **断言（Assert）**：
  - 负 ttl 的 PTTL=-1 且可读
  - 1ms 的 key 过期后 404

### TC-KV-013 大 value（256KB）写入读取

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. PUT 256KB 文本
  2. GET 校验长度与内容首尾
- **断言（Assert）**：
  - PUT/GET 200 且内容完整一致

### TC-KV-014 key 含冒号/中文/空格（URL 编码）可正常读写

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. PUT key='qa:f:x:a b 中文'（URL 编码）
  2. GET 同 key
  3. keys?prefix 命中
- **断言（Assert）**：
  - PUT/GET 200 且 key/value 正确
  - keys 列举命中该 key

### TC-KV-015 类型覆盖：text 写后改 type=json 写入对象

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. PUT k 文本
  2. PUT k type=json 对象
  3. GET k
- **断言（Assert）**：
  - GET value 为新对象且 type=json

### TC-KV-016 未知 type 参数按 text 处理

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. PUT k?type=xml body=<a/>
  2. GET k
- **断言（Assert）**：
  - GET value 为原始字符串 '<a/>'，type=text

### TC-KV-017 JSON 嵌套结构与 null 字段保真

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. PUT type=json 嵌套对象含 null/小数/数组
  2. GET 对比
- **断言（Assert）**：
  - 往返结构与数值一致

## 管理面

### TC-ADM-001 keys 前缀过滤、字典序、total/truncated 正确

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 写 5 个前缀 key
  2. GET /cache/keys?prefix=...&limit=2
  3. GET /cache/keys?prefix=...&limit=50
- **断言（Assert）**：
  - limit=2 时返回前 2 个且字典序升序，total=5，truncated=true
  - limit=50 时 5 个全返回，truncated=false

### TC-ADM-002 keys limit 恰好等于总数时 total 准确且不误报截断

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 写 3 个 key
  2. GET /cache/keys?prefix=...&limit=3
- **断言（Assert）**：
  - total=3，返回 3 条，truncated=false

### TC-ADM-003 keys limit 边界钳制（0/负值按 1，超大按 10000）

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. 写 2 个 key
  2. GET keys?prefix=...&limit=0 与 limit=-5
- **断言（Assert）**：
  - 返回 1 条，total=2，truncated=true

### TC-ADM-004 DELETE /cache/keys?prefix 仅删前缀并返回计数

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 写 pre 下 4 个 key 与 pre2 下 2 个 key
  2. DELETE keys?prefix=pre
  3. 检查 pre 与 pre2
- **断言（Assert）**：
  - deleted=4 failed=0
  - pre 下无残留
  - pre2 下 2 个 key 不受影响

### TC-ADM-005 DELETE /cache/keys 缺少 prefix 返回 400

- **优先级**：P1
- **关联缺陷**：BUG-010
- **准备（Arrange）与执行（Act）**：
  1. DELETE /cache/keys 不带 prefix 参数
- **断言（Assert）**：
  - 返回 400（缺少必填参数）

### TC-ADM-006 DELETE 不存在前缀返回 deleted=0

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. DELETE keys?prefix=不存在的前缀
- **断言（Assert）**：
  - 200，deleted=0，failed=0，truncated=false

### TC-ADM-007 本地 SCAN 游标分页与 MATCH 前缀过滤（直连节点 8092）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 40 个 test 前缀 key + 5 个 noise key（分散到各属主）
  2. 直连 node-2 端口 8092，以 count=2 游标遍历 prefix=pre
  3. 同一节点以 count=1000 单页遍历作对照
- **断言（Assert）**：
  - 游标分页结果无重复、无遗漏，等于同节点单页结果
  - 结果均为前缀内 key，数量 ≥1

### TC-ADM-008 四节点本地 SCAN 并集等于集群全量 keys（8091 为 LB 入口，需绕过代理取本机视图）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 12 个 key 分布到不同分区
  2. 直连 8092/8093/8094 各 scan 一次；8091 携带 X-RT-LB-Forwarded 绕过 LB 代理取 node-1 本机视图
  3. 再经 8091 LB 入口连续 scan 16 次验证轮询覆盖各节点
  4. 合并所有结果与 /cache/keys?prefix 对比
- **断言（Assert）**：
  - scan 并集 == keys 列表集合 == 12 个 key

### TC-ADM-009 /cache/stats 聚合全部 4 个节点且关键字段齐全

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. GET /cache/stats
- **断言（Assert）**：
  - nodes 包含 node-1..node-4
  - 每节点含 started/keys/kvKeys/maxSize/lruEvictions/metrics 等字段
  - errors 为空、degraded=0

### TC-ADM-010 stats.keys 之和与 /cache/keys total 口径一致（纯 KV 场景）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 记录 stats 各节点 keys 之和 S1 与 keys?prefix=run 的 total
  2. 写 10 个 KV 后再比较增量
- **断言（Assert）**：
  - 写入后 keys total 增量=10
  - 集群 stats.keys 增量=10

### TC-ADM-011 /rt/cache/node-stats 各节点 keyCount 之和等于集群总数

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. GET /rt/cache/node-stats
  2. GET /cache/keys?limit=1 取 total
- **断言（Assert）**：
  - 所有节点 reachable=true
  - keyCount 之和 == /cache/keys total

## 命令-Keyspace

### TC-CMD-001 PING 返回 PONG

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. POST /cache/exec {command:PING}
- **断言（Assert）**：
  - 200 ok=true result=PONG

### TC-CMD-002 未知命令返回 400 UNKNOWN_COMMAND

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. exec 未知命令 FOO key
- **断言（Assert）**：
  - 400，ok=false，code=UNKNOWN_COMMAND

### TC-CMD-003 空命令/缺失 command 返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. exec body={}
  2. exec body={command:''}
  3. exec body={command:null}
- **断言（Assert）**：
  - 均返回 400，ok=false，code=INVALID_ARGUMENT

### TC-CMD-004 缺 key 参数返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. exec SET 仅 1 个参数
  2. exec HGET 仅 1 个参数
- **断言（Assert）**：
  - 均 400 INVALID_ARGUMENT

### TC-CMD-005 SET/GET 基本读写，不存在返回 null

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. SET k v
  2. GET k
  3. GET 不存在的 key
- **断言（Assert）**：
  - SET=OK，GET=v，不存在 GET=null

### TC-CMD-006 SETNX 仅首次成功且不改旧值

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. SETNX k v1
  2. SETNX k v2
  3. GET k
- **断言（Assert）**：
  - 首次 true，二次 false，值仍 v1

### TC-CMD-007 DEL 返回是否原本存在

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. DEL 不存在 key
  2. SET k
  3. DEL k
  4. DEL k
- **断言（Assert）**：
  - false → true → false

### TC-CMD-008 EXISTS 对存在/过期/不存在 key 的语义

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. EXISTS 不存在 → false
  2. SET k ttl=300 → EXISTS true
  3. 过期后 EXISTS false
- **断言（Assert）**：
  - false/true/false

### TC-CMD-009 TYPE 返回 string/hash/list/set/zset/stream/none

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 分别创建五类容器 + stream
  2. 逐个 TYPE，再对不存在 key TYPE
- **断言（Assert）**：
  - 依次返回 string/hash/list/set/zset/stream/none

### TC-CMD-010 TTL/PTTL：不存在 -2、无过期 -1、带 TTL 返回剩余值

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. TTL/PTTL 不存在 key
  2. SET 无 TTL 后 TTL/PTTL
  3. SET ttl=10s 后 TTL 约为 9~10、PTTL 在 1..10000
- **断言（Assert）**：
  - -2/-2
  - -1/-1
  - TTL∈[9,10]，PTTL∈(0,10000]

### TC-CMD-011 PERSIST 清除 TTL，返回是否实际清除

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. SET k ttl=10s
  2. PERSIST k
  3. PTTL k
  4. 再次 PERSIST k
- **断言（Assert）**：
  - 首次 true，PTTL=-1，二次 false

### TC-CMD-012 TOUCH 不改变 TTL，仅对存在 key 返回 true

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. TOUCH 不存在 key → false
  2. SET k ttl=10s → TOUCH true → PTTL 仍 ≤10000
- **断言（Assert）**：
  - false / true / TTL 不变

### TC-CMD-013 INCR/DECR/INCRBY/DECRBY 及 TTL 保留

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. INCR 新 key → 1
  2. INCRBY +9 → 10
  3. DECR → 9
  4. DECRBY 4 → 5
  5. 对带 TTL 的 key INCR 后检查 PTTL>0
- **断言（Assert）**：
  - 1/10/9/5
  - TTL 保留

### TC-CMD-014 INCR 非整数值/溢出返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. SET k abc 后 INCR → 400
  2. SET k2 字符串数字 '5' 后 INCR → 6
  3. SET k3 9223372036854775807 后 INCR → 400
- **断言（Assert）**：
  - 非整数 400 COMMAND_FAILED/INVALID_ARGUMENT
  - 字符串数字可自增
  - 溢出 400

### TC-CMD-015 INCR 目标为容器类型返回 400 WRONGTYPE 语义

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. HSET h f v 后 INCR h
- **断言（Assert）**：
  - 400，ok=false

### TC-CMD-016 CAS 成功/期望值不匹配/不存在

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. SET k v1
  2. CAS k v1 v2 → true 且 GET=v2
  3. CAS k v1 v3 → false
  4. CAS 不存在 key → false
- **断言（Assert）**：
  - true/false/false，值保持 v2

### TC-CMD-017 CAS 替换值时保留原 TTL

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. SET k v1 ttl=10s
  2. CAS k v1 v2 → true
  3. PTTL k
- **断言（Assert）**：
  - CAS 成功且 PTTL 仍为正且 ≤10000

### TC-CMD-018 CAS 数值比较：INCR 后的整数仍可被 CAS 正常比较

- **优先级**：P1
- **关联缺陷**：BUG-007
- **准备（Arrange）与执行（Act）**：
  1. SET k 10
  2. INCR k → 11
  3. CAS k 11 12
- **断言（Assert）**：
  - CAS 返回 true，GET=12（数值按值比较，不因 Integer/Long 类型差异误判）

### TC-CMD-019 MGET 多 key 跨分区保序，缺失项返回 null

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. SET a=1, b=2（不同分区）
  2. MGET [a, missing, b, a]
- **断言（Assert）**：
  - 返回 [1, null, 2, 1] 且顺序严格对应

### TC-CMD-020 MGET 单 key 存在时返回单元素列表

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. SET k v
  2. MGET k
- **断言（Assert）**：
  - [v]

### TC-CMD-021 MGET 单 key 不存在应返回 [null]

- **优先级**：P1
- **关联缺陷**：BUG-001
- **准备（Arrange）与执行（Act）**：
  1. MGET 一个不存在的 key
- **断言（Assert）**：
  - HTTP 200，result=[null]（与多 key MGET 语义一致）

### TC-CMD-022 MGET 无参数返回 400

- **优先级**：P2
- **关联缺陷**：BUG-011
- **准备（Arrange）与执行（Act）**：
  1. exec MGET args=[]
- **断言（Assert）**：
  - 400 INVALID_ARGUMENT

### TC-CMD-023 MSET 同分区成功、跨分区 409 CROSSSLOT、奇数参数 400

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 找到同一分区的 2 个 key
  2. MSET 写入并读回
  3. MSET 两个不同分区 key → 409
  4. MSET 奇数参数 → 400
- **断言（Assert）**：
  - 同分区返回 2 且值正确
  - 跨分区 409 CROSSSLOT（且不写入任何 key）
  - 奇数参数 400

### TC-CMD-024 命令名大小写不敏感

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. exec command='set' 与 command='  PiNg  '
- **断言（Assert）**：
  - 均正常执行

### TC-CMD-025 exec 请求体结构非法返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. exec args 传非数组对象
  2. exec 非 JSON body
- **断言（Assert）**：
  - 均返回 4xx，不返回 500

## Hash

### TC-HASH-001 HSET/HGET 多字段写入、覆盖与返回计数

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. HSET h f1 v1 f2 v2 返回 2
  2. HGET f1/f2
  3. HSET h f1 new 覆盖
  4. HGET f1
- **断言（Assert）**：
  - 返回 2，HGET 正确，覆盖后为新值

### TC-HASH-002 HMGET 按字段顺序返回，缺失字段为 null

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. HSET h a 1 b 2
  2. HMGET h b missing a
- **断言（Assert）**：
  - [2, null, 1]

### TC-HASH-003 HGETALL/HKEYS/HVALS/HLEN/HEXISTS 一致性

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. HSET h a 1 b 2 c 3
  2. 逐个查询上述命令
- **断言（Assert）**：
  - HGETALL={a:1,b:2,c:3}
  - HKEYS 3 个字段集合一致
  - HVALS 3 个值集合一致
  - HLEN=3
  - HEXISTS a=true、z=false

### TC-HASH-004 HDEL 多字段删除，删空后 key 自动移除

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. HSET a 1 b 2 c 3
  2. HDEL b missing 返回 1
  3. HDEL a c 返回 2
  4. EXISTS/TYPE
- **断言（Assert）**：
  - 返回 1、2
  - EXISTS=false，TYPE=none

### TC-HASH-005 不存在 Hash key 的读/删语义

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. 对不存在 key 执行 HGET/HMGET/HGETALL/HLEN/HEXISTS/HDEL
- **断言（Assert）**：
  - HGET null / HMGET [null,null] / HGETALL {} / HLEN 0 / HEXISTS false / HDEL 0

### TC-HASH-006 HSET 参数不完整返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. HSET k 缺参数
  2. HSET k f（缺 value）
  3. HSET k f1 v1 f2（奇数个参数）
- **断言（Assert）**：
  - 均返回 400 INVALID_ARGUMENT

### TC-HASH-007 异类型 key 上的 Hash 操作：读返回空/HSET 覆盖为 hash

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. SET k string
  2. HGET/HGETALL 返回 null/{}
  3. HSET k f v 后 TYPE=hash、HGET=v
- **断言（Assert）**：
  - 读不报错返回空语义
  - HSET 按当前日志模式覆盖为 hash 类型

### TC-HASH-008 Hash 命令跨入口一致（写 8091，四入口读）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 入口 8091 HSET h a 1
  2. 其余入口 HGET/HGETALL
- **断言（Assert）**：
  - 四个入口均读到 {a:1}

## List

### TC-LIST-001 LPUSH/RPUSH 顺序、LLEN、LRANGE 负索引与越界

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. RPUSH l a b c
  2. LPUSH l x y
  3. LLEN
  4. LRANGE 0 -1
  5. LRANGE -2 -1
  6. LRANGE 0 99
  7. LRANGE 5 2
- **断言（Assert）**：
  - 长度 5，顺序 y x a b c
  - 负索引返回 b c
  - 越界上界钳制返回全量
  - 空范围返回 []

### TC-LIST-002 LPOP/RPOP 顺序与 pop 空后 key 移除

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. RPUSH l a b c
  2. LPOP → a
  3. RPOP → c
  4. LPOP → b
  5. EXISTS/TYPE/LPOP
- **断言（Assert）**：
  - 依次 a/c/b
  - pop 空后 EXISTS=false，再 LPOP=null

### TC-LIST-003 LINDEX 正负索引与越界

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. RPUSH l a b c
  2. LINDEX 0/2/-1/-3/3/-4
- **断言（Assert）**：
  - a / c / c / a / null / null

### TC-LIST-004 不存在 List key 的读/弹语义

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. 对不存在 key 执行 LLEN/LRANGE/LINDEX/LPOP/RPOP
- **断言（Assert）**：
  - 0 / [] / null / null / null

### TC-LIST-005 List 命令跨入口一致（写 8091，四入口读）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 入口 8091 RPUSH l a b
  2. 四入口 LRANGE/LLEN
- **断言（Assert）**：
  - 四入口均返回 [a,b] 与长度 2

## Set

### TC-SET-001 SADD 去重计数、SCARD、SMEMBERS、SISMEMBER

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. SADD s a b c a 返回 3
  2. SADD s b d 返回 1
  3. SCARD=4
  4. SMEMBERS 集合
  5. SISMEMBER b/a?...
- **断言（Assert）**：
  - 3、1、4，成员 {a,b,c,d}，SISMEMBER b=true/z=false

### TC-SET-002 SREM 删除计数与删空后 key 移除

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. SADD s a b
  2. SREM a missing 返回 1
  3. SREM b 返回 1
  4. EXISTS
- **断言（Assert）**：
  - 1、1，删空后 EXISTS=false

### TC-SET-003 不存在 Set key 的读/删语义

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. 对不存在 key 执行 SCARD/SMEMBERS/SISMEMBER/SREM
- **断言（Assert）**：
  - 0 / [] / false / 0

### TC-SET-004 Set 命令跨入口一致（写 8091，四入口读）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. SADD s a b
  2. 四入口 SCARD/SMEMBERS
- **断言（Assert）**：
  - 均为 2 与 {a,b}

## ZSet

### TC-ZSET-001 ZADD/ZRANGE 升序、负索引、ZCARD

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. ZADD z 3 c 1 a 2 b
  2. ZCARD
  3. ZRANGE 0 -1
  4. ZRANGE 0 1
  5. ZRANGE -2 -1
  6. ZRANGE 0 99
- **断言（Assert）**：
  - ZCARD=3
  - 全量 [a,b,c]
  - [a,b]
  - [b,c]
  - [a,b,c]

### TC-ZSET-002 ZSCORE/ZRANK 与同分成员按字符串序

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. ZADD z 1 a 1 b 2 c
  2. ZSCORE a/c/missing
  3. ZRANK a/b/c/missing
- **断言（Assert）**：
  - ZSCORE 1.0/2.0/null
  - ZRANK a=0 b=1 c=2 missing=-1

### TC-ZSET-003 ZADD 更新成员分数后排序与分数同步

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. ZADD z 1 a 2 b 3 c
  2. ZADD z 10 a
  3. ZRANGE/ZSCORE a/ZRANK a/ZCARD
- **断言（Assert）**：
  - 顺序变为 [b,c,a]，ZSCORE a=10，ZRANK a=2，ZCARD 仍为 3

### TC-ZSET-004 ZRANGEBYSCORE 闭区间边界

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. ZADD z 1 a 2 b 3 c 4 d
  2. ZRANGEBYSCORE 2 3
  3. ZRANGEBYSCORE 2 2
  4. ZRANGEBYSCORE 5 9
- **断言（Assert）**：
  - [b,c]
  - [b]
  - []

### TC-ZSET-005 ZRANGEBYSCORE min>max 应返回空列表

- **优先级**：P2
- **关联缺陷**：BUG-008
- **准备（Arrange）与执行（Act）**：
  1. ZADD z 1 a
  2. ZRANGEBYSCORE z 10 1
- **断言（Assert）**：
  - HTTP 200 result=[]（Redis 语义），而非 400 错误

### TC-ZSET-006 ZREM 计数与删空后 key 移除

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. ZADD z 1 a 2 b
  2. ZREM a missing 返回 1
  3. ZREM b 返回 1
  4. EXISTS/ZCARD/ZRANK
- **断言（Assert）**：
  - 1、1，删空后 EXISTS=false，ZCARD=0，ZRANK=-1

### TC-ZSET-007 ZADD 参数非法返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. ZADD 缺参数
  2. ZADD k 1（缺 member）
  3. ZADD k 1 a 2（奇数参数）
  4. ZADD k abc a（分数非数字）
- **断言（Assert）**：
  - 均 400

### TC-ZSET-008 ZSet 命令跨入口一致（写 8091，四入口读）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. ZADD z 1 a 2 b
  2. 四入口 ZRANGE/ZSCORE
- **断言（Assert）**：
  - 均为 [a,b] / 2.0

## Stream

### TC-X-001 XADD 自动生成单调递增 ID，XRANGE 可读

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 连续 XADD 3 条自动 ID
  2. XLEN
  3. XRANGE - +
  4. 校验 ID 严格递增、字段一致
- **断言（Assert）**：
  - XLEN=3，3 条按 ID 升序，字段与写入一致

### TC-X-002 XADD 显式 ID 及回退/重复 ID 拒绝

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. XADD k 100-0 a 1
  2. XADD k 101-0 a 2
  3. XADD k 101-0 a 3（重复）
  4. XADD k 99-0 a 4（回退）
- **断言（Assert）**：
  - 前两条成功
  - 重复与回退均 400，XLEN 仍为 2

### TC-X-003 XADD 参数错误返回 400

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. XADD k（无 ID）
  2. XADD k *（无字段）
  3. XADD k * f（奇数参数）
  4. XADD k * f v MAXLEN 5 顺序错
- **断言（Assert）**：
  - 前三个 400；字段在 ID 后成对出现

### TC-X-004 XADD NOMKSTREAM 对不存在流返回 null 且不创建

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. XADD ghost NOMKSTREAM * f v
  2. XLEN/TYPE/EXISTS
- **断言（Assert）**：
  - 返回 null
  - XLEN=0，TYPE=none，EXISTS=false

### TC-X-005 XADD MAXLEN 精确裁剪（= 语义）

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. XADD k MAXLEN = 3 * f v1..v5
  2. XLEN
  3. XRANGE 字段
- **断言（Assert）**：
  - XLEN=3，仅保留最后 3 条 v2/v3/v4 之后的 v3,v4,v5

### TC-X-006 XADD MAXLEN ~ 近似裁剪后长度不超过上限且保留最新

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. XADD k MAXLEN ~ 5 * 写 20 条
  2. XLEN 与最后一条
- **断言（Assert）**：
  - XLEN ≤ 5+偏差且 ≥1，最后一条为 v20

### TC-X-007 XRANGE/XREVRANGE 范围、COUNT 与边界符号

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 写 5 条显式 ID 1-0..5-0
  2. XRANGE - + COUNT 2
  3. XRANGE 2-0 4-0
  4. XREVRANGE + - COUNT 2
  5. XREVRANGE 4-0 2-0
- **断言（Assert）**：
  - [1,2]
  - [2,3,4]
  - [5,4]
  - [4,3]

### TC-X-008 XDEL 删除条目并更新 XLEN，删除不存在 ID 返回 0

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 4 条
  2. XDEL 1-0 3-0 9-0
  3. XLEN/XRANGE
- **断言（Assert）**：
  - 返回 2，XLEN=2，剩余 2-0/4-0

### TC-X-009 XTRIM MAXLEN 精确/近似与参数校验

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 5 条
  2. XTRIM k MAXLEN 2 → 3
  3. XLEN=2
  4. XTRIM k BAD 2 → 400
- **断言（Assert）**：
  - 返回 3，XLEN=2，非法子命令 400

### TC-X-010 XINFO STREAM/GROUPS/CONSUMERS 结构

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 2 条、建组 g1、投递给 c1
  2. XINFO STREAM/GROUPS/CONSUMERS
- **断言（Assert）**：
  - STREAM length=2/groups=1 且含 firstEntry/lastEntry
  - GROUPS 含 g1 pending=1 consumers=1
  - CONSUMERS 含 c1 pending=1

### TC-X-011 XGROUP CREATE：0 起始、重复创建 false、MKSTREAM、不存在流报错

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. XGROUP CREATE 不存在流不带 MKSTREAM → 400
  2. CREATE k g1 0 MKSTREAM → true
  3. 重复 CREATE k g1 0 → false
  4. XINFO GROUPS 仅 1 个组
  5. 对已存在流 CREATE g2 0 不带 MKSTREAM → true
- **断言（Assert）**：
  - 错误 400，创建 true/false/true，仅 1 个 g1

### TC-X-012 XGROUP CREATE 支持 Redis 通配起始 ID '$'（仅消费新消息）

- **优先级**：P1
- **关联缺陷**：BUG-003
- **准备（Arrange）与执行（Act）**：
  1. 先 XADD 一条旧消息
  2. XGROUP CREATE k g $
  3. XADD 一条新消息
  4. XREADGROUP GROUP g c STREAMS k >
- **断言（Assert）**：
  - CREATE 成功
  - 只投递创建组之后的新消息（1 条）

### TC-X-013 XGROUP CREATECONSUMER / DELCONSUMER（含 pending 清理）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 建流与组 g
  2. CREATECONSUMER c1 → 1，重复 → 0
  3. 投递 2 条给 c1（PEL=2）
  4. DELCONSUMER c1 → 2，再 XINFO CONSUMERS / XPENDING
- **断言（Assert）**：
  - 创建 1/0
  - DELCONSUMER 返回 2
  - 消费者消失且 PEL 清空

### TC-X-014 XGROUP DESTROY 删除消费组

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 建流+组 g
  2. DESTROY g → true
  3. 再次 DESTROY → false
  4. XINFO GROUPS=[]
- **断言（Assert）**：
  - true/false，组列表为空

### TC-X-015 XREAD 标准参数（STREAMS key id）读取消息

- **优先级**：P0
- **关联缺陷**：BUG-002
- **准备（Arrange）与执行（Act）**：
  1. 写 2 条消息
  2. exec XREAD STREAMS k 0
  3. exec XREAD COUNT 1 STREAMS k 0
- **断言（Assert）**：
  - 200 且返回 2 条/1 条消息（标准 Redis 参数顺序，不应要求额外占位参数）

### TC-X-016 XREAD 数据面语义（COUNT/$ 只读新消息，以兼容占位参数调用）

- **优先级**：P2
- **准备（Arrange）与执行（Act）**：
  1. 写 2 条
  2. XREAD <占位> COUNT 1 STREAMS k 0 返回 1 条
  3. XREAD <占位> STREAMS k $ 返回 []
  4. XADD 新消息
  5. XREAD <占位> STREAMS k $ 仍以 $ 为基准?
- **断言（Assert）**：
  - COUNT 生效；'$' 只返回之后新增的消息

### TC-X-017 XREAD BLOCK 被后续 XADD 唤醒

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 对已有流以 $ 为起点 XREAD BLOCK 5000（占位参数）
  2. 800ms 后另一线程 XADD
  3. 检查调用耗时与返回内容
- **断言（Assert）**：
  - 阻塞约 0.8s 后被唤醒并返回新消息，而非等待满 5s 或空返回

### TC-X-018 XREAD BLOCK 超时后不应对不存在的 key 残留幽灵流

- **优先级**：P1
- **关联缺陷**：BUG-005
- **准备（Arrange）与执行（Act）**：
  1. 对不存在 key 执行 XREAD BLOCK 300（占位参数）
  2. 超时后检查 TYPE/EXISTS/XLEN/keys 列表
- **断言（Assert）**：
  - key 仍不存在：TYPE=none、EXISTS=false，且不出现在 stats.streams 中

### TC-X-019 XREADGROUP '>' 投递新消息，再次读取为空，COUNT 生效

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 写 3 条，建组 g
  2. XREADGROUP GROUP g c1 COUNT 2 STREAMS k > → 2 条
  3. 再次 > → 1 条
  4. 第三次 > → []
- **断言（Assert）**：
  - 依次 2/1/0 条，且字段一致

### TC-X-020 XREADGROUP PEL 模式（id=0）重投递并递增 deliveryCount

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 写 1 条，建组 g，投递给 c1
  2. XREADGROUP ... STREAMS k 0 → 再次返回该条
  3. XPENDING 详细查 deliveryCount
- **断言（Assert）**：
  - 重投递返回 1 条
  - deliveryCount=2

### TC-X-021 XACK 确认后 XPENDING 概要/详细均减少

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 写 2 条，建组 g，投递给 c1
  2. XPENDING 概要 total=2
  3. XACK 第一条 → 1
  4. XPENDING 概要/详细 total=1、条目为第二条
  5. XACK 不存在 ID → 0
- **断言（Assert）**：
  - total 2→1，entries 只含第二条，重复 ACK=0

### TC-X-022 XPENDING IDLE 过滤在概要形式中同样生效

- **优先级**：P1
- **关联缺陷**：BUG-004
- **准备（Arrange）与执行（Act）**：
  1. 写 2 条、建组、投递给 c1
  2. 立即 XPENDING k g IDLE 60000（概要形式）
  3. 再 XPENDING k g IDLE 60000 - + 10 c1（详细形式）
- **断言（Assert）**：
  - 消息 idle 远小于 60s：概要 total 应为 0，与详细形式一致、consumers 不含待确认计数

### TC-X-023 XCLAIM 转移 PEL 所有权（minIdle=0 成功，idle 不足不转移）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 1 条、建组、投递给 c1
  2. XCLAIM k g c2 60000 id（idle 不足）→ []
  3. XCLAIM k g c2 0 id → 返回 1 条且 consumer=c2、deliveryCount=2
  4. XPENDING 详细 c1 total=0，c2 total=1
- **断言（Assert）**：
  - idle 不足不转移
  - minIdle=0 转移成功，计数 +1，归属 c2

### TC-X-024 XAUTOCLAIM 自动认领、count 限制与 nextCursor

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 3 条、建组、投递给 c1
  2. XAUTOCLAIM k g c2 0 - COUNT 2
  3. 校验返回 2 条、cursor 非空且 <MAX
  4. 再次 XAUTOCLAIM 从 cursor 继续认领剩余 1 条
- **断言（Assert）**：
  - 首次 2 条、cursor 指向第 3 条
  - 第二次 1 条、cursor=MAX
  - PEL 全部归属 c2

### TC-X-025 XREADGROUP BLOCK 等待新消息并在 XADD 后唤醒

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 建流与组 g（无待消费消息）
  2. 线程内 XREADGROUP GROUP g c BLOCK 5000 STREAMS k >
  3. 800ms 后 XADD 新消息
  4. 校验阻塞耗时与返回内容
- **断言（Assert）**：
  - 约 0.8s 被唤醒并返回新消息 1 条

### TC-X-026 同一 key 不能同时作为 KV 与 Stream 两种类型存在

- **优先级**：P2
- **关联缺陷**：BUG-006
- **准备（Arrange）与执行（Act）**：
  1. PUT k kvval（字符串）
  2. 对同名 key 执行 XADD k * a b
- **断言（Assert）**：
  - XADD 应拒绝（WRONGTYPE/400）或覆盖为 stream 且 GET 不再返回字符串；不得同时存在两种值

### TC-X-027 REST GET 对存在的 Stream key 语义一致（不静默 404）

- **优先级**：P2
- **关联缺陷**：BUG-009
- **准备（Arrange）与执行（Act）**：
  1. XADD k * f v
  2. /cache/keys 列出该 key
  3. GET /cache/{key}
- **断言（Assert）**：
  - GET 返回 200（含类型/摘要）或明确 4xx 说明类型不支持；不应返回与不存在相同的 404

### TC-X-028 REST DELETE 可删除 Stream key，TTL=-1 永不过期

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. XADD k
  2. TTL → -1
  3. DELETE /cache/{key} → 204
  4. XLEN/TYPE/keys
- **断言（Assert）**：
  - TTL=-1
  - DELETE 204
  - 删除后 XLEN=0、TYPE=none、不在 keys 列表

## 集群路由

### TC-CL-001 placement lookup 属主与 key 分布/读写路由一致

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 取 10 个 key，逐个 /rt/placement/CACHE/lookup 记录 ownerNode/partition
  2. 写入后检查 /rt/cache/node-stats 与 lookup owner 统计一致（不校验精确值，仅路由可达）
- **断言（Assert）**：
  - 每个 key partition ∈ [0,4096)、ownerNode ∈ node-1..4、epoch>0
  - 跨入口读取均成功

### TC-CL-002 MGET 跨节点多 key 并行读取保序

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 写 20 个不同 key 的值（值含下标）
  2. 从 4 个入口分别 MGET 全部 key（打乱顺序）
- **断言（Assert）**：
  - 每次返回列表长度 20 且值与提交顺序严格一致

### TC-CL-003 Hash/List/Set/ZSet 构造与读取跨入口一致

- **优先级**：P0
- **准备（Arrange）与执行（Act）**：
  1. 在 8091 构造 4 种容器
  2. 在 8092/8093/8094 校验成员与长度
- **断言（Assert）**：
  - 四入口读取结果一致

### TC-CL-004 /cache/keys 从四个入口查询结果完全一致

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 15 个 key
  2. 四入口分别 keys?prefix=&limit=1000
- **断言（Assert）**：
  - 四入口 total 与 key 列表完全一致

### TC-CL-005 写后读：入口 A 写，其余入口立即可读（强一致）

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 依次从 4 个入口写入新值并立即从其他 3 个入口读取
- **断言（Assert）**：
  - 12 次跨入口读取均立即读到最新值

### TC-CL-006 SCAN 为节点本地视图：直连节点+LB 入口多次调用并集等于全量

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. 写 30 个 key
  2. 直连 8092-8094 各 scan 一次，8091（LB 入口）连续 scan 16 次并取并集
  3. 对比 /cache/keys 全量
- **断言（Assert）**：
  - 并集=30 个 key
  - keys total=30

### TC-CL-008 LB 入口 8091 分发 /cache/** 请求到多节点（round-robin），数据结果一致

- **优先级**：P1
- **准备（Arrange）与执行（Act）**：
  1. GET /rt/lb/config 确认 LB enabled、entryNodeId=node-1、/cache/** 前缀
  2. 写 20 个 key 后连续 16 次通过 8091 GET 同一 key
  3. 连续 16 次通过 8091 调 /cache/scan 取本地视图
- **断言（Assert）**：
  - LB 配置 enabled=true、entryNodeId=node-1、含 /cache/**
  - 16 次 GET 全部 200 且值一致
  - 16 次 scan 至少出现 2 种不同本地视图（证明分发到多节点）

### TC-CL-007 错误路径：未知能力/不存在的 placement lookup 返回 4xx

- **优先级**：P1
- **关联缺陷**：BUG-012
- **准备（Arrange）与执行（Act）**：
  1. GET /rt/placement/NOPE/lookup?key=x
  2. GET /rt/placement/CACHE/lookup 缺 key
- **断言（Assert）**：
  - 均返回 400（不 500）
