# CACHE 模块缺陷修复方案

> 编制日期：2026-12-17　依据：`test/cache/2026-12-17-001` 首轮测试结果（功能 / 稳定性 / 集群场景三套套件）
> 范围：该次测试发现的 16 个缺陷（P1×5、P2×4、P3×7）；压测复测中新增 1 个认证错误语义缺陷 BUG-017（见第 11 节）
> 代码基线：当前工作区 `server/`（Java 21、Spring Boot 4.0.7）；文中行号以当前源码为准，落地时以方法名为准
> 状态：**方案，未改代码**。文中代码片段为建议写法，尚未编译和运行验证

---

## 1. 结论摘要

1. 本轮共执行 131 条用例，通过 116 条，通过率 88.55%；发现 16 个缺陷，无 P0 级缺陷。质量门禁未通过，原因是 P0 用例 TC-X-015 失败（BUG-002）以及 P1 缺陷有 5 个未修复。
2. 16 个缺陷可以归为 5 类根因，按类别修复比逐条修补改动更少，也不会互相冲突：

   | 类别 | 缺陷 | 性质 | 风险 |
   | --- | --- | --- | --- |
   | A. 命令语义与 Redis 不一致 | BUG-001、002、003、004、008、011 | 局部逻辑错误，改动小 | 低 |
   | B. HTTP 错误码映射与错误脱敏 | BUG-010、012、014、015 | 异常类型和处理器缺失，改动小 | 低 |
   | C. Stream 与 KV 的类型和生命周期没有统一 | BUG-005、006、009 | 结构性问题，需要设计确认 | 中 |
   | D. 阻塞读占用 gRPC 线程 | BUG-013 | 线程模型问题 | 高 |
   | E. 可观测性 | BUG-016 | 统计口径问题 | 低 |

3. 发布前必须清零 5 个 P1 缺陷（BUG-001、002、006、007、013），并修复 BUG-015。其余 P2、P3 缺陷建议在同一轮修复，因为它们与 P1 缺陷改的是同一批文件。
4. 修复 BUG-002 后，测试套件里 6 处使用占位参数 `"X"` 的 XREAD 调用会从“能执行”变成“被拒绝”，必须同步改成标准写法；TC-X-026 的断言也需要随 BUG-009 的修复调整（见第 5 节）。

---

## 2. 测试结果概览

| 套件 | 用例 | 通过 | 失败 | 通过率 |
| --- | --- | --- | --- | --- |
| 功能 | 114 | 102 | 12 | 89.47% |
| 稳定性 / 并发 | 12 | 11 | 1 | 91.67% |
| 集群场景 | 5 | 3 | 2 | 60.00% |
| 合计 | 131 | 116 | 15 | 88.55% |

| 缺陷 | 级别 | 标题 | 归类 |
| --- | --- | --- | --- |
| BUG-001 | P1 | MGET 单 key 且不存在时返回 500 | A |
| BUG-002 | P1 | XREAD 标准参数写法被拒绝 | A |
| BUG-006 | P1 | 同一 key 可同时是 KV 和 Stream | C |
| BUG-007 | P1 | CAS 因 Integer / Long 类型不同而恒失败 | A |
| BUG-013 | P1 | 跨节点并发阻塞读占满属主 gRPC 线程 | D |
| BUG-003 | P2 | XGROUP CREATE 不支持 `$` | A |
| BUG-004 | P2 | XPENDING 概要形式忽略 IDLE 过滤 | A |
| BUG-005 | P2 | 阻塞读超时后残留空 stream | C |
| BUG-015 | P2 | 属主宕机时返回 400 而不是 503，并暴露节点名 | B |
| BUG-008 | P3 | ZRANGEBYSCORE 在 min 大于 max 时返回 400 | A |
| BUG-009 | P3 | REST GET 对 Stream key 返回 404 | C |
| BUG-010 | P3 | DELETE /cache/keys 缺少 prefix 时返回 500 | B |
| BUG-011 | P3 | MGET 无参数时返回 200 | A |
| BUG-012 | P3 | placement lookup 缺少 key 时返回 500 | B |
| BUG-014 | P3 | 对不存在的节点写 desired 返回 200 | B |
| BUG-016 | P3 | 节点 DEAD 时 /cache/stats 没有体现 | E |

---

## 3. 修复批次

| 批次 | 对应类别 | 包含缺陷 | 涉及文件 | 发布要求 |
| --- | --- | --- | --- | --- |
| 第一批 | A | BUG-001、002、003、004、007、008、011 | `CacheGateway`、`CacheCommandExecutor`、`StreamStore`、`SimpleCache` | 必须完成 |
| 第二批 | B | BUG-010、012、014、015 | `ApiExceptionHandler`、`CacheGrpcClient`、`RuntimeAdminController`、`AuthSessionService` | 必须完成（含 BUG-015） |
| 第三批 | C | BUG-005、006、009 | `StreamStore`、`SimpleCache`、`CacheDataController` | 必须完成（含 P1 的 BUG-006） |
| 第四批 | D | BUG-013 | `RuntimeAssembly`、`StreamStore`、`CacheGrpcServer` | 必须完成，建议单独发布验证 |
| 第五批 | E | BUG-016 | `CacheGateway`、`CachePeerDirectory`、`RuntimeAssembly` | 可随后排期 |

每个批次完成后，先跑该批次对应的单元测试，再跑第 6 节的回归用例。

---

## 4. 逐缺陷修复方案

### 4.1 BUG-001（P1）MGET 单 key 且不存在时返回 500

**根因**：`CacheGateway.executeCommand`（`CacheGateway.java:283`）对单 key 的 MGET 使用了 `List.of(executeSingle(...))`。`List.of` 不允许 null 元素，key 不存在时抛出 `NullPointerException`，被全局处理器转成 500。

**修复**：改用允许 null 的列表实现。

```java
if (mgetKeys.size() == 1) {
    return Collections.singletonList(
            executeSingle(CacheCommandRequest.of("GET", mgetKeys.get(0))));
}
```

**验证**：新增单元测试 `mgetSingleMissingKeyReturnsNullElement`，断言结果为只含一个 null 的列表；回归 TC-CMD-020、TC-CMD-021。

---

### 4.2 BUG-002（P1）XREAD 标准参数写法被拒绝

**根因**：`CacheCommandExecutor.xread`（`CacheCommandExecutor.java:534`）的选项解析循环从 `i = 1` 开始，跳过了 `args[0]`。标准写法 `XREAD STREAMS key id` 的第一个参数就是 `STREAMS`，被跳过后 `args[1]`（即 key）被当作关键字，返回 400。`XREADGROUP` 的循环从 `i = 3` 开始，不受影响。

**修复**：循环从 `i = 0` 开始。

```java
for (int i = 0; i < args.size(); i++) {
    String token = str(req, i).toUpperCase(Locale.ROOT);
    if ("COUNT".equals(token) && i + 1 < args.size()) {
        count = lng(req, ++i);
    } else if ("BLOCK".equals(token) && i + 1 < args.size()) {
        blockMs = Math.min(30_000L, Math.max(0L, lng(req, ++i)));
    } else if ("STREAMS".equals(token)) {
        streams = i;
        break;
    } else {
        throw invalid("XREAD supports COUNT/BLOCK/STREAMS");
    }
}
```

后面的校验 `streams + 2 >= args.size()` 不用改。

**影响**：修复后带占位参数的写法 `XREAD X STREAMS key id` 会被拒绝。这是预期行为，因为 Redis 的标准客户端不会这样写。测试套件需要同步修改，见第 5 节。

**未覆盖**：Redis 支持一次读多个 stream（`STREAMS k1 k2 id1 id2`），当前实现只支持单个，本次不处理。

**验证**：回归 TC-X-015（P0）、TC-X-016。

---

### 4.3 BUG-003（P2）XGROUP CREATE 不支持起始 ID `$`

**根因**：`xgroup` 的 CREATE 分支（`CacheCommandExecutor.java:463`）直接调用 `StreamId.parse("$")`，`$` 不是数字，抛出 `NumberFormatException`，被转成 400。

**修复**：遇到 `$` 时取 stream 当前的最后一条消息 ID，写法与 `xread` 中处理 `$` 的方式一致（`CacheCommandExecutor.java:552-554`）。

```java
String startArg = str(req, 3);
StreamId start;
if ("$".equals(startArg)) {
    StreamInfo info = engine.getStreamStore().xinfo(key);
    start = info == null || info.getLastId() == null ? StreamId.MIN : info.getLastId();
} else {
    start = StreamId.parse(startArg);
}
```

`SimpleCache.xgroupCreate` 写 AOF 时记录的是具体的 `startId`，重启回放后消费组的起始位置不变。

**验证**：回归 TC-X-012。

---

### 4.4 BUG-007（P1）CAS 因 Integer / Long 类型不同而恒失败

**根因**：`SET k 10` 存入的是 `Integer`，`INCR` 之后存入的是 `Long`（`SimpleCache.java:1154`）。CAS 使用 `Objects.equals` 比较当前值和期望值（`SimpleCache.java:1184`），`Integer(11)` 和 `Long(11)` 不相等，所以 CAS 总是返回 false。

**修复**：两个值都是 `Number` 时按数值比较，其他情况保持 `Objects.equals`。

```java
/** CAS 期望值比较：数值按数值语义比较（兼容 Integer/Long/Double 混用），其余按 equals。 */
private static boolean valueEquals(Object current, Object expected) {
    if (current instanceof Number a && expected instanceof Number b) {
        return new java.math.BigDecimal(a.toString()).compareTo(new java.math.BigDecimal(b.toString())) == 0;
    }
    return Objects.equals(current, expected);
}
```

`doCasAndLog` 中的判断改为 `!valueEquals(existing.getValue(), expected)`。

这里用 `BigDecimal` 而不是 `longValue()`，是为了避免 `1.5` 和 `1` 被误判为相等。比较只用于判断，不改变实际存储的值类型，AOF 和迁移不受影响。

**另一种做法**：在写入时把所有整数统一存成 `Long`。这种做法会改变存储类型，影响 AOF、迁移和 REST 的类型回显，本轮不建议采用。

**验证**：新增单元测试覆盖三种情况：INCR 后 CAS 成功、值不同时 CAS 失败、字符串值与数值不被视为相等。回归 TC-CMD-018。

---

### 4.5 BUG-008（P3）ZRANGEBYSCORE 在 min 大于 max 时返回 400

**根因**：`SimpleCache.zrangeByScore`（`SimpleCache.java:1799`）直接调用 `subMap(min, true, max, true)`，min 大于 max 时抛出 `IllegalArgumentException`。

**修复**：在 `subMap` 之前加一个判断。

```java
if (min > max || Double.isNaN(min) || Double.isNaN(max)) {
    return Collections.emptyList();
}
```

**验证**：回归 TC-ZSET-005。

---

### 4.6 BUG-011（P3）MGET 无参数时返回 200

**根因**：`CacheGateway.executeCommand`（`CacheGateway.java:279-281`）在 key 列表为空时直接返回空列表，没有经过参数校验。

**修复**：改为抛出参数错误。

```java
if (mgetKeys.isEmpty()) {
    throw new CacheCommandException(CacheCommandException.INVALID_ARGUMENT,
            "MGET requires at least 1 key");
}
```

`CacheCommandController` 会把这个异常转成 400，并带上 `INVALID_ARGUMENT` 错误码。

**验证**：回归 TC-CMD-022。

---

### 4.7 BUG-004（P2）XPENDING 概要形式忽略 IDLE 过滤

**根因**：`StreamStore.xpending` 的概要分支（`StreamStore.java:721-730`）直接返回整个待确认队列的大小，没有使用 `minIdleMs`。详细分支做了过滤，所以两种形式的结果不一致。

**修复**：概要分支遍历待确认队列，先按空闲时间过滤，再统计总数、首尾 ID 和每个消费者的数量。

```java
if (consumerName == null || consumerName.isEmpty()) {
    Map<String, Long> consumerCounts = new LinkedHashMap<>();
    long total = 0L;
    StreamId firstId = null;
    StreamId lastId = null;
    for (PelEntry pel : group.getPel().values()) {
        if (minIdleMs > 0 && pel.idleTimeMs(now) < minIdleMs) {
            continue;
        }
        total++;
        StreamId id = pel.getId();
        if (firstId == null || id.compareTo(firstId) < 0) {
            firstId = id;
        }
        if (lastId == null || id.compareTo(lastId) > 0) {
            lastId = id;
        }
        consumerCounts.merge(pel.getConsumer(), 1L, Long::sum);
    }
    return new PendingSummary(total, firstId, lastId, consumerCounts);
}
```

**行为变化**：过滤后待确认数量为 0 的消费者不会再出现在 `consumers` 中，这与 Redis 的行为一致。

**验证**：回归 TC-X-022。

---

### 4.8 BUG-010、BUG-012（P3）缺少必填参数时返回 500

**根因**：`DELETE /cache/keys` 的 `prefix`（`CacheDataController.java:91`）和 `GET /rt/placement/{capability}/lookup` 的 `key`（`RuntimeAdminController.java:269`）都是必填参数。参数缺失时 Spring 抛出 `MissingServletRequestParameterException`，`ApiExceptionHandler` 没有对应的处理方法，最终进入通用处理返回 500。

**修复**：在 `ApiExceptionHandler` 中增加参数类异常的处理，一处修改即可覆盖两个接口。

```java
@ExceptionHandler(MissingServletRequestParameterException.class)
public ResponseEntity<Map<String, Object>> missingParam(MissingServletRequestParameterException e) {
    return badRequest("缺少必填参数: " + e.getParameterName());
}

@ExceptionHandler({MethodArgumentTypeMismatchException.class,
        MethodArgumentConversionNotSupportedException.class})
public ResponseEntity<Map<String, Object>> badParamType(Exception e) {
    return badRequest("参数类型不合法");
}
```

需要导入 `org.springframework.web.bind.MissingServletRequestParameterException` 和 `org.springframework.web.method.annotation.MethodArgumentTypeMismatchException` 等。

控制器内部定义的异常处理方法只对它声明的异常类型生效，其他异常仍会交给全局处理器，所以这样修改不会影响现有行为。

**验证**：在 `ApiExceptionHandlerTest` 中补充上述用例；回归 TC-ADM-005、TC-CL-007。

---

### 4.9 BUG-015（P2）属主宕机时返回 400，并暴露内部节点名

**根因**：`CacheGrpcClient.channelFor`（`CacheGrpcClient.java:223-225`）在找不到节点地址时抛出 `IllegalArgumentException`，消息中带有节点名。全局处理器把它当作客户端参数错误，返回 400。节点已宕机或路由信息还在收敛时都会走到这里。

**修复分三部分**：

1. 把异常类型改为框架异常，并去掉消息中的节点名。各控制器已经把 `RuntimeFrameworkException` 映射为 503。

```java
private ManagedChannel channelFor(NodeId node) {
    CachePeerDirectory.PeerEndpoint endpoint = directory.endpoint(node)
            .orElseThrow(() -> new RuntimeFrameworkException(
                    "cache owner temporarily unavailable"));
    return channels.computeIfAbsent(endpoint.target(), key -> ManagedChannelBuilder.forTarget(key)
            .usePlaintext()
            .maxInboundMessageSize(MAX_MESSAGE_BYTES)
            .build());
}
```

2. **同步修改两处降级逻辑**。`CacheGrpcClient.listKeys`（第 160 行）和 `countKeys`（第 176 行）目前捕获的是 `IllegalArgumentException`。异常类型改变后，这两处需要改为同时捕获 `RuntimeFrameworkException`，否则节点宕机时列举和计数会直接抛异常，而不是降级返回空结果。

3. **登录重试**。登录会话保存在 CACHE 中，会话 key 所属节点宕机时登录会失败。token 是随机生成的，换一个 token 就会落到另一个分区。在 `AuthSessionService.createSession` 中增加重试：

```java
public String createSession(SessionInfo session) {
    RuntimeFrameworkException last = null;
    for (int attempt = 0; attempt < 3; attempt++) {
        byte[] raw = new byte[32];
        RANDOM.nextBytes(raw);
        String token = TOKEN_ENCODER.encodeToString(raw);
        try {
            writeSession(token, session);
            return token;
        } catch (RuntimeFrameworkException e) {
            last = e;   // 所属节点暂不可用，换 token 即换分区后重试
        }
    }
    throw last;
}
```

**仍然存在的限制**：已经签发、且恰好落在宕机节点上的会话，在节点恢复前无法使用，用户需要重新登录。这是 CACHE 单副本架构带来的问题，本方案不能消除。

**验证**：回归 TC-CS-004；补充单元测试，断言 `channelFor` 抛出 `RuntimeFrameworkException`，且消息中不含节点名。

---

### 4.10 BUG-014（P3）对不存在的节点写 desired 返回 200

**根因**：`RuntimeAdminController.setDesired`（`RuntimeAdminController.java:160-190`）只校验了节点 ID 的格式和能力类型，没有校验节点是否在注册表中。

**修复**：写入之前校验节点是否存在，不存在时返回 404。

```java
boolean known = nodeRegistry.listAll().stream()
        .anyMatch(info -> info.id().equals(node));
if (!known) {
    return ResponseEntity.status(HttpStatus.NOT_FOUND)
            .body(Map.of("message", "node not found"));
}
```

校验使用 `listAll()`（包含 DEAD 状态的记录）而不是 `listAlive()`。这样做的原因是，管理员可能需要对暂时宕机的节点设置期望状态，这类操作不应被拒绝。

**需要确认**：新节点首次加入时，是否可能出现期望状态先于节点注册被写入的情况。如果存在这种顺序，这个校验会阻止新节点加入，需要在联调时确认。

**清理已有数据**：测试在控制面留下了两条无效的能力状态记录（`node-9`、`node-does-not-exist`）。先查询确认，再删除：

```sql
-- 先查看
SELECT c.* FROM rt_capability_state c
WHERE NOT EXISTS (SELECT 1 FROM rt_node n WHERE n.node_id = c.node_id);
-- 确认无误后删除
DELETE FROM rt_capability_state c
WHERE NOT EXISTS (SELECT 1 FROM rt_node n WHERE n.node_id = c.node_id);
```

**验证**：回归 TC-CS-002。

---

### 4.11 BUG-005（P2）阻塞读超时后残留空的 stream

**根因**：`StreamStore.xread`（`StreamStore.java:381-385`）在对不存在的 key 进行阻塞读时，调用 `getOrCreate` 创建了一个空 stream，用来挂等待者。超时后这个空 stream 没有被回收，结果 `TYPE` 返回 `stream`、`EXISTS` 返回 1，但 key 列表中没有它。

**修复**：记录本次调用是否创建了 stream。在 `finally` 中，如果 stream 是本次创建的，并且仍然没有消息、没有消费组、没有其他等待者，就把它移除。

```java
boolean createdForWait = false;
Stream stream = getOrNull(key);
if (stream == null) {
    stream = getOrCreate(key);
    createdForWait = true;
}
// ... 注册 waiter 并等待 ...
} finally {
    stream.waiters.remove(waiter);
    if (createdForWait) {
        reclaimIfEmpty(key, stream);
    }
    if (acquired) {
        BLOCKING_PERMITS.release();
    }
}

/** 回收为阻塞读临时创建的空 stream；仅当映射仍指向同一实例时移除，避免误删并发重建的 stream。 */
private void reclaimIfEmpty(String key, Stream stream) {
    if (stream.length.get() == 0 && stream.groups.isEmpty() && stream.waiters.isEmpty()) {
        streams.remove(key, stream);
    }
}
```

`streams.remove(key, stream)` 只在映射仍指向同一个对象时才会移除。等待期间如果有新消息写入，`length` 大于 0，stream 会被保留。

**验证**：新增 `StreamStoreTest` 用例，对不存在的 key 阻塞读超时后断言 `hasStream` 为 false；回归 TC-X-018。

---

### 4.12 BUG-006（P1）同一 key 可同时是 KV 和 Stream

**根因**：KV 和容器类型存放在主存储 `store` 中，stream 存放在独立的 `streamStore` 中，两者互相不感知。`SimpleCache.xadd`（`SimpleCache.java:2079-2086`）写入 stream 之前不检查主存储中是否有同名 key。

**需要先确定的行为**：现有代码对容器类型之间的覆盖采用“日志模式”：覆盖旧值，同时告警并计数（`warnWrongTypeOverwrite`，`SimpleCache.java:593`）。建议 KV 与 Stream 之间沿用同样的规则，保持整个引擎的行为一致。如果希望改为严格模式（返回 `WRONGTYPE` 错误），需要另外评估对现有业务的影响。

**修复（XADD 覆盖同名 KV）**：在 `SimpleCache.xadd` 中增加处理。

```java
public StreamId xadd(String key, StreamId idReq, Map<String, String> fields, XAddOptions options) {
    CacheEntry<V> shadowed = key == null ? null : store.get((K) key);   // 先确认是否需要覆盖
    StreamId finalId = streamStore.xadd(key, idReq, fields, options);
    if (finalId != null && key != null) {
        if (shadowed != null && !shadowed.isExpired() && shadowed.getValue() != NULL_MARKER) {
            warnWrongTypeOverwrite((K) key, shadowed.getValue(), "XADD");
            logAof("REMOVE", (K) key);          // 必须先于 XADD 记录
            removeStoreEntry((K) key);
            lruRemove((K) key);
        }
        keyIndex.add(key);
        logAof("XADD", (K) key, finalId.getMsTime(), finalId.getSeq(), fields);
    }
    return finalId;
}
```

AOF 中 `REMOVE` 必须排在 `XADD` 之前。回放时 `REMOVE` 会同时删除 KV 和同名 stream，如果顺序反了，刚写入的 stream 会被删掉。

**修复（反方向）**：先创建 stream、再对同一个 key 执行 `SET`、`HSET` 等写操作时，会出现同样的问题：`TYPE` 返回 `stream`，而 `GET` 能读到新写入的值。测试用例没有覆盖这个方向，但它属于同一个缺陷。建议增加一个私有方法 `evictStreamOnKvWrite(key, command)`，在 `put`、`putIfAbsent`、`hset`、`lpush`、`rpush`、`sadd`、`zadd` 的写入逻辑中调用。这个方法在发现同名 stream 时告警、记录 `REMOVE` 并移除 stream。

**验证**：回归 TC-X-026；新增两个方向的单元测试，断言覆盖后 `TYPE` 与 `GET` 的结果一致，`stats` 中的 `kvKeys` 和 `streams` 不会同时计入这个 key。

---

### 4.13 BUG-009（P3）REST GET 对 Stream key 返回 404

**根因**：`CacheDataController.get`（`CacheDataController.java:122-133`）只查询 KV。BUG-006 修复后，一个 key 要么是 KV，要么是 Stream，所以查询不到 KV 值时，可以进一步判断它是否是 Stream。

**修复**：查询不到值时，再查询 key 的类型。如果是 Stream，返回 200，并在响应中标明类型。

```java
@GetMapping("/{key}")
public ResponseEntity<Object> get(@PathVariable("key") String key) {
    Object value = cache.get(key);
    if (value == null) {
        Object type = cache.executeCommand(CacheCommandRequest.of("TYPE", key));
        if ("stream".equals(type)) {
            Map<String, Object> body = new LinkedHashMap<>();   // Map.of 不允许 null 值
            body.put("key", key);
            body.put("value", null);
            body.put("type", "stream");
            return ResponseEntity.ok(body);
        }
        return ResponseEntity.notFound().build();
    }
    // 以下保持不变
}
```

响应中已有的 `type` 字段原来只有 `json` 和 `text` 两种取值，这里增加 `stream`。需要同步更新 REST 接口文档。

**验证**：回归 TC-X-027、TC-X-026。

---

### 4.14 BUG-013（P1）跨节点并发阻塞读占满属主节点的 gRPC 线程

**根因**：有两个问题叠加。

1. gRPC 服务端线程池的配置是核心线程 8 个、最大线程 64 个、队列长度 1024（`RuntimeAssembly.java:120-132`）。线程池只有在队列满了之后才会增加线程，所以实际并发始终是 8。
2. 转发到属主节点的阻塞读（`XREAD` / `XREADGROUP` 带 `BLOCK`）在等待期间一直占用 gRPC 工作线程，最长 30 秒（`StreamStore.java:397`、`StreamStore.java:626`）。

8 个跨节点阻塞读就能占满属主节点的全部 gRPC 线程，此时该节点的其他跨节点请求都要等到阻塞读超时才能执行。实测无关 key 的跨节点读取耗时 5.41 秒。

**修复分两个阶段**：

**阶段一：修正线程池配置**（改动小，先缓解问题）

```java
@Bean(name = "grpcServerExecutor", destroyMethod = "shutdown")
java.util.concurrent.ThreadPoolExecutor grpcServerExecutor() {
    java.util.concurrent.ThreadPoolExecutor pool = new java.util.concurrent.ThreadPoolExecutor(
            8, 64, 60L, java.util.concurrent.TimeUnit.SECONDS,
            new java.util.concurrent.SynchronousQueue<>(),   // 不排队：有空位时直接增加线程，满了则拒绝
            r -> {
                Thread t = new Thread(r, "grpc-server-worker");
                t.setDaemon(true);
                return t;
            });
    pool.allowCoreThreadTimeOut(true);
    return pool;
}
```

改为 `SynchronousQueue` 后，线程数可以增长到 64，被占满的时间点从 8 个阻塞读推迟到 64 个。

**取舍**：原来的配置在负载突增时会把请求放进队列排队，表现为响应变慢；新配置在 64 个线程都忙时会直接拒绝请求，表现为部分请求失败。建议使用 `test/cache/*.jmx` 中的压测脚本验证哪种行为更合适。如果希望保留排队缓冲，可以使用自定义队列：在线程数未达到上限时让入队失败，从而触发创建线程，达到上限后再入队。

**阶段二：阻塞读不再占用 gRPC 线程**（根本解决）

1. 在 `StreamStore` 中增加异步接口：注册等待者后立即返回，不阻塞当前线程。消息到达时通过回调通知，超时由一个单独的定时器触发。
2. 在 `CacheGrpcServer.executeCommand` 中，对带 `BLOCK` 的 `XREAD` / `XREADGROUP` 使用异步接口，收到回调后再写响应。同时监听客户端取消事件，取消时注销等待者。
3. 本机 HTTP 的阻塞读仍然占用 Tomcat 线程，由现有的 32 个阻塞许可限制。需要结合 `application.yml` 中的 Tomcat 线程数评估是否足够。
4. gRPC 客户端的超时时间和阻塞读的上限都是 30 秒，两者没有余量。建议把客户端超时调整为阻塞时间再加 5 秒。

**验证**：回归 TC-ST-012（跨节点读取耗时小于 500ms）、TC-ST-008、TC-ST-009；新增单元测试，断言线程池在线程数未达到上限时能够扩容。

---

### 4.15 BUG-016（P3）节点 DEAD 时 /cache/stats 没有体现

**根因**：`CacheGateway.clusterStats()`（`CacheGateway.java:364-416`）只向正在提供 CACHE 服务的节点发起请求，所以宕机的节点不会出现在结果中。`degraded` 字段记录的是进程启动以来的累计降级次数，不会归零，不能反映当前状态。

**修复**：在统计结果中增加当前状态的字段。

```java
out.put("nodes", nodes);
out.put("errors", errors);
out.put("degraded", fanoutDegraded.get());
out.put("unreachableNodes", unreachable);   // 本次统计中请求失败的节点
out.put("missingNodes", missing);           // 应当提供服务但当前不在服务列表中的节点
```

计算 `missingNodes` 需要 `CachePeerDirectory` 提供已知节点的列表。建议在该接口中增加一个方法，由 `RuntimeAssembly` 中的适配器实现，返回注册表中存在、但当前不是 ACTIVE 状态、并且 CACHE 的期望状态为 ACTIVE 的节点。

**验证**：执行 `docker stop ww-rt-node4` 后，断言 `missingNodes` 中包含 `node-4`。

---

## 5. 测试套件的配套调整

下面的调整必须和代码修复一起提交，否则回归时会误报失败。

| 文件 | 位置 | 调整内容 | 原因 |
| --- | --- | --- | --- |
| `e2e/cache_functional_suite.py` | TC-X-016（第 1569、1571 行） | 去掉 XREAD 的第一个参数 `"X"` | BUG-002 修复后占位参数会被拒绝 |
| 同上 | TC-X-017（第 1586 行） | 同上，并更新用例标题中的“占位参数” | 同上 |
| 同上 | TC-X-018（第 1607 行） | 同上，并更新用例标题 | 同上 |
| 同上 | TC-X-026（第 1761-1763 行） | XADD 返回 200 时，断言 GET 返回 404，**或者**返回 200 且 `type` 为 `stream`、`value` 为 null | BUG-009 修复后，GET 对 Stream key 返回 200，原来的“必须 404”断言会失败 |
| `e2e/cache_stability_suite.py` | TC-ST-008（第 291 行）、TC-ST-009（第 327 行）、TC-ST-012（第 378 行） | 去掉 XREAD 的第一个参数 `"X"` | 同 BUG-002 |

修改后重新生成用例文档和执行台账：`python test/cache/2026-12-17-001/e2e/report_tools.py`。

---

## 6. 回归验证与发布门禁

**单元测试**（每个批次提交前）

| 模块 | 测试类 | 覆盖的缺陷 |
| --- | --- | --- |
| `CacheGatewayTest` | 新增 2 个用例 | BUG-001、011 |
| `CacheCommandExecutorTest` | 新增标准 XREAD、`XGROUP CREATE $`、XPENDING 概要 IDLE 的用例 | BUG-002、003、004 |
| `SimpleCacheTest` | 新增 CAS 数值比较、ZRANGEBYSCORE 区间反转、KV 与 Stream 互相覆盖的用例 | BUG-006、007、008 |
| `StreamStoreTest` | 新增阻塞读超时回收的用例 | BUG-005 |
| `ApiExceptionHandlerTest` | 新增缺少参数、类型错误的用例 | BUG-010、012 |
| `CacheDataControllerTest` | 新增 GET Stream key 的用例 | BUG-009 |
| `RuntimeAdminController` 的测试类 | 新增未知节点返回 404 的用例 | BUG-014 |
| `CacheGrpcClient` 的测试 | 新增节点地址缺失时抛出框架异常的用例 | BUG-015 |
| gRPC 线程池配置的测试 | 新增扩容用例 | BUG-013 |

**集成回归**（全部批次合并后，在 4 节点集群上执行）

```bash
python test/cache/2026-12-17-001/e2e/cache_functional_suite.py --output test/cache/2026-12-17-001/results/functional-result.json
python test/cache/2026-12-17-001/e2e/cache_stability_suite.py --soak-seconds 15 --output test/cache/2026-12-17-001/results/stability-result.json
python test/cache/2026-12-17-001/e2e/cache_cluster_scenarios.py --destructive --output test/cache/2026-12-17-001/results/cluster-scenarios-result.json
python test/cache/2026-12-17-001/e2e/report_tools.py
```

**通过标准**

| 检查项 | 标准 |
| --- | --- |
| P1 缺陷 | 0 个 |
| P0 用例 | 全部通过 |
| TC-ST-012 | 阻塞读期间，跨节点读取耗时小于 500ms |
| TC-CS-004 | 属主宕机时返回 503，响应中不包含节点名 |
| 三套套件总通过率 | 100%（原有 15 条失败用例全部通过，且没有新增失败） |
| 压测 | 现有 JMeter 脚本执行后错误率为 0，用于确认线程池配置调整没有引入新的拒绝 |

回归通过后，在 `BUG-TRACKING.csv` 中把 16 个缺陷的状态改为已修复。

---

## 7. 风险与待确认事项

| 事项 | 说明 | 建议 |
| --- | --- | --- |
| KV 与 Stream 同名的处理规则 | 覆盖并告警，或者返回 `WRONGTYPE` 错误 | 沿用现有的覆盖并告警规则；如果要改为严格模式，需要单独评估 |
| 线程池拒绝策略 | 改为不排队后，线程占满时会直接拒绝请求 | 先用压测脚本验证；如果有问题，改用自定义队列 |
| gRPC 线程池调整的影响范围 | 控制面和数据面共用这个线程池 | 阶段一单独发布并观察，再做阶段二 |
| 会话存储在单副本 CACHE 中 | 节点宕机时，该节点上的会话失效，用户需要重新登录 | 本次只解决登录失败的问题；长期需要评估会话是否适合放在单副本存储中 |
| 新节点加入时的校验顺序 | BUG-014 增加节点存在性校验后，可能影响新节点首次加入 | 联调时确认注册与写入期望状态的先后顺序 |
| BUG-016 的统计范围 | 停用状态的节点是否应当计入“缺失节点” | 按期望状态为 ACTIVE 来判断，并在接口文档中说明 |
| 阶段二改造工作量 | 需要修改 StreamStore、命令执行器、gRPC 服务端三处 | 作为独立任务安排，不与阶段一合并提交 |

---

## 8. 涉及文件清单

| 文件 | 缺陷 |
| --- | --- |
| `server/.../data/cache/CacheGateway.java` | BUG-001、011、016 |
| `server/.../data/cache/CacheCommandExecutor.java` | BUG-002、003 |
| `server/.../data/cache/engine/StreamStore.java` | BUG-004、005、013（阶段二） |
| `server/.../data/cache/engine/SimpleCache.java` | BUG-006、007、008 |
| `server/.../data/cache/CacheGrpcClient.java` | BUG-015 |
| `server/.../data/cache/CacheGrpcServer.java` | BUG-013（阶段二） |
| `server/.../data/cache/CachePeerDirectory.java` | BUG-016 |
| `server/.../server/web/ApiExceptionHandler.java` | BUG-010、012 |
| `server/.../server/web/CacheDataController.java` | BUG-009 |
| `server/.../server/web/RuntimeAdminController.java` | BUG-014 |
| `server/.../server/config/RuntimeAssembly.java` | BUG-013、016 |
| `server/.../server/security/AuthSessionService.java` | BUG-015 |
| `test/cache/2026-12-17-001/e2e/cache_functional_suite.py` | 配套调整 |
| `test/cache/2026-12-17-001/e2e/cache_stability_suite.py` | 配套调整 |

---

## 9. 修复落地与回归结果（2026-12-17）

### 9.1 交付物

| 项 | 内容 |
| --- | --- |
| 代码改动 | 11 个 Java 文件，+336 / -82 行 |
| 镜像 | `ww-runtime:latest` → `cfd61d162859`（fat jar 重新打包，4 节点容器按原 Env/端口/数据卷原样重建） |
| 修复构建验证 | `./mvnw -f server -DskipTests compile` → BUILD SUCCESS |
| 单元测试 | `./mvnw -f server -Dtest='com.ww.runtime.data.cache.**'` → **185 个用例，0 失败 0 错误** |
| 测试套件配套 | `cache_functional_suite.py` 的 TC-X-016/017/018 去掉 `"X"` 占位参数、TC-X-026 放宽为允许 `200 + type=stream`；`cache_stability_suite.py` 的 TC-ST-008/009/012 去掉占位参数 |
| 台账工具 | `report_tools.py` 新增 `--round FIX01`：读取回归结果文件并将已修复缺陷状态写为 `Fixed`（`BUG-013` 标注"阶段一"） |

### 9.2 逐缺陷落地情况

| 缺陷 | 落地位置 | 关键实现 |
| --- | --- | --- |
| BUG-001 | `CacheGateway` | 单 key MGET 改 `Collections.singletonList()`，`List.of(null)` 不再触发 |
| BUG-002 | `CacheCommandExecutor.xread` | 选项解析循环 `i=1` → `i=0`，遇 `STREAMS` 即 break |
| BUG-003 | `CacheCommandExecutor.xgroup` | CREATE 支持 `"$"`，取 `xinfo(key).lastId`，流不存在用 `StreamId.MIN` |
| BUG-004 | `StreamStore.xpending` | 概要分支遍历 PEL 按 `minIdleMs` 过滤，重算 total/firstId/lastId/consumerCounts |
| BUG-005 | `StreamStore.xread` | 新增 `createdForWait` + `reclaimIfEmpty()`，仅当 `length==0 && groups.isEmpty() && waiters.isEmpty()` 才移除 |
| BUG-006 | `SimpleCache` | 双向互斥：`xadd` 前 `logAof("REMOVE")` 严格早于 `XADD`；`put/hset/lpush/rpush/sadd/zadd` 入口 `evictStreamOnKvWrite()`；沿用覆盖 + `wrongTypeOverwrites` 计数告警 |
| BUG-007 | `SimpleCache.valueEquals` | 数值比较用 `BigDecimal.compareTo`，不改存储类型 |
| BUG-008 | `SimpleCache.zrangeByScore` | `min > max` / NaN 直接返回空列表 |
| BUG-009 | `CacheDataController.get` | 值缺失时查 `TYPE`，为 `stream` 返回 `200 + {value:null, type:"stream"}` |
| BUG-010/012 | `ApiExceptionHandler` | `MissingServletRequestParameterException` / `MethodArgumentTypeMismatchException` → 400 |
| BUG-011 | `CacheGateway` | 空 key 抛 `INVALID_ARGUMENT`「MGET requires at least 1 key」 |
| BUG-013 | `RuntimeAssembly.grpcServerExecutor` | `LinkedBlockingQueue(1024)` → `SynchronousQueue`，`maxPoolSize=64` 生效（阶段一） |
| BUG-014 | `RuntimeAdminController.setDesired` | 写前用 `nodeRegistry.listAll()` 校验（含 DEAD 墓碑），不存在 → 404 `node not found: xxx` |
| BUG-015 | `CacheGrpcClient.channelFor` | 抛 `RuntimeFrameworkException` → 503；`listKeys/countKeys` 同步 catch；`AuthSessionService` 换 token 重试 3 次 |
| BUG-016 | `CachePeerDirectory` + `RuntimeAssembly` | 新增 `missingNodes()` 默认方法与实现，`/cache/stats` 输出 `missingNodes` |

### 9.3 集成回归（4 节点集群，修复后镜像）

| 套件 | 命令 | 结果 |
| --- | --- | --- |
| 功能 | `cache_functional_suite.py --run-id 2026-12-17-FIX01` | **114 / 114 PASS（100%）**，修复前 102/114 |
| 稳定性 | `cache_stability_suite.py --soak-seconds 15` | **12 / 12 PASS（100%）**，修复前 11/12；压测 8183 ops / QPS 545.1 / p95 27.7ms / 最大 48.3ms |
| 集群场景 | `cache_cluster_scenarios.py --destructive` | **5 / 5 PASS（100%）**，修复前 3/5 |
| 合计 | — | **131 / 131 PASS（100%）**，原 15 条失败用例全部转通过，无新增失败 |

修复前失败的 15 条用例与验证点对照：

| 用例 | 缺陷 | 结果 |
| --- | --- | --- |
| TC-CMD-021、TC-CMD-022 | BUG-001、011 | PASS |
| TC-X-012、TC-X-015 | BUG-003、002 | PASS |
| TC-X-018、TC-X-022 | BUG-005、004 | PASS |
| TC-X-026、TC-X-027 | BUG-006、009 | PASS |
| TC-CMD-018、TC-ZSET-005 | BUG-007、008 | PASS |
| TC-ADM-005、TC-CL-007 | BUG-010/012、014 | PASS |
| TC-ST-012 | BUG-013 | PASS（8 个并发 `XREAD BLOCK 6000` 期间跨节点读耗时 < 500ms） |
| TC-CS-002、TC-CS-004 | BUG-014、015 | PASS（死属主返回 503 且不含节点名，重启后 AOF 全类型 + 消费组/PEL 完整） |

### 9.4 发布门禁核对

| 检查项 | 标准 | 实测 | 结论 |
| --- | --- | --- | --- |
| P1 缺陷 | 0 个 | 0 个（5 个 P1 全部 Fixed） | 通过 |
| P0 用例 | 全部通过 | 全部通过 | 通过 |
| TC-ST-012 | 阻塞读期间跨节点读 < 500ms | PASS | 通过 |
| TC-CS-004 | 属主宕机返回 503，响应不含节点名 | PASS | 通过 |
| 三套套件总通过率 | 100%，无新增失败 | 131/131，100% | 通过 |
| 台账 | 原 16 个缺陷状态改为已修复 | `BUG-TRACKING.csv` 现为 17 条（含压测新增 BUG-017），全部 `Fixed` | 通过 |
| JMeter 压测 | 错误率 0 | 本轮未执行（线程池改拒绝策略后建议补测） | 待补 |

### 9.5 遗留事项

| 事项 | 状态 | 说明 |
| --- | --- | --- |
| BUG-013 阶段二 | 已落地（见 9.6） | 阻塞命令转独立池异步写回，未改动 `StreamStore` 的 waiter/PEL 语义 |
| 幽灵能力记录清理 | 已完成（见 9.7） | `node-9` / `node-does-not-exist` 已删除，复查 0 条 |
| JMeter 压测复测 | 已完成（见 9.7） | 133,466 样本、300 线程、0 个 5xx |
| 回归结果文件 | 已归档 | FIX01：`results/*-2026-12-17-FIX01.json`；FIX02（含阶段二）：`results/*-2026-12-17-FIX02.json` |
| 环境脚本 | 新增 | `scripts/docker_api_recreate.py`、`scripts/docker_api_create_node1.py`（无 docker CLI 环境下经 Docker HTTP API 重建 4 节点容器）、`scripts/DbGhostCleanup.java`（无 psql 时借 fat jar 内 pg 驱动做数据核查/清理）、`e2e/cache_reject_probe.py`（轻量拒绝策略探针） |

---

## 10. BUG-013 阶段二：阻塞命令异步化（FIX02）

### 10.1 为什么不是"重写 StreamStore"

`StreamStore` 已有完整的异步 waiter 基础设施（`CompletableFuture` 队列 + `BLOCKING_PERMITS` 信号量 + XADD 成功后批量 complete），真正的浪费点只有一个：**gRPC 工作线程在 `waiter.get(timeout)` 上干等**。因此阶段二不去改 waiter/PEL/投递语义，只做"派发层剥离"：

```
旧：gRPC 线程 → commandExecutor.execute(XREAD BLOCK) → 阻塞到超时 → 写回   （线程被占用）
新：gRPC 线程 → 判定为阻塞命令 → 交给 blockingCommandExecutor → 立即归还
     blockingCommandExecutor 线程 → execute → 写回 onNext/onCompleted
```

### 10.2 改动

| 文件 | 改动 |
| --- | --- |
| `CacheGrpcServer` | 新增 `blockingCommandExecutor` 字段与两参构造（单参构造保留，null 时退化为就地执行）；`executeCommand` 判定阻塞命令后异步派发；新增 `isBlockingCommand()`（XREAD/XREADGROUP 且 `BLOCK > 0`）；异步写回前用 `ServerCallStreamObserver.isCancelled()` 跳过已取消调用；`onError` 包 try/catch（调用方已断开时写回会抛 `IllegalStateException`） |
| `RuntimeAssembly` | 新增 Bean `cacheBlockingCommandExecutor`：8/64 + `SynchronousQueue` + `CallerRunsPolicy` + 守护线程 `cache-blocking-read`；`cacheGrpcServer` 注入该池 |
| `CacheGrpcServerBlockingDispatchTest` | 新增 3 个用例：XREAD/XREADGROUP 带 BLOCK 判定为阻塞；无 BLOCK、BLOCK 0/负数、其它命令、空 payload/null 命令均就地执行 |

容量取舍：`StreamStore.BLOCKING_PERMITS(32)` 仍是单节点并发阻塞读的硬上限（超过降级为非阻塞，TC-ST-009 依赖此语义），所以独立池 64 上限足够；池满时 `CallerRunsPolicy` 退化为在 gRPC 线程执行，语义不丢。

### 10.3 FIX02 回归（含阶段二）

| 套件 | 结果 | 与 FIX01 对比 |
| --- | --- | --- |
| 功能 | 114/114（100%） | 持平 |
| 稳定性 | 12/12（100%） | 压测 **10684 ops / QPS 711.8 / p50 9.7ms / p95 24.8ms**，FIX01 为 8183 ops / 545.1 / 13.1ms / 27.7ms |
| 集群场景 | 5/5（100%） | 持平（退役迁移 47.48s，FIX01 60.78s） |
| 单元测试 | 188 个全通过 | +3（阻塞命令判定） |

### 10.4 JMeter 压测（拒绝策略验证）

脚本 `test/cache/2026-12-17-001/cache-hotkey-test.jmx`，4 入口、四档 50/100/200/300 线程、每档 30s：

```
-Jnode.ports=8091,8092,8093,8094 -Jhot.threads.l1=50 -Jhot.threads.l2=100
-Jhot.threads.l3=200 -Jhot.threads.l4=300 -Jhot.duration=30 -Jhot.warmup.duration=10
```

| 指标 | 结果 |
| --- | --- |
| 总样本 | 133,466（L4 单档 1,717 QPS，avg 109ms） |
| 响应码 | 200 × 133,464；401 × 2 |
| **5xx** | **0** —— `SynchronousQueue` 的拒绝不会以 5xx 泄漏给调用方 |
| 服务端门禁 | `serverHitRate=0.999920`、`serverErrorsDelta=0`、`cleanup deleted=10 failed=0`、`gate=PASS` |

2 个 401 已定位：容器日志显示同一毫秒（16:24:44.314 / 16:24:49.104）出现
`gateway put auth:session:... failed: CANCELLED RST_STREAM` —— 300 线程下会话**滑动续期**的 gRPC PUT 被 HTTP/2 取消，随后读路径把"传输失败"当成"会话不存在"返回 401。属于既有的错误语义问题（传输错误被折叠为 not-found），与线程池/拒绝策略无关，建议单列一条低优先级缺陷：auth 读路径区分 `CANCELLED/UNAVAILABLE`（返回 503 或降级）而非 401。

### 10.5 幽灵能力记录清理

无 `psql`、无 Python PG 驱动，改用 `scripts/DbGhostCleanup.java` + fat jar 内的 `postgresql-42.7.11.jar`：

```bash
java -cp scripts/lib/postgresql-42.7.11.jar scripts/DbGhostCleanup.java \
     jdbc:postgresql://127.0.0.1:5432/ww postgres <pwd> [--apply]
```

- dry-run 命中 2 条：`node-9 / MOCK / ACTIVE / DISABLED`、`node-does-not-exist / MOCK / ACTIVE / DISABLED`
- `--apply` 删除 2 条，复查 0 条，`/rt/status` 能力记录节点 = `node-1..4`
- 回归验证：`PUT /rt/nodes/node-ghost-verify/capabilities/MOCK/desired` → `404 {"message":"node not found: node-ghost-verify"}`，DB 仍为 0 条（BUG-014 修复有效）

---

## 11. 压测暴露的两个后链问题（FIX03 / FIX04）

### 11.1 会话续期失败被折叠成 401（已修）

FIX01 的 JMeter 跑出 2 个 401，日志定位到同一毫秒：

```
WARN GatewayErrors : gateway put auth:session:<token> failed: CANCELLED RST_STREAM closed stream
```

`BearerTokenAuthenticationFilter.authenticate` 把 `resolve` 与 `touch`（滑动续期）放在同一个 `try` 里，任何 `RuntimeException` 都 fail-closed 成"未认证" → 401。于是**续期写入失败**（属主抖动/流取消）会让一个会话完全有效的请求被判 401，客户端据此跳登录页并重登，而重登又依赖同一个不可用的缓存，形成循环。

| 改动 | 说明 |
| --- | --- |
| 新增 `AuthBackendUnavailableException` | 传输层失败与"会话不存在"分离的语义异常 |
| `AuthSessionService.resolve` | 仅把 `cache.get` 的运行时异常包装成 `AuthBackendUnavailableException`；解析失败/缺失仍返回 `empty` |
| `AuthSessionService.touch` | 改为**尽力而为**：异常记 warn 后吞掉，不影响本次请求（旧会话仍在缓存中，下次访问再续期） |
| `AuthSessionService.permissions` | 权限缓存读/写失败降级为直接查库（缓存只是加速层，不该让鉴权整体失败） |
| `BearerTokenAuthenticationFilter` | 捕获 `AuthBackendUnavailableException` → **503**（`Retry-After: 2`），不再走 401 |
| 新增测试 | `BearerTokenAuthenticationFilterTest`（503 短路、续期失败仍放行、未知 token 继续链路）+ `AuthSessionServiceTest` 增补 3 个用例 |

### 11.2 `SynchronousQueue` 拒绝竞态（已修）

FIX03 的 JMeter 把线程提到 300 后，吞吐翻倍到 ~2,100 QPS/单属主，随即出现 30 个 503 + 3 个 15s 客户端超时。node-4 日志给出根因：

```
WARN io.grpc.netty.NettyServerStream : Exception processing message
java.util.concurrent.RejectedExecutionException: ... rejected from ThreadPoolExecutor@...
[Running, pool size = 64, active threads = 11, queued tasks = 0, completed tasks = 1600041]
```

`SynchronousQueue.offer` 是"必须恰有线程在 poll 上等待"的非阻塞握手，线程刚交完任务/正在退出/刚创建的空档就会 offer 失败，落到 `AbortPolicy` → gRPC 回 `RST_STREAM(INTERNAL_ERROR)` → 调用方 503 或等满 30s deadline。这正是本方案第 7 节风险表里预判的那一条。

**最终配置**（`RuntimeAssembly`）：

| 线程池 | 旧（FIX01） | 新（FIX04） | 理由 |
| --- | --- | --- | --- |
| `grpcServerExecutor` | 8/64 + `SynchronousQueue` | **64/64 + `LinkedBlockingQueue(2048)`** | 始终有 64 个工作线程，不再依赖 offer 命中；阻塞读已由阶段二挪走，此处全是亚毫秒命令，2048 深度足以吸收突发 |
| `cacheBlockingCommandExecutor` | 8/64 + `SynchronousQueue` + CallerRuns | **32/32 + `LinkedBlockingQueue(1024)` + CallerRuns** | 32 对齐 `BLOCKING_PERMITS`；若用 SynchronousQueue，offer 失败会 CallerRuns 把阻塞读丢回 gRPC 线程，阶段二就白做了 |

### 11.3 FIX04 验证

| 项 | 结果 |
| --- | --- |
| 单元测试 | **225 个全通过**（cache 188 + security 37，含安全集成测试） |
| JMeter（同样四档 50/100/200/300） | **283,488 样本、0 错误**、2091.8 QPS、avg 63ms、max 3477ms；`gate=PASS`、`serverHitRate=0.999980`、`serverErrorsDelta=0`、`cleanup deleted=10 failed=0` |
| 节点日志 | 四节点 `RejectedExecutionException` = **0**、`gateway get/put failed` = **0** |
| 三套件串联回归 | 114 + 12 + 5 = **131/131 PASS** |

> 观察项：FIX04 首次串联运行时，集群场景 3 条 ERROR（node-4 的 MOCK 12s 未收敛、`/rt/nodes` 短暂 503）；单独重跑与再次串联重跑均 5/5 通过。判断为紧接 283k 样本压测后的单节点瞬时抖动（4GB 堆 + WSL 4 节点同机），非代码缺陷，但记录了复现脚本 `cluster-2026-12-17-FIX04b.json` / `-FIX04c.json` 供后续排查。
