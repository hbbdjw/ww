# CACHE 模块功能、稳定性与集群可用性测试报告

> 报告日期：2026-12-17　测试对象：runtime-server 数据面 CACHE 模块（4 节点集群）
> 关联文档：`01-CACHE-测试用例.md`（114 条功能用例）、`02-CACHE-缺陷报告.md`、`04-CACHE-稳定性与集群场景用例.md`、`BUG-TRACKING.csv`、`TEST-EXECUTION-TRACKING.csv`

## 1. 测试概述

本次测试针对 CACHE 模块开展**功能验证 + 稳定性/并发 + 集群多场景可用性**三类测试，目标是以可重复执行的自动化套件（AAA 结构）发现缺陷、评估并发稳定性，并验证集群在入口切换、能力状态切换、节点宕机、节点退役迁移与重新纳管等场景下的行为。

- 功能套件：`test/cache/2026-12-17-001/e2e/cache_functional_suite.py`（114 条用例，覆盖 9 个分类）
- 稳定性套件：`test/cache/2026-12-17-001/e2e/cache_stability_suite.py`（12 条用例，含 15s 混合压测）
- 集群场景套件：`test/cache/2026-12-17-001/e2e/cache_cluster_scenarios.py`（5 条用例，其中 2 条为破坏性场景、用例内自动恢复）
- 结果数据：`test/cache/2026-12-17-001/results/*.json`；用例/缺陷/执行台账：`test/cache/2026-12-17-001/docs/`

**结论摘要**：共执行 **131** 条用例，通过 **116**、失败 **15**，总通过率 **88.55%**；发现缺陷 **16** 个（P0=0、P1=5、P2=4、P3=7）。功能面主干（REST KV、Keyspace、Hash/List/Set、管理面、跨入口强一致、AOF 重启恢复、退役迁移数据保全、LB 分发与入口切换）总体可用；但存在 5 个 P1 缺陷（MGET 单 key 500、XREAD 标准参数被拒、KV/Stream 双类型共存、CAS 数值比较失败、并发阻塞读导致节点级 gRPC 卡顿），**当前不建议直接发布，需优先修复 P1 与失败 P0 用例 BUG-002 后回归**。

## 2. 测试范围（CACHE 功能面清单）

| 功能域 | 覆盖内容 | 用例分类 |
| --- | --- | --- |
| REST KV 数据面 | PUT/GET/DELETE `/cache/{key}`、ttl、json/text 类型、nx 冲突 409、大值、特殊字符 key、空 body/非法 ttl 校验、写后读跨入口一致 | TC-KV-001..017 |
| 管理面 | `/cache/keys` 前缀列举与分页/limit 钳制/total/truncated、`DELETE /cache/keys?prefix=` 批量删除（deleted/failed/truncated）、`/cache/scan` 本地游标/MATCH 前缀、`/cache/stats` 四节点聚合、`/rt/cache/node-stats` | TC-ADM-001..011 |
| 统一命令通道（Keyspace） | PING/STATS/SCAN、SET/GET/SETNX/DEL/EXISTS/TYPE、TTL/PTTL/EXPIRE/PERSIST/TOUCH、INCR/DECR/INCRBY/DECRBY、CAS、MGET/MSET（跨分区 409 CROSSSLOT）、错误码 | TC-CMD-001..025 |
| 容器类型 | Hash（HSET/HGET/HMGET/HGETALL/HDEL/HLEN/HEXISTS）、List（LPUSH/RPUSH/LPOP/RPOP/LLEN/LRANGE/LINDEX）、Set（SADD/SREM/SMEMBERS/SCARD/SISMEMBER）、ZSet（ZADD/ZRANGE/ZRANGEBYSCORE/ZREM/ZCARD/ZSCORE/ZRANK）、异类型覆盖（wrongTypeMode=log） | TC-HASH/LIST/SET/ZSET-* |
| Stream 与消费组 | XADD（自动/显式 ID/NOMKSTREAM/MAXLEN `=`/`~`）、XRANGE/XREVRANGE/XDEL/XTRIM/XINFO、XGROUP CREATE/DESTROY/CREATECONSUMER/DELCONSUMER、XREAD/XREADGROUP（`>` 与 PEL 重投递、COUNT、BLOCK 唤醒、并发许可）、XACK/XPENDING（概要/详细/IDLE）、XCLAIM/XAUTOCLAIM | TC-X-001..028 |
| 集群路由与 LB | placement lookup、key→分区→属主路由、多入口读写一致、MGET 跨节点并行保序、MSET 跨槽拒绝、LB 配置/入口切换/round-robin 分发、四节点 SCAN 并集、错误路径 | TC-CL-001..008 |
| 并发稳定性 | 并发 KV 读写、SETNX/INCR 原子性、并发 MGET 保序、并发容器计数、并发消费组恰好一次投递、阻塞读并发唤醒/超限降级、跨节点阻塞读对属主 gRPC 影响、LB 入口混合并发、15s 混合压测 | TC-ST-001..012 |
| 集群多场景可用性 | LB 入口切换与恢复、能力 desired 切换与非法参数、退役预检、节点宕机隔离与 AOF 恢复、节点退役迁移与重新纳管 | TC-CS-001..005 |

## 3. 测试环境

| 项 | 值 |
| --- | --- |
| 部署 | 4 节点 Docker 集群 `ww-rt-node1..4`，HTTP 8091-8094，gRPC 9101-9104，镜像 `ww-runtime:latest` |
| 控制面 | PostgreSQL 5432（JDBC store），leader=node-2，4096 分区（CACHE RF=1） |
| 关键配置 | LB enabled，入口 `node-1`（8091），ROUND_ROBIN，selfServe=true，代理前缀 `/cache/**`、`/storage/**`；`auth:session:*` 存于 CACHE；AOF enabled（每节点独立卷） |
| 测试端 | Windows + Python 3.13（urllib/threading），Docker API `127.0.0.1:2375`（故障/恢复场景控制容器） |
| 鉴权 | admin/admin123（Bearer token 自动登录/过期重登） |

> 环境注意点：**8091 是 LB 入口**，普通请求打到 8091 的 `/cache/**` 会被 `LbProxyFilter` 轮询转发到各 ACTIVE 节点（含本机）；因此 `/cache/scan` 等「节点本地视图」接口在 8091 上呈现的是被转发节点的本地视图。要取 node-1 本机视图需携带防环头 `X-RT-LB-Forwarded`（直通本机），8092-8094 直连各本机。测试套件已按此设计（TC-CL-008 固化该分发行为）。

## 4. 执行结果

### 4.1 功能测试（114 条：通过 102 / 失败 12 / 错误 0，通过率 89.47%）

| 分类 | 用例数 | 通过 | 失败 | 失败用例（缺陷） |
| --- | --- | --- | --- | --- |
| REST KV | 17 | 17 | 0 | — |
| 管理面 | 11 | 10 | 1 | TC-ADM-005（BUG-010） |
| 命令-Keyspace | 25 | 22 | 3 | TC-CMD-018（BUG-007）、TC-CMD-021（BUG-001）、TC-CMD-022（BUG-011） |
| Hash | 8 | 8 | 0 | — |
| List | 5 | 5 | 0 | — |
| Set | 4 | 4 | 0 | — |
| ZSet | 8 | 7 | 1 | TC-ZSET-005（BUG-008） |
| Stream | 28 | 22 | 6 | TC-X-012（BUG-003）、TC-X-015（BUG-002）、TC-X-018（BUG-005）、TC-X-022（BUG-004）、TC-X-026（BUG-006）、TC-X-027（BUG-009） |
| 集群路由 | 8 | 7 | 1 | TC-CL-007（BUG-012） |

按优先级：P0 共 42 条，通过 41 / 失败 1（TC-X-015，BUG-002）；P1 共 53 条，通过 46 / 失败 7；P2 共 19 条，通过 15 / 失败 4。

### 4.2 稳定性/并发测试（12 条：通过 11 / 失败 1，通过率 91.67%）

- 通过：并发 KV 读写一致（480 key）、SETNX 原子（16 线程仅 1 成功）、INCR 原子（1600 无丢失）、并发 MGET 保序（8 线程×200 次）、并发 List/Set/Hash 计数、ZADD 覆盖、并发消费组恰好一次投递（301 条无重复无遗漏、ACK 后 PEL=0）、20 并发阻塞读全部被唤醒（~0.6s）、>32 并发阻塞许可降级（40 并发中 8 个立即返回、32 个阻塞，无 5xx）、LB 入口混合并发（8×100 全 200）、15s 混合压测（9508 ops，QPS≈633，p50≈11ms，p95≈25ms，max≈58ms，错误 0）。
- 失败：TC-ST-012（BUG-013）——8 个跨节点阻塞 XREAD 即占满属主 gRPC 线程池（有效 8 线程），阻塞期间跨节点读取属主任意 key 耗时 5.41s。

### 4.3 集群多场景可用性测试（5 条：通过 3 / 失败 2，通过率 60%）

| 用例 | 结果 | 说明 |
| --- | --- | --- |
| TC-CS-001 LB 入口切换 | PASS | 版本冲突 409、保护前缀 400、切换 node-1→node-2 后 8092 出现 4 种节点视图而 8091 仅本机 1 种；恢复 node-1 后 8091 恢复分发 |
| TC-CS-002 能力 desired 切换 | FAIL（BUG-014） | MOCK DISABLED/ACTIVE 均在 2-3s 收敛、非法值 400；但对不存在节点写 desired 返回 200 并产生幽灵记录 |
| TC-CS-003 退役预检 | PASS | 返回三类能力分区/数据量/可达性；预检后节点状态与降级列表不变 |
| TC-CS-004 节点宕机隔离与 AOF 恢复 | FAIL（BUG-015） | 活属主读写与 LB 入口不受影响；重启后 node-4 自动 ACTIVE，KV/Hash/List/Set/ZSet/Stream/消费组/PEL 全部 AOF 恢复；但死属主访问返回 400（应为 503）且暴露 nodeId |
| TC-CS-005 节点退役迁移与重新纳管 | PASS | 退役 31-43s 内 COMPLETED，CACHE 主分区 4096 全部收敛到 3 节点，6 类数据与消费组/PEL 完整；重新 desired=ACTIVE 后恢复 4 节点（1035/1035/1030/996）分布且数据仍完整可读 |

> 人工补充观察：节点 DEAD 期间 `/cache/stats` 仅返回 3 个节点且 errors=[]、degraded=0（记为 BUG-016，可观测性）；会话 key 落在死节点时登录接口返回 400（并入 BUG-015）；恢复 ACTIVE 后其他节点路由视图/目录存在数秒收敛窗口，期间访问其分区返回 400。
> 所有破坏性场景结束均已自动恢复：4 节点 ACTIVE、CACHE 分布 1035/1035/1030/996、无迁移任务、无降级、LB 入口恢复 node-1；测试产生的 `qa:*` 数据已清理（`qa:cs`/`qa:st`/`qa:dbg` 清理完毕）。

### 4.4 汇总

| 套件 | 用例 | 通过 | 失败 | 通过率 |
| --- | --- | --- | --- | --- |
| 功能 | 114 | 102 | 12 | 89.47% |
| 稳定性/并发 | 12 | 11 | 1 | 91.67% |
| 集群场景 | 5 | 3 | 2 | 60.00% |
| **合计** | **131** | **116** | **15** | **88.55%** |

## 5. 缺陷汇总

共 16 个缺陷（P1=5、P2=4、P3=7），详见 `02-CACHE-缺陷报告.md` 与 `BUG-TRACKING.csv`。

| 级别 | 缺陷 | 摘要 |
| --- | --- | --- |
| P1 | BUG-001 | MGET 单 key 不存在返回 500（List.of(null) NPE） |
| P1 | BUG-002 | XREAD 标准参数 `STREAMS key id` 被拒（需占位参数），P0 用例失败 |
| P1 | BUG-006 | 同一 key 可同时为 KV 与 Stream 双类型共存 |
| P1 | BUG-007 | CAS 因 Integer/Long 类型差异误判失败（INCR 后无法 CAS） |
| P1 | BUG-013 | 跨节点并发阻塞读占满属主 gRPC 线程池（有效 8 线程）导致节点级卡顿 |
| P2 | BUG-003 | XGROUP CREATE 不支持起始 ID `$` |
| P2 | BUG-004 | XPENDING 概要形式忽略 IDLE 过滤 |
| P2 | BUG-005 | XREAD BLOCK 超时残留幽灵 stream |
| P2 | BUG-015 | 属主节点宕机返回 400 而非 503，暴露内部 nodeId；登录会话同样失败 |
| P3 | BUG-008 | ZRANGEBYSCORE min>max 返回 400 而非空列表 |
| P3 | BUG-009 | REST GET 对 Stream key 返回 404，与不存在不可区分 |
| P3 | BUG-010 | DELETE /cache/keys 缺 prefix 返回 500 |
| P3 | BUG-011 | MGET 无参数返回 200 [] |
| P3 | BUG-012 | placement lookup 缺 key 返回 500 |
| P3 | BUG-014 | 不存在节点写 desired 返回 200 并写幽灵能力记录 |
| P3 | BUG-016 | 节点 DEAD 时 /cache/stats 未体现节点缺失/降级（可观测性，待确认设计） |

## 6. 质量门禁评估

| 门禁项 | 阈值 | 实际 | 结论 |
| --- | --- | --- | --- |
| 总通过率 ≥ 80% | ≥80% | 88.55% | 通过 |
| P0 级缺陷数 = 0 | 0 | 0 | 通过 |
| P0 用例全部通过 | 100% | 41/42（TC-X-015 失败，BUG-002） | **不通过** |
| P1 缺陷清零 | 0 | 5 | **不通过** |
| 稳定性压测错误率 0 | 0 | 0（15s/9508 ops，0 错误） | 通过 |
| 核心集群场景（LB 切换/故障恢复/退役迁移）数据不丢 | 100% | 数据保全 100%（缺陷为错误码/可观测性语义） | 通过（带缺陷） |

**门禁结论：未达发布标准**。需至少修复 BUG-001/002/006/007/013（P1）与 BUG-015（P2 可用性语义），并回归通过相关用例后重新评估；其余 P2/P3 建议排期修复。

## 7. 重点结论与风险

1. **Redis 协议兼容性偏差点集中**：MGET/XREAD/XGROUP CREATE `$`/XPENDING/ZRANGEBYSCORE 在边界或标准写法上与 Redis 语义不一致（BUG-001/002/003/004/008/011），若客户端使用标准 Redis SDK 会直接暴露（XREAD 需占位参数、MGET 单缺失 500 影响最大）。
2. **类型模型存在结构性缺口**：KV 与 Stream 双类型共存（BUG-006）+ 幽灵流（BUG-005）+ REST 无法区分 Stream（BUG-009），根因是 StreamStore 与主 KV store 未统一类型/生命周期管理，建议统一 key 类型模型与删除/过期/淘汰/AOF 清理路径。
3. **阻塞读的线程模型是最大稳定性风险**：gRPC 执行器实际仅 8 个线程且阻塞读同步占用，跨节点 8 个并发阻塞读即可让属主节点 gRPC 面整体停摆至超时（BUG-013）；叠加单节点故障时错误码为 400（BUG-015），可能造成客户端重试风暴。建议优先重构阻塞读为异步挂起 + 修正线程池参数。
4. **单节点故障可用性（RF=1 架构下）**：死属主分区不可用属预期（快速失败 ~10ms），但错误码/登录会话耦合导致 400 与无法登录，应返回 503 并可重试；另 `/cache/stats` 无法反映节点缺失。
5. **已确认表现良好的能力**：REST KV 全部通过；Hash/List/Set 全部通过；跨入口强一致与 MGET 并行保序；消费组恰好一次投递与阻塞唤醒；AOF 重启全类型恢复（含消费组/PEL）；退役迁移数据保全与重新纳管均衡分布；LB 配置乐观锁与入口热切换。

## 8. 未覆盖项与后续测试建议

- **长稳测试**：当前仅 15s 压测（QPS 633、p95 25ms）；建议执行 JMeter `test/cache/*.jmx`（mass-data/performance/stability/hotkey）1-24 小时长稳，观察内存、GC、AOF 体积、evictions、PEL 增长。
- **容量与淘汰**：`maxSize` LRU、`maxMemoryBytes`、`streamMaxLen/pelMaxEntries/maxStreams` 当前仅字段核对，未做真实打满验证（可借助低容量配置单节点验证）。
- **AOF 崩溃恢复**：已验证优雅 stop（SIGTERM）；建议补充 `docker kill -9`（SIGKILL）+ fsync 策略下的丢数边界验证。
- **高并发/极限**：>32 阻塞许可的跨节点组合、数百并发连接、热点 key、超大 value/大 stream 迁移。
- **迁移/退役过程并发读写**：当前迁移期间无并发写流量，建议叠加读写流量验证迁移中一致性/重试/409 StaleEpoch。
- **降级隔离与冻结**：`/rt/degraded` force-adopt、分区冻结 423 路径未构造（缺少测试入口），建议补充管理端测试辅助接口或单元测试覆盖。
- **事务 WATCH/MULTI/EXEC**：HTTP 逐请求通道下会话级 WATCH 语义未覆盖（进程内线程绑定模型需专门测试）。
- **缺陷修复回归**：修复后重跑 `cache_functional_suite.py`、`cache_stability_suite.py`、`cache_cluster_scenarios.py --destructive` 并更新 `BUG-TRACKING.csv` 状态。

## 9. 交付物与复现命令

| 文件 | 说明 |
| --- | --- |
| `test/cache/2026-12-17-001/e2e/cache_functional_suite.py` | 功能测试套件（114 条，AAA） |
| `test/cache/2026-12-17-001/e2e/cache_stability_suite.py` | 稳定性/并发测试套件（12 条 + 压测） |
| `test/cache/2026-12-17-001/e2e/cache_cluster_scenarios.py` | 集群多场景套件（5 条，含 destructive） |
| `test/cache/2026-12-17-001/e2e/report_tools.py` | 缺陷台账/执行追踪/场景用例文档生成器 |
| `test/cache/2026-12-17-001/docs/01-CACHE-测试用例.md` | 功能用例文档（自动生成，114 条） |
| `test/cache/2026-12-17-001/docs/02-CACHE-缺陷报告.md` | 缺陷详情报告（16 个） |
| `test/cache/2026-12-17-001/docs/03-CACHE-功能测试报告.md` | 本报告 |
| `test/cache/2026-12-17-001/docs/04-CACHE-稳定性与集群场景用例.md` | 稳定性/集群场景用例（自动生成） |
| `test/cache/2026-12-17-001/docs/BUG-TRACKING.csv` / `TEST-EXECUTION-TRACKING.csv` | 缺陷台账 / 执行追踪表（131 条） |
| `test/cache/2026-12-17-001/results/*.json` | 三套套件最近一次执行结果 |

```bash
# 功能测试（可加 --only TC-X-015 跑单条）
python test/cache/2026-12-17-001/e2e/cache_functional_suite.py \
  --output test/cache/2026-12-17-001/results/functional-result.json

# 稳定性测试
python test/cache/2026-12-17-001/e2e/cache_stability_suite.py --soak-seconds 15 \
  --output test/cache/2026-12-17-001/results/stability-result.json

# 集群场景测试（--destructive 会 stop/start 及退役/恢复 node-4，约 1-2 分钟）
python test/cache/2026-12-17-001/e2e/cache_cluster_scenarios.py --destructive \
  --output test/cache/2026-12-17-001/results/cluster-scenarios-result.json

# 重新生成台账与场景用例文档
python test/cache/2026-12-17-001/e2e/report_tools.py
```
