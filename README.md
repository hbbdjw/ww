# ww — 分布式应用基础运行时（distributed-runtime）

ww 是一个自研的**分布式应用基础运行时**框架：单节点可独立运行（全能力自持），多节点自动组成集群，支持能力（Capability）的启停、扩缩容、迁移与退役，控制面元数据支持 PostgreSQL 事实源与嵌入式 Raft 共识两种形态。

设计上借鉴 Kubernetes（Desired/Actual/Reconcile）、Redis Cluster（Partition/Sharding）、对象存储（Placement/Replication/Migration）与 Raft/Lease/Fencing 的思想，统一为 `Node + Capability + Partition + Placement + Epoch + Migration + Scheduler` 抽象。

## 核心特性

- **单节点独立运行，多节点自动组集群**：节点经 gRPC 心跳互发现（gossip 视图合并），无固定 Master，Leader 由租约竞选产生
- **能力编排**：MOCK / CACHE / STORAGE 三类能力可启停、独立扩缩容、迁移、复制，8 态生命周期状态机
- **分区所有权与 Fencing**：key → hash → partition（默认 4096），每个分区有明确 Owner 与 Epoch，切主 CAS + 旧 Owner 陈旧写入拒绝，防脑裂
- **自动收敛**：Scheduler ReconcileLoop 持续将集群从当前状态收敛到期望状态（Desired → Actual）
- **可恢复迁移**：迁移任务 10 态状态机，gRPC 分片传输（4MB/片 + SHA-256 校验），断点续跑
- **控制面三形态**：`jdbc`（PG 事实源，默认）/ `memory`（进程内，零外部依赖）/ `raft`（Ratis 嵌入式 Raft 共识事实源，PG 降级为只读投影）
- **故障治理**：φ 多级故障检测、节点退役（decommission）、降级分区隔离治愈、故障注入演练剧本
- **可观测性**：集群日志采集/查询/实时流、节点指标时序、反向代理寻址、管理台 UI（集群/缓存/存储/日志）

## 技术栈

| 项 | 说明 |
|---|---|
| 后端 | Java 21 + Spring Boot 4 + gRPC（Netty）+ Ratis（Raft），单 Maven 工程 |
| 数据库 | PostgreSQL（jdbc/raft 模式；memory 模式零外部依赖） |
| 前端 | Vue 3 + Vite（runtime-ui，构建产物注入 server 静态资源） |
| 测试 | JUnit（约 130 个测试类）+ Testcontainers 冒烟 IT |

## 目录结构

```
ww/
├── runtime/                  # 运行时主体
│   ├── server/               # 单 Maven 工程：后端服务（com.ww.runtime.*）
│   │   ├── src/main/java/    # 领域分层：cluster/capability/placement/scheduler/
│   │   │                     # migration/consensus/data(cache+storage)/lb/log/monitor/server
│   │   ├── src/main/proto/   # 9 个 gRPC 契约（8 个服务 + consensus 命令契约）
│   │   └── src/main/resources/application.yml
│   ├── runtime-ui/           # Vue 3 管理台前端（集群/缓存/存储/日志/监控页面）
│   ├── scripts/              # 部署与运维脚本（deploy-runtime.sh、deploy-vm-cluster.sh 等）
│   ├── test/                 # 压测与测试资产（JMeter 用例、e2e 脚本、测试文档）
│   ├── docs/                 # 架构文档（wiki 系列 + 故障注入剧本）
│   ├── Dockerfile            # 节点镜像
│   ├── docker-compose.yml    # 四节点集群测试拓扑
│   └── mvnw / mvnw.cmd       # Maven Wrapper
├── settings.xml              # Maven 镜像配置（阿里云）
└── .gitignore
```

## 快速开始

### 环境前置

| 项 | 要求 |
|---|---|
| JDK | 21+ |
| Maven | 3.9.x（仓库自带 wrapper，无需本机安装） |
| PostgreSQL | 仅 `store=jdbc/raft` 模式需要；memory 模式零外部依赖 |
| Node.js + pnpm | 可选，仅构建管理前端需要 |
| Docker | 可选，用于集群部署与 Testcontainers 冒烟测试 |

### 构建

```bash
# 全量构建（含单测）
./runtime/mvnw -f runtime/server install

# 快速构建可执行 jar（跳过测试）
./runtime/mvnw -f runtime/server -DskipTests package

# 管理前端（产物注入 server 静态资源后再打 jar）
cd runtime/runtime-ui && pnpm install && pnpm build
```

产物：`runtime/server/target/runtime-server-1.0-SNAPSHOT.jar`（Spring Boot 可执行 fat jar，内置管理台 UI）。

### 单节点运行（memory 模式，零外部依赖）

```bash
RUNTIME_STORE=memory \
RUNTIME_NODE_ID=node-1 \
RUNTIME_NODE_GRPC_PORT=0 \
SERVER_PORT=0 \
java -jar runtime/server/target/runtime-server-1.0-SNAPSHOT.jar
```

启动即完成：gRPC 绑定 → 注册 ACTIVE → 心跳线程 → Leader 租约 → 首轮收敛 → MOCK 能力拉起。

### 单节点运行（jdbc 模式，PostgreSQL）

```bash
# 1. 准备 PG（任一实例，建库与用户）
docker run -d --name rt-pg -e POSTGRES_DB=rt -e POSTGRES_USER=rt -e POSTGRES_PASSWORD=rt \
       -p 55432:5432 postgres:16

# 2. 启动节点
RUNTIME_NODE_ID=node-1 SERVER_PORT=8091 \
RUNTIME_NODE_GRPC_PORT=9101 RUNTIME_NODE_HOST=127.0.0.1 \
SPRING_DATASOURCE_URL=jdbc:postgresql://127.0.0.1:55432/rt \
SPRING_DATASOURCE_USERNAME=rt SPRING_DATASOURCE_PASSWORD=rt \
RUNTIME_STORE=jdbc \
java -jar runtime/server/target/runtime-server-1.0-SNAPSHOT.jar
```

启动自检（Fail-Fast）：PG 可达 → 幂等建表（`rt_*` / `sys_*`）→ 注册/心跳/租约/收敛就绪。

### 多节点组集群

**Docker 四节点（推荐测试拓扑）**：

```bash
./runtime/scripts/deploy-runtime.sh all     # 编译 jar + 构建前端 + 构建镜像 + 启动 4 节点
./runtime/scripts/deploy-runtime.sh verify  # 校验前端静态产物
```

**手工多进程**：各节点指向同一个 PG，用不同的 `RUNTIME_NODE_ID` / 端口即可自动组集群：

```bash
RUNTIME_NODE_ID=node-2 SERVER_PORT=8092 \
RUNTIME_NODE_GRPC_PORT=9102 RUNTIME_NODE_HOST=127.0.0.1 \
SPRING_DATASOURCE_URL=jdbc:postgresql://127.0.0.1:55432/rt \
SPRING_DATASOURCE_USERNAME=rt SPRING_DATASOURCE_PASSWORD=rt \
java -jar runtime/server/target/runtime-server-1.0-SNAPSHOT.jar
```

> 提示：地址一律用 `127.0.0.1` 而非 `localhost`（后者可能解析为 `::1`，而监听是 IPv4-only）。

### 访问

- 管理台 UI：`http://127.0.0.1:8091/`（集群/缓存/存储/日志四个页面）
- 集群状态：`GET /rt/status`，实时流 `GET /rt/status/stream`

```bash
# 扩容：让 node-3 承接 MOCK（调度器自动拉起 + 重平衡）
curl -X PUT http://127.0.0.1:8091/rt/nodes/node-3/capabilities/MOCK/desired \
     -H "Content-Type: application/json" -d '{"desired":"ACTIVE"}'

# 排空：node-1 下线（freeze → 迁移/提升 → cutover → DISABLED）
curl -X PUT http://127.0.0.1:8091/rt/nodes/node-1/capabilities/MOCK/desired \
     -H "Content-Type: application/json" -d '{"desired":"DISABLED"}'

# 数据面：CACHE / S3 网关（任意节点进，按 placement 路由）
curl -X PUT "http://127.0.0.1:8091/cache/k1?type=text" -d "v1"
curl http://127.0.0.1:8091/storage/b1/a/b.txt --output out.txt
```

## 控制面形态

| 形态 | 事实源 | 适用场景 |
|---|---|---|
| `jdbc`（默认） | PostgreSQL，plain JDBC | 生产默认，元数据落 PG，结构简单 |
| `memory` | 进程内存储 | 零外部依赖，最快上手 / 单测 |
| `raft` | Ratis 嵌入式 Raft（quorum 提交，协议级防脑裂） | 控制面高可用，PG 降级为只读投影与日志库 |

- Leader 服务双实现：租约（`LeaseStoreLeaderService`）与 Raft term（`RaftLeaderService`），经统一 `LeaderService` 端口
- 灰度通道：`RUNTIME_STORE=jdbc` + `RUNTIME_SHADOW_RAFT_ENABLED=true` = JDBC 主写 + Raft 影子双写比对
- 共识形态下跨节点用 `deploy-vm-cluster.sh hashcheck` 互比 stateHash，分叉即告警

## 测试

```bash
# 全部单测
./runtime/mvnw -f runtime/server test

# Testcontainers PG 冒烟 IT（需 Docker）
./runtime/mvnw -f runtime/server clean verify
```

覆盖：状态机跃迁矩阵、租约互斥与接管、HRW 最小移动、并发 cutover、迁移断点续跑对账、跨节点路由、CACHE/STORAGE 引擎、ReconcileLoop 六阶段、共识状态机（双回放/快照恢复）、JVM 内真实 Raft 集群冒烟等。

## 文档

详细架构文档见 [`runtime/docs/wiki/`](runtime/docs/wiki/)：

- [01-架构总览](runtime/docs/wiki/01-架构总览.md) — 定位、核心抽象、总体架构、状态机、表与 gRPC 服务总览
- [12-快速开始](runtime/docs/wiki/12-快速开始.md) — 环境、构建、单节点/集群部署、HTTP 端点、配置速查
- 其余：公共模块、通信契约、集群、成员管理、能力、放置、调度器、迁移、服务端、数据面、日志等分册
- [故障注入剧本](runtime/docs/故障注入剧本.md) — 节点宕机、Leader 切换、迁移中断、脑裂等演练

## 许可证

私有项目，未开源发布。
