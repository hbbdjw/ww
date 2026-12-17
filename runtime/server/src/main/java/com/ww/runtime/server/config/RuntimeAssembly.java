package com.ww.runtime.server.config;

import java.io.File;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

import javax.sql.DataSource;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import com.ww.runtime.capability.CapabilityManager;
import com.ww.runtime.capability.CapabilityStateStore;
import com.ww.runtime.capability.PlacementView;
import com.ww.runtime.capability.InMemoryCapabilityStateStore;
import com.ww.runtime.capability.JdbcCapabilityStateStore;
import com.ww.runtime.capability.MockCapability;
import com.ww.runtime.cluster.InMemoryNodeRegistry;
import com.ww.runtime.cluster.InMemoryNodeSuspicionStore;
import com.ww.runtime.cluster.JdbcNodeRegistry;
import com.ww.runtime.cluster.JdbcNodeSuspicionStore;
import com.ww.runtime.cluster.NodeRegistry;
import com.ww.runtime.cluster.NodeSuspicionStore;
import com.ww.runtime.cluster.NodeRuntime;
import com.ww.runtime.cluster.OsResourceMonitor;
import com.ww.runtime.cluster.decommission.DecommissionStore;
import com.ww.runtime.cluster.decommission.InMemoryDecommissionStore;
import com.ww.runtime.cluster.decommission.JdbcDecommissionStore;
import com.ww.runtime.common.CapabilityType;
import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.SystemClock;
import com.ww.runtime.data.CompositePartitionAdapter;
import com.ww.runtime.data.cache.CacheCapability;
import com.ww.runtime.data.cache.CachePartitionAdapter;
import com.ww.runtime.data.storage.StorageCapability;
import com.ww.runtime.data.storage.StoragePartitionAdapter;
import com.ww.runtime.grpc.GrpcServerHost;
import com.ww.runtime.membership.MemberEvent;
import com.ww.runtime.membership.MembershipService;
import com.ww.runtime.membership.PeerDirectory;
import com.ww.runtime.membership.StateSink;
import com.ww.runtime.membership.SuspicionSink;
import com.ww.runtime.migration.InMemoryMigrationTaskStore;
import com.ww.runtime.migration.JdbcMigrationTaskStore;
import com.ww.runtime.migration.MigrationEngine;
import com.ww.runtime.migration.MigrationServer;
import com.ww.runtime.migration.MigrationTaskStore;
import com.ww.runtime.migration.MockPartitionAdapter;
import com.ww.runtime.migration.PartitionDataAdapter;
import com.ww.runtime.placement.InMemoryPlacementStore;
import com.ww.runtime.placement.JdbcPlacementStore;
import com.ww.runtime.placement.Partitioner;
import com.ww.runtime.placement.PlacementEngine;
import com.ww.runtime.placement.PlacementStore;
import com.ww.runtime.placement.RebalancePlanner;
import com.ww.runtime.scheduler.DecommissionDriver;
import com.ww.runtime.scheduler.DesiredStateWriter;
import com.ww.runtime.scheduler.GrpcNodeCommandChannel;
import com.ww.runtime.scheduler.InMemoryLeaseStore;
import com.ww.runtime.scheduler.JdbcLeaseStore;
import com.ww.runtime.scheduler.LeaseStore;
import com.ww.runtime.scheduler.LocalNodeCommandChannel;
import com.ww.runtime.scheduler.ReconcileLoop;
import com.ww.runtime.server.RuntimeProperties;
import com.ww.runtime.server.cluster.CachedClusterDirectory;
import com.ww.runtime.server.decommission.DecommissionService;
import com.ww.runtime.server.decommission.RuntimeDecommissionCoordinator;
import com.ww.runtime.server.grpc.ClusterControlServer;
import com.ww.runtime.server.grpc.HealthServer;
import com.ww.runtime.server.migration.RuntimeMigrationCoordinator;
import com.ww.runtime.server.placement.CachedPlacementView;
import com.ww.runtime.server.placement.PartitionLeaseManager;
import com.ww.runtime.server.placement.PlacementViewAdapter;

/**
 * 运行时 Bean 装配（唯一的宿主 @Configuration）：全部核心类以构造注入方式组装为
 * Spring Bean，核心模块零 Spring 依赖。
 *
 * <p>Bean 只负责「构造」；带顺序的启动/停机编排见 {@link RuntimeBootstrapper}（SmartLifecycle）。</p>
 *
 * <h2>持久化双模式（{@code runtime.store}）</h2>
 * <ul>
 *   <li>{@code jdbc}（默认）：DataSource 由 spring-boot-starter-jdbc 自动装配（HikariCP），
 *       全部仓库使用 Jdbc* 实现，启动时执行 5 个 Schema.bootstrap（见 RuntimeBootstrapper）；</li>
 *   <li>{@code memory}：全部仓库使用 InMemory* 进程内实现，不建任何 JDBC 仓库、
 *       不执行 DDL、不触碰数据库（单测/单机演示）。</li>
 * </ul>
 */
@Configuration
public class RuntimeAssembly {

    private static final org.slf4j.Logger LOG =
            org.slf4j.LoggerFactory.getLogger(RuntimeAssembly.class);

    // ------------------------------------------------------------------
    // 基础设施
    // ------------------------------------------------------------------

    @Bean
    Clock systemClock() {
        return SystemClock.instance();
    }

    /** 节点标识：来自配置 runtime.node.id（环境变量 RUNTIME_NODE_ID 可覆盖）。 */
    @Bean
    NodeId selfNodeId(RuntimeProperties props) {
        return NodeId.of(props.node().id());
    }

    /**
     * S19：gRPC 服务端有界执行器——默认 cached 线程池无界，控制面钩子（能力 start/stop）
     * 卡死会拖出线程膨胀；命名有界池（64 线程 + 有界队列）。
     *
     * <p>BUG-013 阶段一先用 {@code LinkedBlockingQueue(1024)} + 8/64：队列未满不会扩容，
     * 实际并发恒为 8，跨节点阻塞读即可占满属主 gRPC 面。改为 {@code SynchronousQueue}
     * 后 64 上限确实生效，但 JMeter 2000 QPS 压测暴露出新问题——{@code SynchronousQueue.offer}
     * 是「必须已有空闲线程在 poll 上等待」的非阻塞握手，线程刚交完任务/正在退出/刚创建的空档
     * 会 offer 失败，进而走到 {@code AbortPolicy} 拒绝；拒绝在 gRPC 侧表现为
     * {@code RejectedExecutionException} → 服务端回 RST_STREAM(INTERNAL_ERROR)，调用方看到
     * 503 / 30s deadline 超时（实测 274k 请求里 30 次）。</p>
     *
     * <p>最终配置：<b>core = max = 64 + 有界队列(2048)</b>。线程池始终有 64 个工作线程
     * （不再依赖「offer 恰好命中等待者」），队列只吸收瞬时突发；由于阻塞读已由阶段二
     * 挪到独立池，这里的任务都是亚毫秒级命令，2048 深度足以吸收任何正常突发，
     * 只有真正持续过载才会出现拒绝。</p>
     */
    @Bean(name = "grpcServerExecutor", destroyMethod = "shutdown")
    java.util.concurrent.ThreadPoolExecutor grpcServerExecutor() {
        java.util.concurrent.ThreadPoolExecutor pool = new java.util.concurrent.ThreadPoolExecutor(
                64, 64, 60L, java.util.concurrent.TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(2048),
                r -> {
                    Thread t = new Thread(r, "grpc-server-worker");
                    t.setDaemon(true);
                    return t;
                });
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    /**
     * BUG-013 阶段二：阻塞命令（XREAD/XREADGROUP 带 BLOCK）专用执行器。
     *
     * <p>gRPC 服务线程池（8/64）同时承载控制面钩子与数据面命令，阻塞读一旦挂在上面，
     * 少量并发就能把属主节点的控制面饿死（阶段一只能靠扩容兜底）。这里把阻塞命令整体
     * 转到独立池：gRPC 线程派发后立即归还，响应由本池线程异步写回。</p>
     *
     * <p>容量：{@code StreamStore} 的 BLOCKING_PERMITS(32) 已限制单节点并发阻塞读上限，
     * 超过的请求会降级为非阻塞，因此 <b>core = max = 32</b> 正好对齐许可数；队列(1024) 只做
     * 瞬时缓冲，队列里的任务拿到许可失败会立刻降级返回，不会长时间占线程。
     * 不用 {@code SynchronousQueue}：其 offer 握手失败会触发 CallerRuns，等于把阻塞读又丢回
     * gRPC 线程，阶段二白做。</p>
     */
    @Bean(name = "cacheBlockingCommandExecutor", destroyMethod = "shutdown")
    java.util.concurrent.ThreadPoolExecutor cacheBlockingCommandExecutor() {
        java.util.concurrent.ThreadPoolExecutor pool = new java.util.concurrent.ThreadPoolExecutor(
                32, 32, 60L, java.util.concurrent.TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(1024),
                r -> {
                    Thread t = new Thread(r, "cache-blocking-read");
                    t.setDaemon(true);
                    return t;
                },
                new java.util.concurrent.ThreadPoolExecutor.CallerRunsPolicy());
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    /** gRPC 宿主：服务注册（addService）与端口绑定（start）的顺序约束由 RuntimeBootstrapper 编排。 */
    @Bean
    GrpcServerHost grpcServerHost(
            @org.springframework.beans.factory.annotation.Qualifier("grpcServerExecutor")
            java.util.concurrent.ThreadPoolExecutor grpcServerExecutor) {
        // S19：统一挂载有界执行器（控制面/数据面共用宿主）
        return new GrpcServerHost().setExecutor(grpcServerExecutor);
    }

    /** OS 资源采样：CPU/内存取系统 MXBean，磁盘采样当前工作目录所在卷。 */
    @Bean
    OsResourceMonitor resourceMonitor() {
        return new OsResourceMonitor(new File("."));
    }

    /** 日志订阅/广播总线：批量写入器 publish，SSE/gRPC 推送层 subscribe。 */
    @Bean
    com.ww.runtime.log.LogBus logBus() {
        return new com.ww.runtime.log.LogBus();
    }

    // ------------------------------------------------------------------
    // membership（gRPC 服务端 + 心跳客户端一体）
    // ------------------------------------------------------------------

    /**
     * 成员关系服务。
     *
     * <p><b>addService 时机约束</b>：其 {@code start()} 内部才把自身 addService 到
     * {@link GrpcServerHost}，而 host 一旦 start 便拒绝注册——因此 RuntimeBootstrapper
     * 保证 {@code membershipService.start()} 先于 {@code nodeRuntime.start()}
     * （后者内部执行 {@code host.start(port)}）。</p>
     *
     * <p>端口适配：PeerDirectory=registry.listAlive() 排除 self；StateSink=registry.markState
     * （S12 纪元防护：他报回写比较注册表 state_epoch，陈旧决定丢弃；直证自报豁免）；
     * selfInfo=优先注册表当前视图（含最新 stateEpoch/状态），未注册（启动早期）用本地信息兜底。</p>
     */
    @Bean
    MembershipService membershipService(NodeId self,
                                        NodeRegistry registry,
                                        GrpcServerHost host,
                                        NodeRuntime nodeRuntime,
                                        OsResourceMonitor monitor,
                                        GrpcNodeCommandChannel grpcNodeCommandChannel,
                                        NodeSuspicionStore suspicionStore,
                                        RuntimeProperties props,
                                        Clock clock) {
        Supplier<com.ww.runtime.common.NodeInfo> selfInfo = () -> registry.get(self)
                .orElseGet(() -> com.ww.runtime.common.NodeInfo.of(self, props.node().host(),
                        nodeRuntime.grpcPort(), NodeState.JOINING, 0L,
                        props.node().weight(), monitor.snapshot()));
        PeerDirectory peerDirectory = () -> registry.listAlive().stream()
                .filter(info -> !info.id().equals(self))
                .toList();
        StateSink stateSink = new StateSink() {
            @Override
            public void apply(NodeId id, NodeState newState) {
                apply(id, newState, -1L, false);
            }

            @Override
            public void apply(NodeId id, NodeState newState, long observedEpoch, boolean directEvidence) {
                com.ww.runtime.common.NodeInfo current = registry.get(id).orElse(null);
                if (current == null) {
                    return; // 注册表已无此行（被清理），无需回写
                }
                // S12 纪元防护：判定基于 observedEpoch 的视图；注册表已推进（更高纪元=更新的
                // 事实，含重新注册/他实例回写）则本条为陈旧决定，丢弃。
                // 豁免：直证自报——节点自身是自身状态的绝对权威，且重新注册会重置纪元，
                // 按数字比较会把合法复活一并拦死（红线：防护不拦自报）。
                if (!directEvidence && observedEpoch >= 0 && current.stateEpoch() > observedEpoch) {
                    LOG.warn("S12: stale state write-back dropped for {} -> {} "
                                    + "(observedEpoch={} < registryEpoch={})",
                            id, newState, observedEpoch, current.stateEpoch());
                    return;
                }
                // 同态幂等：注册表已是目标态时跳过 markState（状态机禁止同态跃迁，若直接调用会因
                // gossip 视图抖动反复抛 IllegalStateTransitionException，产生大量 WARN 噪声）
                if (current.state() == newState) {
                    return;
                }
                registry.markState(id, newState);
            }
        };
        // 多级仲裁桥接：membership 只产出"本节点对 peer 的怀疑票"，票表在共享注册表，
        // 由 leader ReconcileLoop 计票达法定人数后唯一提升 DEAD（PFAIL→FAIL）。
        SuspicionSink suspicionSink = new SuspicionSink() {
            @Override
            public void vote(NodeId suspect, double phi) {
                try {
                    suspicionStore.vote(suspect, self, phi);
                } catch (RuntimeException e) {
                    LOG.warn("suspicion vote failed for {} by {}: {}", suspect, self, e.toString());
                }
            }

            @Override
            public void recall(NodeId suspect) {
                try {
                    suspicionStore.recall(suspect, self);
                } catch (RuntimeException e) {
                    LOG.debug("suspicion recall failed for {} by {}: {}", suspect, self, e.toString());
                }
            }
        };
        MembershipService service = new MembershipService(self, selfInfo, peerDirectory, stateSink,
                host, props.toMembershipConfig(), clock, suspicionSink);
        // A3：成员事件驱动驱逐已下线节点的命令通道（通道缓存不再随节点历史单调增长）；
        // 节点复活后调度器重新下发命令时通道按 target 自动重建
        service.addListener(event -> {
            if (MemberEvent.NODE_DEAD.equals(event.type())) {
                grpcNodeCommandChannel.evictNode(event.node().id());
            }
        });
        return service;
    }

    // ------------------------------------------------------------------
    // gRPC 服务端（除 MembershipService 外均由 RuntimeBootstrapper 在 host.start 前挂载）
    // ------------------------------------------------------------------

    @Bean
    MigrationServer migrationServer(CompositePartitionAdapter adapter,
                                    MigrationTaskStore store,
                                    Clock clock) {
        return new MigrationServer(adapter, store, clock);
    }

    /** ClusterControl 服务端：接收调度器（GrpcNodeCommandChannel）下发的能力生命周期命令。 */
    @Bean
    ClusterControlServer clusterControlServer(NodeId self, CapabilityManager manager) {
        return new ClusterControlServer(self, manager);
    }

    /** Health 服务端：healthy=true，detail=节点 id 与 leader 状态。 */
    @Bean
    HealthServer healthServer(NodeId self, ReconcileLoop reconcileLoop) {
        return new HealthServer(self, reconcileLoop);
    }

    /** 日志流 gRPC 服务端：对端 hub 经 server-streaming 订阅本节点日志（只推本节点，不递归 fan-out）。 */
    @Bean
    com.ww.runtime.server.log.LogStreamGrpcServer logStreamGrpcServer(com.ww.runtime.log.LogBus logBus) {
        return new com.ww.runtime.server.log.LogStreamGrpcServer(logBus);
    }

    // ------------------------------------------------------------------
    // 节点运行时（注册 / gRPC 端口绑定 / 周期心跳；start 由 RuntimeBootstrapper 驱动）
    // ------------------------------------------------------------------

    @Bean
    NodeRuntime nodeRuntime(NodeId self,
                            RuntimeProperties props,
                            NodeRegistry registry,
                            GrpcServerHost host,
                            OsResourceMonitor monitor,
                            Clock clock,
                            @Value("${server.port:8080}") int httpPort) {
        return new NodeRuntime(self, props.node().host(), props.node().grpcPort(),
                httpPort, props.node().weight(), registry, host, monitor, clock,
                props.heartbeatIntervalMs())
                .withZone(props.node().zone());
    }

    // ------------------------------------------------------------------
    // placement / capability
    // ------------------------------------------------------------------

    @Bean
    PlacementEngine placementEngine() {
        return new PlacementEngine();
    }

    @Bean
    RebalancePlanner rebalancePlanner() {
        return new RebalancePlanner();
    }

    /**
     * 数据面 placement 视图：
     * cache=本地修订快照 + 本地租约（Phase 1+2，默认）；db=每次查库（回滚开关）。
     */
    @Bean
    @Primary
    PlacementView dataPlacementView(RuntimeProperties props,
                                    PlacementStore placementStore,
                                    CachedPlacementView cachedPlacementView) {
        if ("db".equals(props.route().mode())) {
            return new PlacementViewAdapter(placementStore);
        }
        return cachedPlacementView;
    }

    /** 放置本地快照：后台轮询修订号，数据面读写只查内存。 */
    @Bean
    CachedPlacementView cachedPlacementView(PlacementStore placementStore,
                                            Clock clock,
                                            RuntimeProperties props) {
        return new CachedPlacementView(placementStore, clock,
                props.route().viewRefreshMs(),
                props.route().fullRefreshMs(),
                props.fence().safetyMarginMs());
    }

    /** 本地写租约：后台批量续约，写路径只校验内存有效期。 */
    @Bean
    PartitionLeaseManager partitionLeaseManager(PlacementStore placementStore,
                                                CachedPlacementView cachedPlacementView,
                                                NodeId self,
                                                Clock clock,
                                                RuntimeProperties props) {
        return new PartitionLeaseManager(placementStore, cachedPlacementView, self, clock,
                props.fence().leaseTtlMs(),
                props.fence().leaseRenewMs(),
                props.fence().safetyMarginMs(),
                props.fence().leaseBatchSize(),
                "cache".equals(props.route().mode()));
    }

    /** 节点端点/能力 serving 集合缓存：数据面 fan-out 与转发不再同步查注册表。 */
    @Bean
    CachedClusterDirectory cachedClusterDirectory(NodeRegistry registry,
                                                  CapabilityStateStore capabilityStateStore,
                                                  RuntimeProperties props) {
        return new CachedClusterDirectory(registry, capabilityStateStore,
                props.route().directoryRefreshMs(),
                "cache".equals(props.route().mode()));
    }

    /** Mock 能力（fencing 演示 + 迁移数据面），key→分区映射与调度器同口径。 */
    @Bean
    MockCapability mockCapability(NodeId self,
                                  PlacementView placementView,
                                  RuntimeProperties props) {
        return new MockCapability(self, placementView,
                key -> Partitioner.partition(key, props.partitionCount()));
    }

    @Bean
    MockPartitionAdapter mockPartitionAdapter(MockCapability mockCapability) {
        return new MockPartitionAdapter(mockCapability);
    }

    // ------------------------------------------------------------------
    // 数据面能力：CACHE（SimpleCache 包装）与 STORAGE（ObjectStore 包装）
    // ------------------------------------------------------------------

    /** CACHE 能力：分区口径与调度器一致（Partitioner）；AOF 目录/开关/重写缓冲上限来自 capabilities 配置。 */
    @Bean
    CacheCapability cacheCapability(NodeId self,
                                    PlacementView placementView,
                                    RuntimeProperties props) {
        return new CacheCapability(self, placementView,
                key -> Partitioner.partition(key, props.partitionCount()),
                props.capabilities().cacheAofEnabled(),
                new File(props.capabilities().cacheDataDir()),
                props.capabilities().cacheAofRewriteBufferMaxBytes())
                .withCapacityLimits(
                        props.capabilities().cacheMaxSize(),
                        props.capabilities().cacheStreamMaxLen(),
                        props.capabilities().cachePelMaxEntries(),
                        props.capabilities().cacheMaxStreams(),
                        props.capabilities().cacheMaxMemoryBytes());
    }

    /** STORAGE 本地配置：runtime.capabilities.storage-* 映射为 storage 引擎的 StorageProperties。 */
    @Bean
    com.ww.runtime.data.storage.engine.StorageProperties storageProperties(RuntimeProperties props) {
        com.ww.runtime.data.storage.engine.StorageProperties sp = new com.ww.runtime.data.storage.engine.StorageProperties();
        String drives = props.capabilities().storageDrives();
        if (drives != null && !drives.isBlank()) {
            sp.setDrives(java.util.Arrays.stream(drives.split(","))
                    .map(String::trim).filter(s -> !s.isEmpty()).toList());
        }
        sp.setRootDir(props.capabilities().storageDataDir());
        sp.setMaxObjectSize(props.capabilities().storageMaxObjectSize());
        sp.setMetadataIndexMaxEntries(props.capabilities().storageMetadataIndexMaxEntries());
        sp.setImportStagingMaxAggregates(props.capabilities().storageImportStagingMaxAggregates());
        sp.setImportStagingTimeoutMinutes(props.capabilities().storageImportStagingTimeoutMinutes());
        // P0-1 半同步复制（默认关；开启后主写落盘须等 ≥1 副本确认才应答）
        sp.setSemiSyncEnabled(props.capabilities().storageSemiSyncEnabled());
        sp.setSemiSyncTimeoutMs(props.capabilities().storageSemiSyncTimeoutMs());
        sp.setSemiSyncFailClosed(props.capabilities().storageSemiSyncFailClosed());
        return sp;
    }

    /**
     * P0-2 分区隔离数据面视图：DegradedPartitionStore 的 TTL 内存快照，
     * 注入 Storage/Cache 网关热路径（@PostConstruct 启动周期刷新）。
     */
    @Bean
    com.ww.runtime.server.degraded.DegradedPartitionCache degradedPartitionCache(
            com.ww.runtime.placement.DegradedPartitionStore degradedPartitionStore) {
        return new com.ww.runtime.server.degraded.DegradedPartitionCache(degradedPartitionStore);
    }

    /** STORAGE 能力：节点内 Set/Drive 分片仍由 SetLocator 负责，节点间分区归 runtime placement。 */
    @Bean
    StorageCapability storageCapability(NodeId self,
                                        PlacementView placementView,
                                        RuntimeProperties props,
                                        com.ww.runtime.data.storage.engine.StorageProperties storageProperties) {
        return new StorageCapability(self, placementView,
                bucketSlashKey -> Partitioner.partition(bucketSlashKey, props.partitionCount()),
                storageProperties, props.toMigrationConfig().chunkSize());
    }

    // ------------------------------------------------------------------
    // STORAGE 数据面：gRPC 服务端/客户端 + 副本复制器 + 网关
    // ------------------------------------------------------------------

    /** 对等节点目录端口适配：本地目录快照 → gRPC 数据面端点（热路径不查库）。 */
    @Bean
    com.ww.runtime.data.storage.StoragePeerDirectory storagePeerDirectory(
            CachedClusterDirectory directory) {
        return new com.ww.runtime.data.storage.StoragePeerDirectory() {
            @Override
            public java.util.Optional<PeerEndpoint> endpoint(NodeId node) {
                return directory.endpoint(node)
                        .map(info -> new PeerEndpoint(info.host(), info.grpcPort()));
            }

            @Override
            public java.util.List<NodeId> alivePeers() {
                return directory.alivePeers();
            }

            @Override
            public List<NodeId> servingPeers() {
                return directory.servingPeers(CapabilityType.STORAGE);
            }
        };
    }

    /** 存储 gRPC 客户端：网关转发/复制/fan-out 列举共用（通道按 target 缓存）。 */
    @Bean
    com.ww.runtime.data.storage.StorageGrpcClient storageGrpcClient(
            com.ww.runtime.data.storage.StoragePeerDirectory directory) {
        return new com.ww.runtime.data.storage.StorageGrpcClient(directory);
    }

    /** 存储 gRPC 服务端：ForwardPut/Get/Head/Delete + Replicate* + ListBucket + SyncBucket。 */
    @Bean
    com.ww.runtime.data.storage.StorageGrpcServer storageGrpcServer(StorageCapability capability,
                                                                    RuntimeProperties props) {
        return new com.ww.runtime.data.storage.StorageGrpcServer(capability,
                props.toMigrationConfig().chunkSize());
    }

    /** 副本复制器：写后异步复制 + backlog 重放 + 周期对账（start/stop 由 Bootstrapper 编排）。 */
    @Bean
    com.ww.runtime.data.storage.StorageReplicator storageReplicator(NodeId self,
                                                                    PlacementView placementView,
                                                                    StorageCapability capability,
                                                                    com.ww.runtime.data.storage.StorageGrpcClient client,
                                                                    com.ww.runtime.data.storage.StoragePeerDirectory directory,
                                                                    com.ww.runtime.data.storage.StorageGateway gateway,
                                                                    RuntimeProperties props) {
        com.ww.runtime.data.storage.StorageReplicator replicator =
                new com.ww.runtime.data.storage.StorageReplicator(self, placementView,
                        bucketSlashKey -> Partitioner.partition(bucketSlashKey, props.partitionCount()),
                        capability, client, directory);
        // T21：周期桶对账（fan-out 比差 + 缺失补建），随 replicator 调度器运行
        replicator.setBucketReconciler(gateway::reconcileBuckets);
        return replicator;
    }

    /** STORAGE 网关：REST 层按 placement 自动路由（本地/转发），fan-out 列举与桶广播。 */
    @Bean
    com.ww.runtime.data.storage.StorageGateway storageGateway(NodeId self,
                                                              PlacementView placementView,
                                                              StorageCapability capability,
                                                              com.ww.runtime.data.storage.StorageGrpcClient client,
                                                              com.ww.runtime.data.storage.StoragePeerDirectory directory,
                                                              RuntimeProperties props,
                                                              com.ww.runtime.server.degraded.DegradedPartitionCache degradedCache) {
        return new com.ww.runtime.data.storage.StorageGateway(self, placementView,
                bucketSlashKey -> Partitioner.partition(bucketSlashKey, props.partitionCount()),
                capability, client, directory, degradedCache);
    }

    // ------------------------------------------------------------------
    // CACHE 数据面：gRPC 服务端/客户端 + 网关（对齐 STORAGE 数据面装配）
    // ------------------------------------------------------------------

    /** 缓存对等节点目录端口适配：本地目录快照 → gRPC 数据面端点（热路径不查库）。 */
    @Bean
    com.ww.runtime.data.cache.CachePeerDirectory cachePeerDirectory(
            CachedClusterDirectory directory,
            com.ww.runtime.cluster.NodeRegistry nodeRegistry) {
        return new com.ww.runtime.data.cache.CachePeerDirectory() {
            @Override
            public java.util.Optional<PeerEndpoint> endpoint(NodeId node) {
                return directory.endpoint(node)
                        .map(info -> new PeerEndpoint(info.host(), info.grpcPort()));
            }

            @Override
            public java.util.List<NodeId> alivePeers() {
                return directory.alivePeers();
            }

            @Override
            public List<NodeId> servingPeers() {
                return directory.servingPeers(CapabilityType.CACHE);
            }

            /**
             * BUG-016：注册表中存在、CACHE desired=ACTIVE、但当前不在 serving 集合的节点
             * （宕机或目录未收敛）。DEAD 墓碑但 desired 仍 ACTIVE 的节点也计入，
             * 让 /cache/stats 可感知缺失。
             */
            @Override
            public List<NodeId> missingNodes() {
                Set<NodeId> serving = new java.util.HashSet<>(directory.servingPeers(CapabilityType.CACHE));
                return nodeRegistry.listAll().stream()
                        .map(info -> info.id())
                        .filter(id -> !serving.contains(id))
                        .toList();
            }
        };
    }

    /** 缓存 gRPC 客户端：网关转发（通道按 target 缓存）。 */
    @Bean
    com.ww.runtime.data.cache.CacheGrpcClient cacheGrpcClient(
            com.ww.runtime.data.cache.CachePeerDirectory directory) {
        return new com.ww.runtime.data.cache.CacheGrpcClient(directory);
    }

    /** 缓存 gRPC 服务端：ForwardPut/Get/Delete（属主端 fencing 生效）；阻塞命令走独立池。 */
    @Bean
    com.ww.runtime.data.cache.CacheGrpcServer cacheGrpcServer(
            CacheCapability capability,
            @org.springframework.beans.factory.annotation.Qualifier("cacheBlockingCommandExecutor")
            java.util.concurrent.ThreadPoolExecutor cacheBlockingCommandExecutor) {
        return new com.ww.runtime.data.cache.CacheGrpcServer(capability, cacheBlockingCommandExecutor);
    }

    /** CACHE 网关：REST 层按 placement 自动路由（本地/转发），fan-out 列举/计数，客户端无需感知拓扑。 */
    @Bean
    com.ww.runtime.data.cache.CacheGateway cacheGateway(NodeId self,
                                                        PlacementView placementView,
                                                        CacheCapability capability,
                                                        com.ww.runtime.data.cache.CacheGrpcClient client,
                                                        com.ww.runtime.data.cache.CachePeerDirectory directory,
                                                        RuntimeProperties props,
                                                        com.ww.runtime.server.degraded.DegradedPartitionCache degradedCache) {
        return new com.ww.runtime.data.cache.CacheGateway(self, placementView,
                key -> Partitioner.partition(key, props.partitionCount()),
                capability, client, directory, degradedCache);
    }

    @Bean
    CachePartitionAdapter cachePartitionAdapter(CacheCapability cacheCapability) {
        return new CachePartitionAdapter(cacheCapability);
    }

    @Bean
    StoragePartitionAdapter storagePartitionAdapter(StorageCapability storageCapability) {
        return new StoragePartitionAdapter(storageCapability);
    }

    /** 多能力分区数据适配器：MigrationEngine/MigrationServer 注入本组合，按 capability 分发。 */
    @Bean
    CompositePartitionAdapter compositePartitionAdapter(MockPartitionAdapter mock,
                                                        CachePartitionAdapter cache,
                                                        StoragePartitionAdapter storage) {
        return new CompositePartitionAdapter(java.util.Map.of(
                "MOCK", (PartitionDataAdapter) mock,
                "CACHE", cache,
                "STORAGE", storage));
    }

    /**
     * 节点感知路由适配器：迁移引擎经它按任务 source/target 把数据面调用路由到
     * 「本地组合适配器 | 远端节点」——跨节点数据搬迁的核心接线（能力无关）。
     * resolver 从 NodeRegistry 解析 ACTIVE 节点的 gRPC 端点。
     */
    @Bean
    com.ww.runtime.migration.RoutingPartitionAdapter routingPartitionAdapter(
            CompositePartitionAdapter composite,
            NodeId self,
            NodeRegistry registry) {
        return new com.ww.runtime.migration.RoutingPartitionAdapter(composite, self,
                node -> registry.get(node)
                        .filter(info -> info.state() == NodeState.ACTIVE)
                        .map(info -> new com.ww.runtime.migration.RoutingPartitionAdapter.Endpoint(
                                info.host(), info.grpcPort())));
    }

    /** 启动清扫器：放置表引导后裁剪本机各能力的非属主分区数据（能力无关）。
     * P0-2：DEGRADED 隔离分区（死亡属主页上的最后副本）纳入保留规则，绝不误删。 */
    @Bean
    com.ww.runtime.server.cache.PartitionSweeper partitionSweeper(
            CompositePartitionAdapter composite,
            com.ww.runtime.placement.PlacementStore placementStore,
            com.ww.runtime.migration.MigrationTaskStore migrationTaskStore,
            NodeId self,
            com.ww.runtime.placement.DegradedPartitionStore degradedPartitionStore) {
        return new com.ww.runtime.server.cache.PartitionSweeper(
                composite, placementStore, migrationTaskStore, self, degradedPartitionStore);
    }

    @Bean
    CapabilityManager capabilityManager(NodeId self, CapabilityStateStore store, Clock clock) {
        return new CapabilityManager(self, store, clock);
    }

    // ------------------------------------------------------------------
    // 节点命令通道：GrpcNodeCommandChannel 内建 self 本地回退（node==self 走
    // LocalNodeCommandChannel 进程内直连，其余经 NodeRegistry 解析 host:grpcPort 远程下发）
    // ------------------------------------------------------------------

    @Bean
    LocalNodeCommandChannel localNodeCommandChannel(NodeId self, CapabilityManager manager) {
        return new LocalNodeCommandChannel(self, manager);
    }

    @Bean
    GrpcNodeCommandChannel grpcNodeCommandChannel(NodeId self,
                                                  LocalNodeCommandChannel local,
                                                  NodeRegistry registry) {
        return new GrpcNodeCommandChannel(self, local, registry);
    }

    // ------------------------------------------------------------------
    // migration / scheduler
    // ------------------------------------------------------------------

    @Bean
    MigrationEngine migrationEngine(MigrationTaskStore store,
                                    com.ww.runtime.migration.RoutingPartitionAdapter adapter,
                                    PlacementStore placementStore,
                                    RuntimeProperties props,
                                    Clock clock) {
        return new MigrationEngine(store, adapter, placementStore, props.toMigrationConfig(), clock);
    }

    /** MigrationCoordinator 适配器：scheduler 的迁移协调端口委托 MigrationEngine.migrateAndWait。 */
    @Bean
    RuntimeMigrationCoordinator runtimeMigrationCoordinator(MigrationEngine engine) {
        return new RuntimeMigrationCoordinator(engine);
    }

    @Bean
    ReconcileLoop reconcileLoop(NodeId self,
                                com.ww.runtime.scheduler.LeaderService leaderService,
                                NodeRegistry registry,
                                CapabilityStateStore capabilityStore,
                                PlacementStore placementStore,
                                PlacementEngine engine,
                                RebalancePlanner planner,
                                GrpcNodeCommandChannel commands,
                                RuntimeMigrationCoordinator migration,
                                DecommissionDriver decommission,
                                NodeSuspicionStore suspicionStore,
                                com.ww.runtime.placement.DegradedPartitionStore degradedPartitionStore,
                                RuntimeProperties props,
                                Clock clock) {
        return new ReconcileLoop(self, leaderService, registry, capabilityStore, placementStore,
                engine, planner, commands, migration, decommission, props.toSchedulerConfig(), clock,
                suspicionStore, degradedPartitionStore);
    }

    /** 期望态写入器（§60：管理面只写期望态，含清空最后 ACTIVE 节点保护）。 */
    @Bean
    DesiredStateWriter desiredStateWriter(CapabilityStateStore store) {
        return new DesiredStateWriter(store);
    }

    /** 退役流程编排器（由 ReconcileLoop 每周期驱动）。 */
    @Bean
    RuntimeDecommissionCoordinator runtimeDecommissionCoordinator(DecommissionStore decommissionStore,
                                                                   NodeRegistry registry,
                                                                   CapabilityStateStore capabilityStore,
                                                                   PlacementStore placementStore,
                                                                   PlacementEngine engine,
                                                                   RuntimeProperties props,
                                                                   Clock clock) {
        return new RuntimeDecommissionCoordinator(decommissionStore, registry, capabilityStore,
                placementStore, engine, props.toSchedulerConfig(), clock);
    }

    /** 退役准入与预检服务（REST 端点调用）。 */
    @Bean
    DecommissionService decommissionService(NodeRegistry registry,
                                            CapabilityStateStore capabilityStore,
                                            PlacementStore placementStore,
                                            DesiredStateWriter desiredStateWriter,
                                            DecommissionStore decommissionStore,
                                            CacheCapability cacheCapability,
                                            com.ww.runtime.data.cache.CacheGrpcClient cacheGrpcClient,
                                            StorageCapability storageCapability,
                                            com.ww.runtime.data.storage.StorageGrpcClient storageGrpcClient,
                                            MigrationTaskStore migrationTaskStore,
                                            NodeId self,
                                            Clock clock) {
        return new DecommissionService(registry, capabilityStore, placementStore, desiredStateWriter,
                decommissionStore, cacheCapability, cacheGrpcClient, storageCapability, storageGrpcClient,
                migrationTaskStore, self, clock);
    }

    // ------------------------------------------------------------------
    // 节点监控（monitor 核心 Spring-free，此处组装；启停编排在 RuntimeBootstrapper）
    // ------------------------------------------------------------------

    /** OS 采集器：CPU/内存走系统 MXBean，挂载点自动探测（读不到 /proc/mounts 时退化为盘符根）。 */
    @Bean
    com.ww.runtime.monitor.OsCollector osCollector() {
        return new com.ww.runtime.monitor.OsCollector();
    }

    @Bean
    com.ww.runtime.monitor.IoCollector ioCollector(Clock clock) {
        return new com.ww.runtime.monitor.IoCollector(clock);
    }

    @Bean
    com.ww.runtime.monitor.NetCollector netCollector(Clock clock) {
        return new com.ww.runtime.monitor.NetCollector(clock);
    }

    @Bean
    com.ww.runtime.monitor.JvmCollector jvmCollector() {
        return new com.ww.runtime.monitor.JvmCollector();
    }

    /** 动态配置源：rt_cluster_config 覆盖行 + 启动默认值合并（version 未变走缓存）。 */
    @Bean
    com.ww.runtime.monitor.MonitorConfigSource monitorConfigSource(
            com.ww.runtime.cluster.ClusterConfigStore clusterConfigStore,
            RuntimeProperties props,
            tools.jackson.databind.ObjectMapper objectMapper) {
        return new com.ww.runtime.server.monitor.ClusterMonitorConfigSource(
                clusterConfigStore, props.toMonitorConfig(), objectMapper);
    }

    /** 采样器：单线程 tick（采样/配置轮询/刷盘/保留清理），start/stop 由 Bootstrapper 编排。 */
    @Bean
    com.ww.runtime.monitor.MonitorSampler monitorSampler(NodeId self,
                                                         RuntimeProperties props,
                                                         com.ww.runtime.monitor.OsCollector osCollector,
                                                         com.ww.runtime.monitor.IoCollector ioCollector,
                                                         com.ww.runtime.monitor.NetCollector netCollector,
                                                         com.ww.runtime.monitor.JvmCollector jvmCollector,
                                                         com.ww.runtime.monitor.MonitorStore monitorStore,
                                                         com.ww.runtime.monitor.MonitorConfigSource monitorConfigSource,
                                                         Clock clock) {
        return new com.ww.runtime.monitor.MonitorSampler(self, props.toMonitorConfig(),
                monitorConfigSource, osCollector, ioCollector, netCollector, jvmCollector,
                monitorStore, clock);
    }

    // ------------------------------------------------------------------
    // 启动/停机编排（SmartLifecycle：phase=MAX_VALUE，最后启动、最先停机）
    // ------------------------------------------------------------------

    @Bean
    RuntimeBootstrapper runtimeBootstrapper(ObjectProvider<DataSource> dataSource,
                                            RuntimeProperties props,
                                            NodeId self,
                                            GrpcServerHost grpcHost,
                                            MembershipService membershipService,
                                            MigrationServer migrationServer,
                                            ClusterControlServer clusterControlServer,
                                            HealthServer healthServer,
                                            com.ww.runtime.server.log.LogStreamGrpcServer logStreamGrpcServer,
                                            NodeRuntime nodeRuntime,
                                            CapabilityManager capabilityManager,
                                            CapabilityStateStore capabilityStateStore,
                                            MockCapability mockCapability,
                                            CacheCapability cacheCapability,
                                            StorageCapability storageCapability,
                                            com.ww.runtime.data.cache.CacheGrpcServer cacheGrpcServer,
                                            com.ww.runtime.data.cache.CacheGrpcClient cacheGrpcClient,
                                            com.ww.runtime.data.storage.StorageGrpcServer storageGrpcServer,
                                            com.ww.runtime.data.storage.StorageReplicator storageReplicator,
                                            com.ww.runtime.data.storage.StorageGrpcClient storageGrpcClient,
                                            DesiredStateWriter desiredStateWriter,
                                            GrpcNodeCommandChannel grpcCommandChannel,
                                            MigrationEngine migrationEngine,
                                            ReconcileLoop reconcileLoop,
                                            com.ww.runtime.server.cache.PartitionSweeper partitionSweeper,
                                            com.ww.runtime.migration.RoutingPartitionAdapter routingPartitionAdapter,
                                            com.ww.runtime.server.security.RbacSeeder rbacSeeder,
                                            com.ww.runtime.server.lb.LbRefresher lbRefresher,
                                            com.ww.runtime.monitor.MonitorSampler monitorSampler,
                                            ObjectProvider<com.ww.runtime.server.store.ShadowModeSupport> shadowSupport) {
        return new RuntimeBootstrapper(dataSource, props, self, grpcHost, membershipService,
                migrationServer, clusterControlServer, healthServer, logStreamGrpcServer, nodeRuntime,
                capabilityManager, capabilityStateStore, mockCapability, cacheCapability, storageCapability,
                cacheGrpcServer, cacheGrpcClient, storageGrpcServer, storageReplicator, storageGrpcClient,
                desiredStateWriter, grpcCommandChannel,
                migrationEngine, reconcileLoop, partitionSweeper, routingPartitionAdapter, rbacSeeder,
                lbRefresher, monitorSampler, shadowSupport);
    }

    // ------------------------------------------------------------------
    // 持久化双模式：jdbc（默认）/ memory
    // ------------------------------------------------------------------

    /** jdbc 模式：DataSource 由 starter-jdbc 自动装配（HikariCP + spring.datasource.*）。 */
    @Configuration
    @ConditionalOnProperty(name = "runtime.store", havingValue = "jdbc", matchIfMissing = true)
    static class JdbcStoreConfiguration {

        @Bean
        JdbcNodeRegistry nodeRegistry(DataSource dataSource) {
            return new JdbcNodeRegistry(dataSource);
        }

        @Bean
        JdbcCapabilityStateStore capabilityStateStore(DataSource dataSource, Clock clock) {
            return new JdbcCapabilityStateStore(dataSource, clock);
        }

        @Bean
        JdbcPlacementStore placementStore(DataSource dataSource) {
            return new JdbcPlacementStore(dataSource);
        }

        @Bean
        com.ww.runtime.placement.JdbcDegradedPartitionStore degradedPartitionStore(DataSource dataSource) {
            return new com.ww.runtime.placement.JdbcDegradedPartitionStore(dataSource);
        }

        @Bean
        JdbcLeaseStore leaseStore(DataSource dataSource, Clock clock) {
            return new JdbcLeaseStore(dataSource, clock);
        }

        @Bean
        com.ww.runtime.scheduler.LeaderService leaderService(LeaseStore leaseStore, NodeId self,
                                                             RuntimeProperties props) {
            return new com.ww.runtime.scheduler.LeaseStoreLeaderService(
                    leaseStore, self, props.toSchedulerConfig().ttlMillis());
        }

        @Bean
        JdbcMigrationTaskStore migrationTaskStore(DataSource dataSource, Clock clock) {
            return new JdbcMigrationTaskStore(dataSource, clock);
        }

        @Bean
        JdbcDecommissionStore decommissionStore(DataSource dataSource, Clock clock) {
            return new JdbcDecommissionStore(dataSource, clock);
        }

        @Bean
        JdbcNodeSuspicionStore nodeSuspicionStore(DataSource dataSource, Clock clock) {
            return new JdbcNodeSuspicionStore(dataSource, clock);
        }

        @Bean
        com.ww.runtime.cluster.ClusterConfigStore clusterConfigStore(DataSource dataSource) {
            return new com.ww.runtime.cluster.JdbcClusterConfigStore(dataSource);
        }

        @Bean
        com.ww.runtime.monitor.MonitorStore monitorStore(DataSource dataSource, NodeId self) {
            return new com.ww.runtime.monitor.JdbcMonitorStore(dataSource, self);
        }
    }

    /** memory 模式：全部进程内实现，不建 DataSource、不执行 DDL（单测/单机演示）。 */
    @Configuration
    @ConditionalOnProperty(name = "runtime.store", havingValue = "memory")
    static class MemoryStoreConfiguration {

        @Bean
        InMemoryNodeRegistry nodeRegistry() {
            return new InMemoryNodeRegistry();
        }

        @Bean
        InMemoryCapabilityStateStore capabilityStateStore(Clock clock) {
            return new InMemoryCapabilityStateStore(clock);
        }

        @Bean
        InMemoryPlacementStore placementStore() {
            return new InMemoryPlacementStore();
        }

        @Bean
        com.ww.runtime.placement.InMemoryDegradedPartitionStore degradedPartitionStore() {
            return new com.ww.runtime.placement.InMemoryDegradedPartitionStore();
        }

        @Bean
        InMemoryLeaseStore leaseStore(Clock clock) {
            return new InMemoryLeaseStore(clock);
        }

        @Bean
        com.ww.runtime.scheduler.LeaderService leaderService(LeaseStore leaseStore, NodeId self,
                                                             RuntimeProperties props) {
            return new com.ww.runtime.scheduler.LeaseStoreLeaderService(
                    leaseStore, self, props.toSchedulerConfig().ttlMillis());
        }

        @Bean
        InMemoryMigrationTaskStore migrationTaskStore(Clock clock) {
            return new InMemoryMigrationTaskStore(clock);
        }

        @Bean
        InMemoryDecommissionStore decommissionStore(Clock clock) {
            return new InMemoryDecommissionStore(clock);
        }

        @Bean
        InMemoryNodeSuspicionStore nodeSuspicionStore(Clock clock) {
            return new InMemoryNodeSuspicionStore(clock);
        }

        @Bean
        com.ww.runtime.cluster.ClusterConfigStore clusterConfigStore() {
            return new com.ww.runtime.cluster.InMemoryClusterConfigStore();
        }

        /** memory 模式不落库：采样/SSE 实时链路照常，历史查询为空。 */
        @Bean
        com.ww.runtime.monitor.MonitorStore monitorStore() {
            return new com.ww.runtime.monitor.NullMonitorStore();
        }
    }

    // ------------------------------------------------------------------
    // S2 影子双写：JDBC 主 + Raft 影子（runtime.shadow.raft-enabled=true 时激活）
    // ------------------------------------------------------------------

    @Configuration
    @ConditionalOnProperty(name = "runtime.shadow.raft-enabled", havingValue = "true")
    static class ShadowRaftConfiguration {

        @Bean
        com.ww.runtime.server.store.ShadowModeSupport shadowModeSupport(
                RuntimeProperties props,
                NodeId self,
                Clock clock,
                ObjectProvider<DataSource> dataSource,
                ObjectProvider<NodeRegistry> nodeRegistry,
                ObjectProvider<PlacementStore> placementStore,
                ObjectProvider<CapabilityStateStore> capabilityStateStore,
                ObjectProvider<MigrationTaskStore> migrationTaskStore,
                ObjectProvider<com.ww.runtime.cluster.decommission.DecommissionStore> decommissionStore,
                ObjectProvider<com.ww.runtime.cluster.ClusterConfigStore> clusterConfigStore,
                ObjectProvider<com.ww.runtime.cluster.NodeSuspicionStore> suspicionStore,
                ObjectProvider<com.ww.runtime.placement.DegradedPartitionStore> degradedStore) {
            return new com.ww.runtime.server.store.ShadowModeSupport(
                    props.toRaftRuntimeConfig(self), clock,
                    props.shadow().compareIntervalMs(),
                    props.fence().leaseTtlMs() + props.fence().safetyMarginMs(),
                    props.shadow().queueCapacity(),
                    dataSource, nodeRegistry, placementStore, capabilityStateStore,
                    migrationTaskStore, decommissionStore, clusterConfigStore,
                    suspicionStore, degradedStore);
        }

        /**
         * 影子包装 BPP：只对 Jdbc* 主 store 实例做代理包装（返回仅实现端口的 Proxy，
         * server 内无按 Jdbc 具体类型注入的消费方，已核实）。static 避免 BPP 提前实例化告警。
         */
        @Bean
        static org.springframework.beans.factory.config.BeanPostProcessor shadowStorePostProcessor(
                ObjectProvider<com.ww.runtime.server.store.ShadowModeSupport> support) {
            return new org.springframework.beans.factory.config.BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    com.ww.runtime.server.store.ShadowModeSupport shadow = support.getIfAvailable();
                    if (shadow == null) {
                        return bean;
                    }
                    if (bean instanceof JdbcNodeRegistry impl) {
                        return shadow.wrapIfShadowable(NodeRegistry.class, impl);
                    }
                    if (bean instanceof JdbcPlacementStore impl) {
                        return shadow.wrapIfShadowable(PlacementStore.class, impl);
                    }
                    if (bean instanceof JdbcCapabilityStateStore impl) {
                        return shadow.wrapIfShadowable(CapabilityStateStore.class, impl);
                    }
                    if (bean instanceof JdbcMigrationTaskStore impl) {
                        return shadow.wrapIfShadowable(MigrationTaskStore.class, impl);
                    }
                    if (bean instanceof com.ww.runtime.cluster.decommission.JdbcDecommissionStore impl) {
                        return shadow.wrapIfShadowable(
                                com.ww.runtime.cluster.decommission.DecommissionStore.class, impl);
                    }
                    if (bean instanceof com.ww.runtime.cluster.JdbcClusterConfigStore impl) {
                        return shadow.wrapIfShadowable(
                                com.ww.runtime.cluster.ClusterConfigStore.class, impl);
                    }
                    if (bean instanceof com.ww.runtime.cluster.JdbcNodeSuspicionStore impl) {
                        return shadow.wrapIfShadowable(
                                com.ww.runtime.cluster.NodeSuspicionStore.class, impl);
                    }
                    if (bean instanceof com.ww.runtime.placement.JdbcDegradedPartitionStore impl) {
                        return shadow.wrapIfShadowable(
                                com.ww.runtime.placement.DegradedPartitionStore.class, impl);
                    }
                    return bean;
                }
            };
        }
    }

    // ------------------------------------------------------------------
    // S3 事实源翻转：runtime.store=raft —— 控制面元数据以 Ratis 状态机为权威，
    // PG 降级为只读投影（PgProjector）+ rt_log/monitor/rbac 日志库。
    // 回退开关：runtime.store=raft→jdbc 一键回退（前提：投影器持续运行保持
    // rt_* 表新鲜；JdbcLeaseStore/rt_scheduler_lease 保留一个版本再删）。
    // ------------------------------------------------------------------

    @Configuration
    @ConditionalOnProperty(name = "runtime.store", havingValue = "raft")
    static class RaftStoreConfiguration {

        /**
         * Raft 节点在 bean 初始化期即启动（早于所有 SmartLifecycle，
         * 保证 RuntimeBootstrapper 的节点注册可走共识）。
         */
        @Bean(initMethod = "start", destroyMethod = "close")
        com.ww.runtime.consensus.RaftNodeBootstrap raftNodeBootstrap(RuntimeProperties props, NodeId self) {
            return new com.ww.runtime.consensus.RaftNodeBootstrap(props.toRaftRuntimeConfig(self));
        }

        private static com.ww.runtime.consensus.impl.CommandSink sinkOf(
                com.ww.runtime.consensus.RaftNodeBootstrap raft) {
            return raft.gateway()::send;
        }

        @Bean
        NodeRegistry nodeRegistry(com.ww.runtime.consensus.RaftNodeBootstrap raft, Clock clock) {
            return new com.ww.runtime.consensus.impl.RaftNodeRegistry(
                    raft.stateMachine(), sinkOf(raft), clock);
        }

        @Bean
        PlacementStore placementStore(com.ww.runtime.consensus.RaftNodeBootstrap raft,
                                      RuntimeProperties props, Clock clock) {
            return new com.ww.runtime.consensus.impl.RaftPlacementStore(
                    raft.stateMachine(), sinkOf(raft), clock,
                    props.fence().leaseTtlMs() + props.fence().safetyMarginMs());
        }

        @Bean
        com.ww.runtime.placement.DegradedPartitionStore degradedPartitionStore(
                com.ww.runtime.consensus.RaftNodeBootstrap raft, Clock clock) {
            return new com.ww.runtime.consensus.impl.RaftDegradedPartitionStore(
                    raft.stateMachine(), sinkOf(raft), clock);
        }

        @Bean
        CapabilityStateStore capabilityStateStore(com.ww.runtime.consensus.RaftNodeBootstrap raft,
                                                  Clock clock) {
            return new com.ww.runtime.consensus.impl.RaftCapabilityStateStore(
                    raft.stateMachine(), sinkOf(raft), clock);
        }

        @Bean
        MigrationTaskStore migrationTaskStore(com.ww.runtime.consensus.RaftNodeBootstrap raft,
                                              Clock clock) {
            return new com.ww.runtime.consensus.impl.RaftMigrationTaskStore(
                    raft.stateMachine(), sinkOf(raft), clock);
        }

        @Bean
        DecommissionStore decommissionStore(com.ww.runtime.consensus.RaftNodeBootstrap raft,
                                            Clock clock) {
            return new com.ww.runtime.consensus.impl.RaftDecommissionStore(
                    raft.stateMachine(), sinkOf(raft), clock);
        }

        @Bean
        NodeSuspicionStore nodeSuspicionStore(com.ww.runtime.consensus.RaftNodeBootstrap raft,
                                              Clock clock) {
            return new com.ww.runtime.consensus.impl.RaftNodeSuspicionStore(
                    raft.stateMachine(), sinkOf(raft), clock);
        }

        @Bean
        com.ww.runtime.cluster.ClusterConfigStore clusterConfigStore(
                com.ww.runtime.consensus.RaftNodeBootstrap raft, Clock clock) {
            return new com.ww.runtime.consensus.impl.RaftClusterConfigStore(
                    raft.stateMachine(), sinkOf(raft), clock);
        }

        /** 领导权 = Raft leader（epoch = term）；不再需要租约表。 */
        @Bean
        com.ww.runtime.scheduler.LeaderService leaderService(
                com.ww.runtime.consensus.RaftNodeBootstrap raft) {
            return new com.ww.runtime.consensus.RaftLeaderService(raft);
        }

        /** 监控时序仍走 PG（高频可丢，不进共识）。 */
        @Bean
        com.ww.runtime.monitor.MonitorStore monitorStore(DataSource dataSource, NodeId self) {
            return new com.ww.runtime.monitor.JdbcMonitorStore(dataSource, self);
        }

        /** RBAC 安全域仍走 PG（组件扫描版 JdbcRbacStore 只认 store=jdbc，raft 模式在此显式提供）。 */
        @Bean
        com.ww.runtime.server.security.RbacStore rbacStore(DataSource dataSource) {
            return new com.ww.runtime.server.security.JdbcRbacStore(dataSource);
        }

        /** leader 专属投影器：状态机 → rt_* 只读索引（UI/Admin/运维 SQL 体验不变）。 */
        @Bean(initMethod = "start", destroyMethod = "close")
        com.ww.runtime.server.projection.PgProjector pgProjector(
                DataSource dataSource,
                com.ww.runtime.consensus.RaftNodeBootstrap raft,
                com.ww.runtime.scheduler.LeaderService leaderService,
                RuntimeProperties props) {
            return new com.ww.runtime.server.projection.PgProjector(
                    dataSource, raft.stateMachine(), props.projection().intervalMs(),
                    leaderService::isSelfLeader);
        }
    }
}
