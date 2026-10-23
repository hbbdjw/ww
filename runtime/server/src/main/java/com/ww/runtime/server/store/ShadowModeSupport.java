package com.ww.runtime.server.store;

import com.ww.runtime.capability.CapabilityStateStore;
import com.ww.runtime.cluster.ClusterConfigStore;
import com.ww.runtime.cluster.NodeRegistry;
import com.ww.runtime.cluster.NodeSuspicionStore;
import com.ww.runtime.cluster.decommission.DecommissionStore;
import com.ww.runtime.common.Clock;
import com.ww.runtime.consensus.ConsensusException;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.consensus.RaftCommandGateway;
import com.ww.runtime.consensus.RaftNodeBootstrap;
import com.ww.runtime.consensus.RaftRuntimeConfig;
import com.ww.runtime.consensus.impl.CommandSink;
import com.ww.runtime.consensus.impl.RaftCapabilityStateStore;
import com.ww.runtime.consensus.impl.RaftClusterConfigStore;
import com.ww.runtime.consensus.impl.RaftDegradedPartitionStore;
import com.ww.runtime.consensus.impl.RaftDecommissionStore;
import com.ww.runtime.consensus.impl.RaftMigrationTaskStore;
import com.ww.runtime.consensus.impl.RaftNodeRegistry;
import com.ww.runtime.consensus.impl.RaftNodeSuspicionStore;
import com.ww.runtime.consensus.impl.RaftPlacementStore;
import com.ww.runtime.migration.MigrationTaskStore;
import com.ww.runtime.placement.DegradedPartitionStore;
import com.ww.runtime.placement.PlacementStore;
import com.ww.runtime.proto.consensus.BootstrapImportCmd;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.SmartLifecycle;

import javax.sql.DataSource;
import java.io.IOException;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 影子模式总控（S2）：内嵌一个 Raft 节点作为 JDBC 主写的影子副本。
 *
 * <p>生命周期：phase 早于 {@code RuntimeBootstrapper}，先起 Raft server；
 * bootstrapper 完成 Schema bootstrap 后回调 {@link #importIfNeeded()} 把
 * JDBC 存量一次性导入状态机，随后周期任务做全量归一化比对。</p>
 *
 * <p>影子链路任何失败只计数告警，绝不影响主链路。</p>
 */
public final class ShadowModeSupport implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(ShadowModeSupport.class);

    public static final int PHASE = Integer.MAX_VALUE - 100;

    private final RaftRuntimeConfig raftConfig;
    private final Clock clock;
    private final long compareIntervalMs;
    private final long fenceDelayMillis;
    private final ObjectProvider<DataSource> dataSource;
    private final ObjectProvider<NodeRegistry> nodeRegistry;
    private final ObjectProvider<PlacementStore> placementStore;
    private final ObjectProvider<CapabilityStateStore> capabilityStore;
    private final ObjectProvider<MigrationTaskStore> migrationTaskStore;
    private final ObjectProvider<DecommissionStore> decommissionStore;
    private final ObjectProvider<ClusterConfigStore> clusterConfigStore;
    private final ObjectProvider<NodeSuspicionStore> suspicionStore;
    private final ObjectProvider<DegradedPartitionStore> degradedStore;

    private final ControlPlaneStateMachine stateMachine = new ControlPlaneStateMachine();
    private final ShadowExecutor executor;
    private final RaftNodeBootstrap raftNode;

    private volatile RaftCommandGateway gateway;
    private volatile JdbcStateDumper dumper;
    private volatile boolean running;
    private volatile boolean imported;
    private ScheduledExecutorService compareScheduler;
    private final AtomicInteger lastDiffCount = new AtomicInteger(-1);
    private final AtomicLong lastCompareAtMillis = new AtomicLong();
    private final AtomicLong compareRuns = new AtomicLong();

    public ShadowModeSupport(RaftRuntimeConfig raftConfig,
                             Clock clock,
                             long compareIntervalMs,
                             long fenceDelayMillis,
                             int queueCapacity,
                             ObjectProvider<DataSource> dataSource,
                             ObjectProvider<NodeRegistry> nodeRegistry,
                             ObjectProvider<PlacementStore> placementStore,
                             ObjectProvider<CapabilityStateStore> capabilityStore,
                             ObjectProvider<MigrationTaskStore> migrationTaskStore,
                             ObjectProvider<DecommissionStore> decommissionStore,
                             ObjectProvider<ClusterConfigStore> clusterConfigStore,
                             ObjectProvider<NodeSuspicionStore> suspicionStore,
                             ObjectProvider<DegradedPartitionStore> degradedStore) {
        this.raftConfig = raftConfig;
        this.clock = clock;
        this.compareIntervalMs = compareIntervalMs;
        this.fenceDelayMillis = fenceDelayMillis;
        this.dataSource = dataSource;
        this.nodeRegistry = nodeRegistry;
        this.placementStore = placementStore;
        this.capabilityStore = capabilityStore;
        this.migrationTaskStore = migrationTaskStore;
        this.decommissionStore = decommissionStore;
        this.clusterConfigStore = clusterConfigStore;
        this.suspicionStore = suspicionStore;
        this.degradedStore = degradedStore;
        this.executor = new ShadowExecutor(queueCapacity);
        this.raftNode = new RaftNodeBootstrap(raftConfig, stateMachine);
    }

    // ---- 影子 store（late-binding gateway：start 前提交计入 errored） ----

    private CommandSink lazySink() {
        return command -> {
            RaftCommandGateway current = gateway;
            if (current == null) {
                throw new ConsensusException("shadow raft node not started yet", null);
            }
            return current.send(command);
        };
    }

    /** BPP 装配用：按端口类型返回对应影子 store（未识别类型返回 null，不包装）。 */
    public Object shadowStoreFor(Class<?> iface) {
        CommandSink sink = lazySink();
        if (iface == NodeRegistry.class) {
            return new RaftNodeRegistry(stateMachine, sink, clock);
        }
        if (iface == PlacementStore.class) {
            return new RaftPlacementStore(stateMachine, sink, clock, fenceDelayMillis);
        }
        if (iface == CapabilityStateStore.class) {
            return new RaftCapabilityStateStore(stateMachine, sink, clock);
        }
        if (iface == MigrationTaskStore.class) {
            return new RaftMigrationTaskStore(stateMachine, sink, clock);
        }
        if (iface == DecommissionStore.class) {
            return new RaftDecommissionStore(stateMachine, sink, clock);
        }
        if (iface == ClusterConfigStore.class) {
            return new RaftClusterConfigStore(stateMachine, sink, clock);
        }
        if (iface == NodeSuspicionStore.class) {
            return new RaftNodeSuspicionStore(stateMachine, sink, clock);
        }
        if (iface == DegradedPartitionStore.class) {
            return new RaftDegradedPartitionStore(stateMachine, sink, clock);
        }
        return null;
    }

    /** 主 store 包装入口（BeanPostProcessor 调用）。 */
    @SuppressWarnings("unchecked")
    public <T> T wrapIfShadowable(Class<T> iface, T primary) {
        Object shadow = shadowStoreFor(iface);
        return shadow == null ? primary : ShadowStores.wrap(iface, primary, (T) shadow, executor);
    }

    // ---- 生命周期 ----

    @Override
    public void start() {
        try {
            raftNode.start();
            gateway = raftNode.gateway();
            dumper = new JdbcStateDumper(dataSource.getObject(), nodeRegistry.getObject(),
                    placementStore.getObject(), capabilityStore.getObject(),
                    migrationTaskStore.getObject(), degradedStore.getObject());
            compareScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "rt-shadow-compare");
                thread.setDaemon(true);
                return thread;
            });
            compareScheduler.scheduleWithFixedDelay(this::compareOnceSafely,
                    compareIntervalMs, compareIntervalMs, TimeUnit.MILLISECONDS);
            running = true;
            LOG.info("shadow raft node started: voters={} compareIntervalMs={}",
                    raftConfig.voters(), compareIntervalMs);
        } catch (IOException e) {
            throw new IllegalStateException("shadow raft node failed to start", e);
        }
    }

    @Override
    public void stop() {
        running = false;
        if (compareScheduler != null) {
            compareScheduler.shutdownNow();
        }
        executor.close();
        raftNode.close();
        gateway = null;
        LOG.info("shadow raft node stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    // ---- bootstrap 导入（RuntimeBootstrapper 在 Schema bootstrap 后回调） ----

    /**
     * JDBC 存量一次性导入：仅当本地状态机为空且 JDBC 有数据时提交
     * BootstrapImportCmd（restore 语义幂等，多节点重复导入安全）。
     */
    public void importIfNeeded() {
        if (imported || dumper == null) {
            return;
        }
        try {
            boolean smEmpty = stateMachine.nodes().listAll().isEmpty()
                    && stateMachine.placements().capabilityNames().isEmpty();
            if (!smEmpty) {
                imported = true; // 重启后从快照恢复过：无需导入
                LOG.info("shadow state machine non-empty (restored), skip jdbc import");
                return;
            }
            var snapshot = dumper.dump();
            boolean jdbcEmpty = snapshot.getNodesCount() == 0 && snapshot.getPlacementsCount() == 0;
            if (jdbcEmpty) {
                imported = true;
                LOG.info("jdbc control plane empty, nothing to import");
                return;
            }
            gateway.send(CommandEnvelope.newBuilder()
                    .setBootstrapImport(BootstrapImportCmd.newBuilder().setState(snapshot))
                    .build());
            imported = true;
            LOG.info("shadow bootstrap import done: nodes={} placements={} tasks={} configs={}",
                    snapshot.getNodesCount(), snapshot.getPlacementsCount(),
                    snapshot.getMigrationTasksCount(), snapshot.getConfigsCount());
        } catch (SQLException | RuntimeException e) {
            // 影子链路失败不阻断启动；比对任务会持续暴露未导入状态
            LOG.warn("shadow bootstrap import failed (will rely on shadow writes): {}", e.toString());
        }
    }

    // ---- 周期全量比对 ----

    void compareOnceSafely() {
        try {
            compareOnce();
        } catch (Throwable t) {
            LOG.warn("shadow compare failed: {}", t.toString());
        }
    }

    void compareOnce() throws SQLException {
        if (!imported || dumper == null) {
            return;
        }
        List<String> diffs = ShadowStateComparator.diff(dumper.dump(), stateMachine.dump());
        lastDiffCount.set(diffs.size());
        lastCompareAtMillis.set(clock.nowMillis());
        compareRuns.incrementAndGet();
        if (diffs.isEmpty()) {
            LOG.info("shadow compare clean (run #{})", compareRuns.get());
        } else {
            LOG.warn("shadow compare found {} diff(s) (run #{}): {}",
                    diffs.size(), compareRuns.get(), diffs);
        }
    }

    /** 可观测状态（REST/健康检查用）。 */
    public Map<String, Object> status() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("running", running);
        out.put("imported", imported);
        out.put("leaderReady", running && raftNode.isLeaderReady());
        out.put("currentTerm", running ? raftNode.currentTerm() : -1L);
        out.put("stateHash", stateMachine.stateHash());
        out.put("lastDiffCount", lastDiffCount.get());
        out.put("lastCompareAtMillis", lastCompareAtMillis.get());
        out.put("compareRuns", compareRuns.get());
        out.putAll(executor.counters());
        return out;
    }
}
