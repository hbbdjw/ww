package com.ww.runtime.consensus;

import com.ww.runtime.common.CapabilityState;
import com.ww.runtime.common.CapabilityType;
import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.ResourceSnapshot;
import com.ww.runtime.common.SystemClock;
import com.ww.runtime.consensus.impl.CommandSink;
import com.ww.runtime.consensus.impl.RaftCapabilityStateStore;
import com.ww.runtime.consensus.impl.RaftNodeRegistry;
import com.ww.runtime.consensus.impl.RaftPlacementStore;
import com.ww.runtime.placement.PlacementEngine;
import com.ww.runtime.placement.RebalancePlanner;
import com.ww.runtime.placement.RebalancePlanner.PartitionMove;
import com.ww.runtime.scheduler.LeaderService;
import com.ww.runtime.scheduler.MigrationCoordinator;
import com.ww.runtime.scheduler.NoopDecommissionDriver;
import com.ww.runtime.scheduler.NodeCommandChannel;
import com.ww.runtime.scheduler.ReconcileLoop;
import com.ww.runtime.scheduler.SchedulerConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * T4.2 门禁：3 节点真实 Raft 组上驱动 ReconcileLoop（RaftLeaderService + Raft*Store），
 * 验证「共识领导调谐」闭环：引导放置经日志复制到全部副本、杀主后新 leader 接续调谐、
 * 旧 leader 的 runOnce 自动失效（term fencing）。
 */
class RaftReconcileLoopTest {

    @TempDir
    Path tempDir;

    private final List<RaftNodeBootstrap> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (RaftNodeBootstrap node : nodes) {
            node.close();
        }
    }

    /** 记录型命令通道：全部成功并留痕。 */
    private static final class RecordingCommands implements NodeCommandChannel {
        final List<String> calls = new CopyOnWriteArrayList<>();

        @Override
        public boolean startCapability(NodeId node, CapabilityType type) {
            calls.add("start:" + node.value() + ":" + type);
            return true;
        }

        @Override
        public boolean stopCapability(NodeId node, CapabilityType type) {
            calls.add("stop:" + node.value() + ":" + type);
            return true;
        }

        @Override
        public boolean freeze(NodeId node, CapabilityType type, boolean frozen) {
            calls.add("freeze:" + node.value() + ":" + type + ":" + frozen);
            return true;
        }
    }

    private static MigrationCoordinator noopMigration() {
        return (String capability, List<PartitionMove> moves) -> true;
    }

    private static SchedulerConfig testConfig() {
        return new SchedulerConfig(10_000L, 3_000L, 500L, 8, 1, 1,
                0.10, 30_000L, 30_000L, 12_000L, 1, false, true);
    }

    private static NodeInfo node(String id) {
        return NodeInfo.of(NodeId.of(id), "127.0.0.1", 9100, 8090, NodeState.JOINING, 0L, 1.0,
                ResourceSnapshot.of(1, 4, 1, 8, 2, 1L), "z1");
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void reconcileLoopRunsOnRaftLeadershipAndSurvivesLeaderKill() throws Exception {
        UUID groupUuid = UUID.fromString("6a5c1f6e-9c3a-4a4e-9f6c-2b8d1e0f0a02");
        List<String> voters = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            voters.add("s" + i + "@127.0.0.1:" + freePort());
        }
        for (int i = 0; i < 3; i++) {
            RaftRuntimeConfig config = new RaftRuntimeConfig(true, "s" + (i + 1), voters,
                    tempDir.resolve("raft-s" + (i + 1)), groupUuid);
            RaftNodeBootstrap node = new RaftNodeBootstrap(config);
            node.start();
            nodes.add(node);
        }
        RaftNodeBootstrap leader = awaitLeader();
        Clock clock = SystemClock.instance();
        CommandSink sink = leader.gateway()::send;

        // 成员与期望态全部经共识写入：3 节点 ACTIVE + MOCK desired
        RaftNodeRegistry registry = new RaftNodeRegistry(leader.stateMachine(), sink, clock);
        RaftCapabilityStateStore capabilities =
                new RaftCapabilityStateStore(leader.stateMachine(), sink, clock);
        RaftPlacementStore placements =
                new RaftPlacementStore(leader.stateMachine(), sink, clock);
        for (int i = 1; i <= 3; i++) {
            String id = "s" + i;
            registry.register(node(id));
            registry.markState(NodeId.of(id), NodeState.ACTIVE);
            capabilities.setDesired(NodeId.of(id), CapabilityType.MOCK, CapabilityState.ACTIVE);
        }

        // leader 侧组装 ReconcileLoop（领导权 = RaftLeaderService）
        RecordingCommands commands = new RecordingCommands();
        LeaderService leaderService = new RaftLeaderService(leader);
        ReconcileLoop loop = new ReconcileLoop(NodeId.of(leader.config().selfId()), leaderService,
                registry, capabilities, placements, new PlacementEngine(), new RebalancePlanner(),
                commands, noopMigration(), new NoopDecommissionDriver(), testConfig(), clock,
                null, null);

        // 第一轮：MOCK 8 分区放置引导 + start 命令扇出，全部经 Raft 日志
        assertThat(loop.runOnce()).isTrue();
        assertThat(placements.primaries("MOCK")).hasSize(8);
        assertThat(commands.calls).contains("start:s1:MOCK", "start:s2:MOCK", "start:s3:MOCK");

        // 日志复制到全部副本：三节点状态机收敛一致
        awaitTrue(() -> {
            String hash = nodes.get(0).stateMachine().stateHash();
            return nodes.stream().allMatch(n -> n.stateMachine().stateHash().equals(hash))
                    && nodes.stream().allMatch(n ->
                            n.stateMachine().placements().primaries("MOCK").size() == 8);
        }, "placement replicated to all 3 replicas");

        // 杀 leader：旧 loop 的 runOnce 失效（term fencing / fail-closed），不再产生副作用
        long termBefore = leader.currentTerm();
        int callsBefore = commands.calls.size();
        leader.close();
        nodes.remove(leader);
        assertThat(loop.runOnce()).isFalse();
        assertThat(commands.calls).hasSize(callsBefore);

        // 新 leader 接续调谐：放置已引导（不重复 bootstrap），状态保持一致
        RaftNodeBootstrap newLeader = awaitLeader();
        assertThat(newLeader.currentTerm()).isGreaterThan(termBefore);
        CommandSink newSink = newLeader.gateway()::send;
        ReconcileLoop newLoop = new ReconcileLoop(NodeId.of(newLeader.config().selfId()),
                new RaftLeaderService(newLeader),
                new RaftNodeRegistry(newLeader.stateMachine(), newSink, clock),
                new RaftCapabilityStateStore(newLeader.stateMachine(), newSink, clock),
                new RaftPlacementStore(newLeader.stateMachine(), newSink, clock),
                new PlacementEngine(), new RebalancePlanner(),
                new RecordingCommands(), noopMigration(), new NoopDecommissionDriver(),
                testConfig(), clock, null, null);
        assertThat(newLoop.runOnce()).isTrue();
        awaitTrue(() -> newLeader.stateMachine().placements().primaries("MOCK").size() == 8,
                "new leader keeps 8 primaries");
    }

    private RaftNodeBootstrap awaitLeader() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            for (RaftNodeBootstrap node : nodes) {
                if (node.isLeaderReady()) {
                    return node;
                }
            }
            sleep(200);
        }
        throw new AssertionError("no leader elected within 60s");
    }

    private static void awaitTrue(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(200);
        }
        throw new AssertionError("condition not met within 60s: " + description);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
