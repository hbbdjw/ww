package com.ww.runtime.consensus.impl;

import com.ww.runtime.capability.CapabilityStateStore.CapabilityRecord;
import com.ww.runtime.cluster.decommission.DecommissionRecord;
import com.ww.runtime.cluster.decommission.DecommissionState;
import com.ww.runtime.common.CapabilityState;
import com.ww.runtime.common.CapabilityType;
import com.ww.runtime.common.IllegalStateTransitionException;
import com.ww.runtime.common.MigrationException;
import com.ww.runtime.common.MigrationTaskState;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.PlacementRole;
import com.ww.runtime.common.ResourceSnapshot;
import com.ww.runtime.common.TestClock;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.migration.MigrationTask;
import com.ww.runtime.placement.Placement;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.ResultEnvelope;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Raft*Store 单测：直连状态机的 CommandSink（不起 Raft 组），
 * 验证写命令构造、CAS/异常语义还原、本地读、propose 时钟注入。
 */
class RaftStoreDirectTest {

    private ControlPlaneStateMachine sm;
    private TestClock clock;
    private RaftNodeRegistry registry;
    private RaftPlacementStore placements;
    private RaftCapabilityStateStore capabilities;
    private RaftMigrationTaskStore migrations;
    private RaftDecommissionStore decommissions;
    private RaftClusterConfigStore configs;
    private RaftNodeSuspicionStore suspicions;
    private RaftDegradedPartitionStore degraded;

    /** 直接 apply 到状态机的 sink（确定性 index 递增）。 */
    private static CommandSink directSink(ControlPlaneStateMachine sm) {
        AtomicLong index = new AtomicLong();
        return (CommandSink) command -> {
            TransactionContext trx = TransactionContext.newBuilder()
                    .setStateMachine(sm)
                    .setLogEntry(LogEntryProto.newBuilder()
                            .setTerm(1).setIndex(index.incrementAndGet())
                            .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
                                    .setLogData(ByteString.copyFrom(command.toByteArray())))
                            .build())
                    .build();
            try {
                return ResultEnvelope.parseFrom(
                        sm.applyTransaction(trx).get().getContent().toByteArray());
            } catch (Exception e) {
                throw new IllegalStateException("direct apply failed for " + command.getCmdCase(), e);
            }
        };
    }

    @BeforeEach
    void setUp() {
        sm = new ControlPlaneStateMachine();
        clock = new TestClock(10_000L);
        CommandSink sink = directSink(sm);
        registry = new RaftNodeRegistry(sm, sink, clock);
        placements = new RaftPlacementStore(sm, sink, clock);
        capabilities = new RaftCapabilityStateStore(sm, sink, clock);
        migrations = new RaftMigrationTaskStore(sm, sink, clock);
        decommissions = new RaftDecommissionStore(sm, sink, clock);
        configs = new RaftClusterConfigStore(sm, sink, clock);
        suspicions = new RaftNodeSuspicionStore(sm, sink, clock);
        degraded = new RaftDegradedPartitionStore(sm, sink, clock);
    }

    private static NodeInfo node(String id) {
        return NodeInfo.of(NodeId.of(id), "10.0.0.1", 9100, 8090, NodeState.JOINING, 0L, 1.0,
                ResourceSnapshot.of(1, 4, 1, 8, 2, 1L), "z1");
    }

    @Test
    void nodeRegistryLifecycleAndIllegalTransition() {
        registry.register(node("n1"));
        assertThat(registry.get(NodeId.of("n1")).orElseThrow().state()).isEqualTo(NodeState.JOINING);
        registry.markState(NodeId.of("n1"), NodeState.ACTIVE);
        assertThat(registry.get(NodeId.of("n1")).orElseThrow().stateEpoch()).isEqualTo(1L);
        assertThat(registry.listAlive()).hasSize(1);
        // ACTIVE→JOINING 非法
        assertThatThrownBy(() -> registry.markState(NodeId.of("n1"), NodeState.JOINING))
                .isInstanceOf(IllegalStateTransitionException.class);
        registry.tombstone(NodeId.of("n1"));
        assertThat(registry.get(NodeId.of("n1")).orElseThrow().state()).isEqualTo(NodeState.DEAD);
        assertThat(registry.listAlive()).isEmpty();
        // heartbeat 不进共识：no-op 且不改状态
        long epochBefore = registry.get(NodeId.of("n1")).orElseThrow().stateEpoch();
        registry.heartbeat(NodeId.of("n1"), ResourceSnapshot.of(2, 4, 2, 8, 3, 2L));
        assertThat(registry.get(NodeId.of("n1")).orElseThrow().stateEpoch()).isEqualTo(epochBefore);
    }

    @Test
    void placementCutoverCasAndRevision() {
        placements.replaceAll("storage", List.of(
                new Placement(0, NodeId.of("n1"), PlacementRole.PRIMARY, 0),
                new Placement(0, NodeId.of("n2"), PlacementRole.REPLICA, 0),
                new Placement(1, NodeId.of("n1"), PlacementRole.PRIMARY, 0)));
        long revAfterBootstrap = placements.revision("storage");
        assertThat(revAfterBootstrap).isEqualTo(1L);

        // epoch 失配 → false（CAS，不抛）
        assertThat(placements.cutover("storage", 1, NodeId.of("n2"), 99L)).isFalse();
        // epoch 匹配 → true 且 epoch+1；validAfter = propose 时刻 + fenceDelay（默认 6000）
        assertThat(placements.cutover("storage", 1, NodeId.of("n2"), 0L)).isTrue();
        assertThat(placements.get("storage", 1).orElseThrow().epoch()).isEqualTo(1L);
        assertThat(placements.get("storage", 1).orElseThrow().validAfterMs())
                .isEqualTo(clock.nowMillis() + 6_000L);
        assertThat(placements.revision("storage")).isEqualTo(revAfterBootstrap + 1);

        // promoteReplica：分区 0 副本 n2 升主，同样携带延迟生效 fencing
        assertThat(placements.promoteReplica("storage", 0, NodeId.of("n2"), 0L)).isTrue();
        assertThat(placements.primaries("storage")).containsEntry(0, NodeId.of("n2"));
        assertThat(placements.get("storage", 0).orElseThrow().validAfterMs())
                .isEqualTo(clock.nowMillis() + 6_000L);
    }

    @Test
    void reassignReplicasBatchSingleLogEntry() {
        placements.replaceAll("storage", List.of(
                new Placement(0, NodeId.of("n1"), PlacementRole.PRIMARY, 0),
                new Placement(1, NodeId.of("n1"), PlacementRole.PRIMARY, 0)));
        placements.reassignReplicasBatch("storage", Map.of(
                1, List.of(NodeId.of("n3")),
                0, List.of(NodeId.of("n2"))));
        assertThat(placements.placements("storage", 0))
                .anyMatch(p -> p.role() == PlacementRole.REPLICA && p.node().equals(NodeId.of("n2")));
        assertThat(placements.placements("storage", 1))
                .anyMatch(p -> p.role() == PlacementRole.REPLICA && p.node().equals(NodeId.of("n3")));
        // revision = replaceAll(1) + 每分区 reassign 各 +1（InMemory 语义基线）
        assertThat(placements.revision("storage")).isEqualTo(3L);
    }

    @Test
    void renewLeasesStaysLocalAndValidAfterGatingWorks() {
        // InMemory 租约语义以真实墙钟判定 valid_after（leader 本地、不进共识）
        long realNow = System.currentTimeMillis();
        placements.replaceAll("storage", List.of(
                new Placement(0, NodeId.of("n1"), PlacementRole.PRIMARY, 0, realNow + 60_000),
                new Placement(1, NodeId.of("n1"), PlacementRole.PRIMARY, 0, 0L)));
        // 分区 0 valid_after 未到 → 不续期；分区 1 已生效 → 续期
        Map<Integer, Long> renewed = placements.renewLeases(
                "storage", List.of(0, 1), NodeId.of("n1"), 0L, 5_000L);
        assertThat(renewed).containsOnlyKeys(1);
        assertThat(renewed.get(1)).isGreaterThanOrEqualTo(realNow + 5_000L);
    }

    @Test
    void capabilityStoreUsesProposeClock() {
        capabilities.setDesired(NodeId.of("n1"), CapabilityType.CACHE, CapabilityState.ACTIVE);
        clock.advance(500L);
        capabilities.setActual(NodeId.of("n1"), CapabilityType.CACHE, CapabilityState.ACTIVE);
        CapabilityRecord record = capabilities.get(NodeId.of("n1"), CapabilityType.CACHE).orElseThrow();
        assertThat(record.desired()).isEqualTo(CapabilityState.ACTIVE);
        assertThat(record.updatedAtMillis()).isEqualTo(10_500L);
        capabilities.delete(NodeId.of("n1"));
        assertThat(capabilities.list()).isEmpty();
    }

    @Test
    void migrationTaskIdsAreDeterministicAndTransitionsGuarded() {
        long id1 = migrations.create("storage", 1, NodeId.of("n1"), NodeId.of("n2"));
        long id2 = migrations.create("storage", 2, NodeId.of("n1"), NodeId.of("n3"));
        assertThat(id1).isEqualTo(1L);
        assertThat(id2).isEqualTo(2L);
        assertThat(migrations.transition(id1, MigrationTaskState.PREPARING)).isTrue();
        assertThat(migrations.get(id1).orElseThrow().updatedAtMillis()).isEqualTo(10_000L);
        // 非法跃迁 → IllegalStateTransitionException（经 message 还原）
        assertThatThrownBy(() -> migrations.transition(id1, MigrationTaskState.COMPLETED))
                .isInstanceOf(IllegalStateTransitionException.class);
        // 不存在任务 → MigrationException
        assertThatThrownBy(() -> migrations.transition(99L, MigrationTaskState.PREPARING))
                .isInstanceOf(MigrationException.class);
        migrations.saveProgress(id1, 128L, 42L, "{\"cursor\":\"k42\"}");
        MigrationTask task = migrations.get(id1).orElseThrow();
        assertThat(task.checkpointOffset()).isEqualTo(128L);
        assertThat(task.itemsDone()).isEqualTo(42L);
        assertThat(task.checkpointJson()).isEqualTo("{\"cursor\":\"k42\"}");
        assertThat(migrations.listActive()).hasSize(2);
    }

    @Test
    void decommissionAndConfigAndSuspicionAndDegraded() {
        decommissions.upsert(new DecommissionRecord(NodeId.of("n1"), DecommissionState.DRAINING,
                false, "scale-in", 9_000L, 9_000L, null));
        clock.advance(1_000L);
        decommissions.setState(NodeId.of("n1"), DecommissionState.COMPLETED, "done");
        DecommissionRecord record = decommissions.get(NodeId.of("n1")).orElseThrow();
        assertThat(record.state()).isEqualTo(DecommissionState.COMPLETED);
        assertThat(record.updatedAtMillis()).isEqualTo(11_000L);
        assertThat(record.completedAtMillis()).isEqualTo(11_000L);
        assertThat(decommissions.listActive()).isEmpty();

        assertThat(configs.putIfVersion("k", "v1", 0L)).isTrue();
        assertThat(configs.putIfVersion("k", "v2", 0L)).isFalse(); // 版本冲突
        assertThat(configs.versionOf("k")).isEqualTo(1L);
        assertThat(configs.putIfVersion("k", "v2", 1L)).isTrue();
        assertThat(configs.deleteIfVersion("k", 1L)).isFalse();
        assertThat(configs.deleteIfVersion("k", 2L)).isTrue();

        suspicions.vote(NodeId.of("n2"), NodeId.of("n1"), 4.2);
        assertThat(suspicions.freshVoteCount(NodeId.of("n2"), 10_500L, 1_000L)).isEqualTo(1);
        assertThat(suspicions.freshVoteCount(NodeId.of("n2"), 20_000L, 1_000L)).isZero();
        suspicions.pruneExpired(20_000L, 1_000L);
        assertThat(suspicions.freshVoteCounts(20_000L, 1_000L)).isEmpty();

        degraded.mark("storage", 3, NodeId.of("n1"), "no-replica");
        assertThat(degraded.isDegraded("storage", 3)).isTrue();
        // 时钟此前已 advance(1000) → propose 时刻 11_000
        assertThat(degraded.list("storage").get(0).sinceMs()).isEqualTo(11_000L);
        degraded.clear("storage", 3);
        assertThat(degraded.listAll()).isEmpty();
    }

    @Test
    void heartbeatIsThrottledIntoConsensus() {
        registry.register(node("n1"));
        ResourceSnapshot first = ResourceSnapshot.of(10, 100, 20, 1000, 300, clock.nowMillis());
        registry.heartbeat(NodeId.of("n1"), first);
        assertThat(registry.get(NodeId.of("n1")).orElseThrow().resources().cpuPercent())
                .isEqualTo(10.0);
        // 间隔内再跳一拍：节流丢弃，状态不变
        clock.advance(1_000L);
        registry.heartbeat(NodeId.of("n1"), ResourceSnapshot.of(99, 100, 20, 1000, 300, clock.nowMillis()));
        assertThat(registry.get(NodeId.of("n1")).orElseThrow().resources().cpuPercent())
                .isEqualTo(10.0);
        // 超过共识间隔（默认 5s）：放行
        clock.advance(4_500L);
        registry.heartbeat(NodeId.of("n1"), ResourceSnapshot.of(55, 100, 20, 1000, 300, clock.nowMillis()));
        assertThat(registry.get(NodeId.of("n1")).orElseThrow().resources().cpuPercent())
                .isEqualTo(55.0);
    }

    @Test
    void reassignBatchCommandBytesStableRegardlessOfMapOrder() {
        // TreeMap 排序保证：Map 迭代序不同 → 日志字节相同（确定性铁律）
        java.util.concurrent.atomic.AtomicReference<CommandEnvelope> first =
                new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<CommandEnvelope> second =
                new java.util.concurrent.atomic.AtomicReference<>();
        CommandSink captureFirst = command -> {
            first.set(command);
            return ResultEnvelope.newBuilder().setOk(true).build();
        };
        CommandSink captureSecond = command -> {
            second.set(command);
            return ResultEnvelope.newBuilder().setOk(true).build();
        };
        Map<Integer, List<NodeId>> orderA = new java.util.LinkedHashMap<>();
        orderA.put(1, List.of(NodeId.of("n3")));
        orderA.put(0, List.of(NodeId.of("n2")));
        Map<Integer, List<NodeId>> orderB = new java.util.LinkedHashMap<>();
        orderB.put(0, List.of(NodeId.of("n2")));
        orderB.put(1, List.of(NodeId.of("n3")));
        new RaftPlacementStore(sm, captureFirst, clock).reassignReplicasBatch("storage", orderA);
        new RaftPlacementStore(sm, captureSecond, clock).reassignReplicasBatch("storage", orderB);
        assertThat(first.get().toByteArray()).isEqualTo(second.get().toByteArray());
    }
}
