package com.ww.runtime.consensus;

import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.PlacementRole;
import com.ww.runtime.common.ResourceSnapshot;
import com.ww.runtime.placement.Placement;
import com.ww.runtime.proto.consensus.CapabilityRecordV;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.CreateMigrationTaskCmd;
import com.ww.runtime.proto.consensus.CutoverCmd;
import com.ww.runtime.proto.consensus.MarkDegradedCmd;
import com.ww.runtime.proto.consensus.MarkNodeStateCmd;
import com.ww.runtime.proto.consensus.NodeInfoV;
import com.ww.runtime.proto.consensus.PlacementV;
import com.ww.runtime.proto.consensus.PutConfigCmd;
import com.ww.runtime.proto.consensus.RegisterNodeCmd;
import com.ww.runtime.proto.consensus.ReplaceAllPlacementsCmd;
import com.ww.runtime.proto.consensus.ResourceSnapshotV;
import com.ww.runtime.proto.consensus.ResultEnvelope;
import com.ww.runtime.proto.consensus.SetActualCmd;
import com.ww.runtime.proto.consensus.SetDesiredCmd;
import com.ww.runtime.proto.consensus.TransitionMigrationTaskCmd;
import com.ww.runtime.proto.consensus.VoteSuspicionCmd;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 状态机单元测试（不起 Raft 组）：确定性双回放、CAS 失败路径、
 * dump/restore 往返、快照落盘后重载。
 */
class ControlPlaneStateMachineTest {

    @TempDir
    Path tempDir;

    /** 一段覆盖 8 个 store 的固定命令序列（时钟值全部显式携带）。 */
    private static List<CommandEnvelope> sampleCommands() {
        ResourceSnapshotV resources = ResourceSnapshotV.newBuilder()
                .setCpuPercent(10).setMemTotalBytes(100).setMemUsedBytes(20)
                .setDiskTotalBytes(1000).setDiskUsedBytes(300).setUpdatedAtMillis(1000L)
                .build();
        NodeInfoV nodeA = NodeInfoV.newBuilder()
                .setNodeId("node-a").setHost("10.0.0.1").setGrpcPort(9101).setHttpPort(8091)
                .setState(NodeState.JOINING.name()).setStateEpoch(0).setWeight(1.0)
                .setResources(resources).setZone("z1")
                .build();
        NodeInfoV nodeB = nodeA.toBuilder().setNodeId("node-b").setHost("10.0.0.2").build();
        return List.of(
                CommandEnvelope.newBuilder().setRegisterNode(RegisterNodeCmd.newBuilder()
                        .setInfo(nodeA).setProposeTimeMillis(1000L)).build(),
                CommandEnvelope.newBuilder().setRegisterNode(RegisterNodeCmd.newBuilder()
                        .setInfo(nodeB).setProposeTimeMillis(1001L)).build(),
                CommandEnvelope.newBuilder().setMarkNodeState(MarkNodeStateCmd.newBuilder()
                        .setNodeId("node-a").setNewState(NodeState.ACTIVE.name())
                        .setProposeTimeMillis(1100L)).build(),
                CommandEnvelope.newBuilder().setMarkNodeState(MarkNodeStateCmd.newBuilder()
                        .setNodeId("node-b").setNewState(NodeState.ACTIVE.name())
                        .setProposeTimeMillis(1101L)).build(),
                // 放置：storage 两分区，主 a 副本 b
                CommandEnvelope.newBuilder().setReplaceAllPlacements(ReplaceAllPlacementsCmd.newBuilder()
                        .setCapability("storage").setProposeTimeMillis(1200L)
                        .addPlacements(PlacementV.newBuilder().setCapability("storage")
                                .setPartition(0).setNodeId("node-a").setRole(PlacementRole.PRIMARY.name())
                                .setEpoch(0).setValidAfterMs(0L))
                        .addPlacements(PlacementV.newBuilder().setCapability("storage")
                                .setPartition(0).setNodeId("node-b").setRole(PlacementRole.REPLICA.name())
                                .setEpoch(0).setValidAfterMs(0L))
                        .addPlacements(PlacementV.newBuilder().setCapability("storage")
                                .setPartition(1).setNodeId("node-a").setRole(PlacementRole.PRIMARY.name())
                                .setEpoch(0).setValidAfterMs(0L))).build(),
                // CAS 成功：分区 1（仅主行）主 a→b；分区 0 的 b 持副本行，
                // cutover 到副本持有节点会按 duplicate key 拒绝（真实系统走 promoteReplica）
                CommandEnvelope.newBuilder().setCutover(CutoverCmd.newBuilder()
                        .setCapability("storage").setPartition(1).setNewNode("node-b")
                        .setExpectedEpoch(0L)).build(),
                // CAS 失败：epoch 失配（确定性 ok=false，不抛异常）
                CommandEnvelope.newBuilder().setCutover(CutoverCmd.newBuilder()
                        .setCapability("storage").setPartition(0).setNewNode("node-b")
                        .setExpectedEpoch(99L)).build(),
                CommandEnvelope.newBuilder().setSetDesired(SetDesiredCmd.newBuilder()
                        .setNodeId("node-a").setCapability("cache")
                        .setDesiredState("ACTIVE").setProposeTimeMillis(1300L)).build(),
                CommandEnvelope.newBuilder().setSetActual(SetActualCmd.newBuilder()
                        .setNodeId("node-a").setCapability("cache")
                        .setActualState("ACTIVE").setProposeTimeMillis(1301L)).build(),
                CommandEnvelope.newBuilder().setCreateMigrationTask(CreateMigrationTaskCmd.newBuilder()
                        .setCapability("storage").setPartition(7)
                        .setFromNode("node-a").setToNode("node-b")
                        .setProposeTimeMillis(1400L)).build(),
                CommandEnvelope.newBuilder().setTransitionMigrationTask(TransitionMigrationTaskCmd.newBuilder()
                        .setTaskId(1L).setNewState("PREPARING").setProposeTimeMillis(1401L)).build(),
                // 非法跃迁：PREPARING→COMPLETED 不在跃迁表内（确定性失败）
                CommandEnvelope.newBuilder().setTransitionMigrationTask(TransitionMigrationTaskCmd.newBuilder()
                        .setTaskId(1L).setNewState("COMPLETED").setProposeTimeMillis(1402L)).build(),
                CommandEnvelope.newBuilder().setPutConfig(PutConfigCmd.newBuilder()
                        .setKey("monitor.config").setValue("{\"a\":1}").setExpectedVersion(0L)).build(),
                CommandEnvelope.newBuilder().setVoteSuspicion(VoteSuspicionCmd.newBuilder()
                        .setSuspect("node-b").setObserver("node-a").setPhi(4.5)
                        .setVoteMillis(1500L)).build(),
                CommandEnvelope.newBuilder().setMarkDegraded(MarkDegradedCmd.newBuilder()
                        .setCapability("storage").setPartition(3).setOwner("node-a")
                        .setReason("no-replica").setMarkMillis(1600L)).build());
    }

    private static ResultEnvelope apply(ControlPlaneStateMachine sm, CommandEnvelope command,
                                        long term, long index)
            throws ExecutionException, InterruptedException, IOException {
        // StateMachineLogEntry 必须内嵌于 LogEntryProto（TransactionContext 从 logEntry 派生）
        TransactionContext trx = TransactionContext.newBuilder()
                .setStateMachine(sm)
                .setLogEntry(LogEntryProto.newBuilder()
                        .setTerm(term).setIndex(index)
                        .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder()
                                .setLogData(ByteString.copyFrom(command.toByteArray())))
                        .build())
                .build();
        return ResultEnvelope.parseFrom(sm.applyTransaction(trx).get().getContent().toByteArray());
    }

    private static ControlPlaneStateMachine applyAll(ControlPlaneStateMachine sm,
                                                     List<CommandEnvelope> commands)
            throws Exception {
        long index = 1;
        for (CommandEnvelope command : commands) {
            apply(sm, command, 1L, index++);
        }
        return sm;
    }

    @Test
    void sameCommandSequenceYieldsIdenticalStateHash() throws Exception {
        ControlPlaneStateMachine first = applyAll(new ControlPlaneStateMachine(), sampleCommands());
        ControlPlaneStateMachine second = applyAll(new ControlPlaneStateMachine(), sampleCommands());
        assertThat(first.stateHash()).isEqualTo(second.stateHash());
    }

    @Test
    void casFailuresAreDeterministicResultsNotExceptions() throws Exception {
        ControlPlaneStateMachine sm = new ControlPlaneStateMachine();
        List<CommandEnvelope> commands = sampleCommands();
        // 序号 6 = epoch 失配 cutover；序号 11 = 非法迁移跃迁（0 基，见 sampleCommands 注释）
        assertThat(apply(sm, commands.get(0), 1, 1).getOk()).isTrue();
        for (int i = 1; i <= 5; i++) {
            apply(sm, commands.get(i), 1, i + 1L);
        }
        ResultEnvelope staleCutover = apply(sm, commands.get(6), 1, 7);
        assertThat(staleCutover.getOk()).isFalse();

        for (int i = 7; i <= 10; i++) {
            apply(sm, commands.get(i), 1, i + 1L);
        }
        ResultEnvelope illegalTransition = apply(sm, commands.get(11), 1, 12);
        assertThat(illegalTransition.getOk()).isFalse();
        assertThat(illegalTransition.getMessage()).contains("IllegalStateTransition");
    }

    @Test
    void markStateReturnsResultingStateEpoch() throws Exception {
        ControlPlaneStateMachine sm = new ControlPlaneStateMachine();
        apply(sm, sampleCommands().get(0), 1, 1);   // register node-a
        ResultEnvelope marked = apply(sm, sampleCommands().get(2), 1, 2); // JOINING→ACTIVE
        assertThat(marked.getOk()).isTrue();
        assertThat(marked.getNumericResult()).isEqualTo(1L);
        assertThat(sm.nodes().get(NodeId.of("node-a")).orElseThrow().state())
                .isEqualTo(NodeState.ACTIVE);
    }

    @Test
    void createTaskAssignsDeterministicIds() throws Exception {
        ControlPlaneStateMachine sm = new ControlPlaneStateMachine();
        ResultEnvelope created = apply(sm, sampleCommands().get(9), 1, 1);
        assertThat(created.getOk()).isTrue();
        assertThat(created.getNumericResult()).isEqualTo(1L);
        assertThat(sm.migrations().nextTaskId()).isEqualTo(2L);
    }

    @Test
    void suspicionVoteUsesProposeTimeAndFreshCountWorks() throws Exception {
        ControlPlaneStateMachine sm = new ControlPlaneStateMachine();
        apply(sm, sampleCommands().get(13), 1, 1); // vote@1500
        assertThat(sm.suspicions().freshVoteCount(NodeId.of("node-b"), 1600L, 200L)).isEqualTo(1);
        assertThat(sm.suspicions().freshVoteCount(NodeId.of("node-b"), 5000L, 200L)).isZero();
    }

    @Test
    void dumpRestoreRoundTripPreservesStateHash() throws Exception {
        ControlPlaneStateMachine source = applyAll(new ControlPlaneStateMachine(), sampleCommands());
        ControlPlaneStateMachine restored = new ControlPlaneStateMachine();
        restored.restore(source.dump());
        assertThat(restored.stateHash()).isEqualTo(source.stateHash());
    }

    @Test
    void snapshotSurvivesRestart(@TempDir Path dir) throws Exception {
        File storageDir = dir.resolve("raft").toFile();
        ControlPlaneStateMachine sm = new ControlPlaneStateMachine();
        long index;
        try (RaftStorage storage = RaftStorage.newBuilder().setDirectory(storageDir)
                .setOption(RaftStorage.StartupOption.FORMAT).build()) {
            sm.initialize(stubServer(), RaftGroupId.randomId(), storage);
            index = applyAll(sm, sampleCommands()).getLastAppliedTermIndex().getIndex();
            assertThat(sm.takeSnapshot()).isEqualTo(index);
        }
        ControlPlaneStateMachine reborn = new ControlPlaneStateMachine();
        try (RaftStorage storage = RaftStorage.newBuilder().setDirectory(storageDir)
                .setOption(RaftStorage.StartupOption.RECOVER).build()) {
            reborn.initialize(stubServer(), RaftGroupId.randomId(), storage);
        }
        assertThat(reborn.getLastAppliedTermIndex().getIndex()).isEqualTo(index);
        assertThat(reborn.stateHash()).isEqualTo(sm.stateHash());
        // 恢复后语义可用：分区 1 主已是 node-b（cutover 生效，epoch+1）
        List<Placement> rows = reborn.placements().placements("storage", 1);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).role()).isEqualTo(PlacementRole.PRIMARY);
        assertThat(rows.get(0).node()).isEqualTo(NodeId.of("node-b"));
        assertThat(rows.get(0).epoch()).isEqualTo(1L);
    }

    @Test
    void capabilityRecordCarriesProposeTimestamp() throws Exception {
        ControlPlaneStateMachine sm = new ControlPlaneStateMachine();
        apply(sm, sampleCommands().get(7), 1, 1); // setDesired@1300
        CapabilityRecordV record = ControlPlaneCodec.toProto(
                sm.capabilities().get(NodeId.of("node-a"),
                        com.ww.runtime.common.CapabilityType.CACHE).orElseThrow());
        assertThat(record.getUpdatedAtMillis()).isEqualTo(1300L);
        assertThat(record.getDesired()).isEqualTo("ACTIVE");
        assertThat(record.getActual()).isEqualTo("DISABLED");
    }

    @Test
    void nodeInfoRoundTripsThroughProto() {
        NodeInfo info = NodeInfo.of(NodeId.of("n1"), "host", 9100, 8090, NodeState.ACTIVE, 3L,
                2.5, ResourceSnapshot.of(1, 2, 1, 4, 2, 999L), "z9");
        assertThat(ControlPlaneCodec.fromProto(ControlPlaneCodec.toProto(info))).isEqualTo(info);
    }

    /** 最小 RaftServer 桩：BaseStateMachine.initialize 只需要 getId()。 */
    private static RaftServer stubServer() {
        return (RaftServer) java.lang.reflect.Proxy.newProxyInstance(
                ControlPlaneStateMachineTest.class.getClassLoader(),
                new Class<?>[]{RaftServer.class},
                (proxy, method, args) -> {
                    if ("getId".equals(method.getName())) {
                        return RaftPeerId.valueOf("stub");
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }
}
