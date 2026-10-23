package com.ww.runtime.consensus.impl;

import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.consensus.ControlPlaneCodec;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.placement.Placement;
import com.ww.runtime.placement.PlacementStore;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.CutoverCmd;
import com.ww.runtime.proto.consensus.PartitionReplicasFixV;
import com.ww.runtime.proto.consensus.PlacementV;
import com.ww.runtime.proto.consensus.PromoteReplicaCmd;
import com.ww.runtime.proto.consensus.ReassignReplicasCmd;
import com.ww.runtime.proto.consensus.ReplaceAllPlacementsCmd;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * {@link PlacementStore} 的共识实现。
 *
 * <p>写（replaceAll/cutover/promoteReplica/reassignReplicas）走 Raft 日志；
 * 租约三件套（renewLeases/releaseLeases/dbNowMillis）为 leader 本地语义，
 * 不产生日志（本地写租约 fencing 由 PartitionLeaseManager 承担，
 * S3 时 dbNowMillis 切换为 leader propose 时钟锚）。</p>
 */
public final class RaftPlacementStore extends AbstractRaftStore implements PlacementStore {

    /**
     * 切主/提升的延迟生效量：validAfter = propose 时刻 + fenceDelayMillis。
     * 取 租约TTL + 安全余量（对齐 runtime.fence 默认 5000+1000），覆盖旧主
     * 本地写租约的最晚过期时刻。时钟偏移考量：validAfter 由 leader 墙钟计算、
     * 各节点以本地锚定钟比较（CachedPlacementView.nowInDbMillis），VM 同宿主
     * NTP 偏移远小于余量；epoch CAS 仍是第一道 fencing，此值为第二道。
     */
    private final long fenceDelayMillis;

    public RaftPlacementStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        this(stateMachine, sink, clock, 6_000L);
    }

    public RaftPlacementStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock,
                              long fenceDelayMillis) {
        super(stateMachine, sink, clock);
        this.fenceDelayMillis = fenceDelayMillis;
    }

    @Override
    public void replaceAll(String capability, List<Placement> placements) {
        ReplaceAllPlacementsCmd.Builder cmd = ReplaceAllPlacementsCmd.newBuilder()
                .setCapability(capability)
                .setProposeTimeMillis(now());
        for (Placement placement : placements) {
            cmd.addPlacements(ControlPlaneCodec.toProto(capability, placement));
        }
        sink.submit(CommandEnvelope.newBuilder().setReplaceAllPlacements(cmd).build());
    }

    @Override
    public List<Placement> list(String capability) {
        return stateMachine.placements().list(capability);
    }

    @Override
    public Optional<Placement> get(String capability, int partition) {
        return stateMachine.placements().get(capability, partition);
    }

    @Override
    public List<Placement> placements(String capability, int partition) {
        return stateMachine.placements().placements(capability, partition);
    }

    @Override
    public Map<Integer, NodeId> primaries(String capability) {
        return stateMachine.placements().primaries(capability);
    }

    @Override
    public boolean cutover(String capability, int partition, NodeId newNode, long expectedEpoch) {
        return sink.submitCas(CommandEnvelope.newBuilder().setCutover(CutoverCmd.newBuilder()
                        .setCapability(capability)
                        .setPartition(partition)
                        .setNewNode(newNode.value())
                        .setExpectedEpoch(expectedEpoch)
                        .setValidAfterMillis(now() + fenceDelayMillis))
                .build());
    }

    @Override
    public boolean promoteReplica(String capability, int partition, NodeId newNode, long expectedEpoch) {
        return sink.submitCas(CommandEnvelope.newBuilder()
                .setPromoteReplica(PromoteReplicaCmd.newBuilder()
                        .setCapability(capability)
                        .setPartition(partition)
                        .setNewNode(newNode.value())
                        .setExpectedEpoch(expectedEpoch)
                        .setValidAfterMillis(now() + fenceDelayMillis))
                .build());
    }

    @Override
    public void reassignReplicas(String capability, int partition, List<NodeId> newReplicas) {
        reassignReplicasBatch(capability, Map.of(partition, newReplicas));
    }

    @Override
    public void reassignReplicasBatch(String capability, Map<Integer, List<NodeId>> fixes) {
        if (fixes == null || fixes.isEmpty()) {
            return;
        }
        // 排序保证同内容命令的日志字节一致（Map 迭代序不入日志语义）
        Map<Integer, List<NodeId>> ordered = new LinkedHashMap<>(new java.util.TreeMap<>(fixes));
        ReassignReplicasCmd.Builder cmd = ReassignReplicasCmd.newBuilder().setCapability(capability);
        for (Map.Entry<Integer, List<NodeId>> entry : ordered.entrySet()) {
            PartitionReplicasFixV.Builder fix = PartitionReplicasFixV.newBuilder()
                    .setPartition(entry.getKey());
            for (NodeId node : new ArrayList<>(entry.getValue())) {
                fix.addNewReplicas(node.value());
            }
            cmd.addFixes(fix);
        }
        sink.submit(CommandEnvelope.newBuilder().setReassignReplicas(cmd).build());
    }

    @Override
    public long revision(String capability) {
        return stateMachine.placements().revision(capability);
    }

    @Override
    public Map<Integer, Long> renewLeases(String capability, List<Integer> partitions,
                                          NodeId owner, long epoch, long ttlMillis) {
        // 本地租约语义：只读本地副本计算续期结果，不改共享状态、不进日志
        return stateMachine.placements().renewLeases(capability, partitions, owner, epoch, ttlMillis);
    }

    @Override
    public long dbNowMillis() {
        // S2 影子期以调用侧时钟充当 DB 时钟锚；S3 切换为 leader propose 时钟
        return now();
    }

    @Override
    public void releaseLeases(String capability, List<Integer> partitions, NodeId owner) {
        // 与 InMemory 语义一致：无持久租约可释放，节点停止即不再写入
    }
}
