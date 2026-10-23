package com.ww.runtime.consensus.impl;

import com.ww.runtime.cluster.NodeRegistry;
import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.ResourceSnapshot;
import com.ww.runtime.consensus.ControlPlaneCodec;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.HeartbeatNodeCmd;
import com.ww.runtime.proto.consensus.MarkNodeStateCmd;
import com.ww.runtime.proto.consensus.RegisterNodeCmd;
import com.ww.runtime.proto.consensus.TombstoneNodeCmd;

import java.util.List;
import java.util.Optional;

/**
 * {@link NodeRegistry} 的共识实现：注册/状态跃迁/墓碑走 Raft 日志，读走本地副本。
 *
 * <p>heartbeat 节流进共识（默认 5s/次，而非 NodeRuntime 的 1s 拍）：
 * sweepStaleJoiningOrphans 等消费者依赖 resources.updatedAtMillis 新鲜度，
 * 必须让状态机内的资源快照保持有界滞后；快速存活判定仍由 gossip φ 检测承担
 * （1s 拍、不经共识）。节流状态是提交方本地行为，不影响 apply 确定性
 * （命令携带完整快照与 propose 时刻）。</p>
 */
public final class RaftNodeRegistry extends AbstractRaftStore implements NodeRegistry {

    /** 默认心跳共识间隔：sweep 宽限（2×TTL=20s）的 1/4，留足误判余量。 */
    public static final long DEFAULT_HEARTBEAT_CONSENSUS_INTERVAL_MS = 5_000L;

    private final long heartbeatIntervalMillis;
    private volatile long lastHeartbeatSentAtMillis = Long.MIN_VALUE;

    public RaftNodeRegistry(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        this(stateMachine, sink, clock, DEFAULT_HEARTBEAT_CONSENSUS_INTERVAL_MS);
    }

    public RaftNodeRegistry(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock,
                            long heartbeatIntervalMillis) {
        super(stateMachine, sink, clock);
        this.heartbeatIntervalMillis = heartbeatIntervalMillis;
    }

    @Override
    public void register(NodeInfo info) {
        sink.submit(CommandEnvelope.newBuilder().setRegisterNode(RegisterNodeCmd.newBuilder()
                        .setInfo(ControlPlaneCodec.toProto(info))
                        .setProposeTimeMillis(now()))
                .build());
    }

    @Override
    public void heartbeat(NodeId id, ResourceSnapshot snapshot) {
        long now = now();
        long last = lastHeartbeatSentAtMillis;
        // 首发（last=MIN_VALUE）不可做差值比较（溢出回绕），单独放行
        if (heartbeatIntervalMillis > 0 && last != Long.MIN_VALUE
                && now - last < heartbeatIntervalMillis) {
            return; // 节流：本拍不进共识
        }
        lastHeartbeatSentAtMillis = now;
        sink.submit(CommandEnvelope.newBuilder().setHeartbeatNode(HeartbeatNodeCmd.newBuilder()
                        .setNodeId(id.value())
                        .setResources(ControlPlaneCodec.toProto(snapshot))
                        .setProposeTimeMillis(now))
                .build());
    }

    @Override
    public void markState(NodeId id, NodeState newState) {
        sink.submit(CommandEnvelope.newBuilder().setMarkNodeState(MarkNodeStateCmd.newBuilder()
                        .setNodeId(id.value())
                        .setNewState(newState.name())
                        .setProposeTimeMillis(now()))
                .build());
    }

    @Override
    public Optional<NodeInfo> get(NodeId id) {
        return stateMachine.nodes().get(id);
    }

    @Override
    public List<NodeInfo> listAlive() {
        return stateMachine.nodes().listAlive();
    }

    @Override
    public List<NodeInfo> listAll() {
        return stateMachine.nodes().listAll();
    }

    @Override
    public void tombstone(NodeId id) {
        sink.submit(CommandEnvelope.newBuilder().setTombstoneNode(TombstoneNodeCmd.newBuilder()
                        .setNodeId(id.value())
                        .setProposeTimeMillis(now()))
                .build());
    }
}
