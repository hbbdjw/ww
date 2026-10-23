package com.ww.runtime.consensus.impl;

import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.placement.DegradedPartition;
import com.ww.runtime.placement.DegradedPartitionStore;
import com.ww.runtime.proto.consensus.ClearDegradedCmd;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.MarkDegradedCmd;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** {@link DegradedPartitionStore} 的共识实现（sinceMs 由提交方随命令携带）。 */
public final class RaftDegradedPartitionStore extends AbstractRaftStore implements DegradedPartitionStore {

    public RaftDegradedPartitionStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        super(stateMachine, sink, clock);
    }

    @Override
    public void mark(String capability, int partition, NodeId owner, String reason) {
        sink.submit(CommandEnvelope.newBuilder().setMarkDegraded(MarkDegradedCmd.newBuilder()
                        .setCapability(capability)
                        .setPartition(partition)
                        .setOwner(owner.value())
                        .setReason(reason == null ? "" : reason)
                        .setMarkMillis(now()))
                .build());
    }

    @Override
    public void clear(String capability, int partition) {
        sink.submit(CommandEnvelope.newBuilder()
                .setClearDegraded(ClearDegradedCmd.newBuilder()
                        .setCapability(capability)
                        .setPartition(partition))
                .build());
    }

    @Override
    public Set<Integer> partitionsOf(String capability) {
        return stateMachine.degraded().partitionsOf(capability);
    }

    @Override
    public List<DegradedPartition> list(String capability) {
        return stateMachine.degraded().list(capability);
    }

    @Override
    public List<DegradedPartition> listAll() {
        return stateMachine.degraded().listAll();
    }

    @Override
    public boolean isDegraded(String capability, int partition) {
        return stateMachine.degraded().isDegraded(capability, partition);
    }

    @Override
    public Map<Integer, NodeId> ownersOf(String capability) {
        return stateMachine.degraded().ownersOf(capability);
    }
}
