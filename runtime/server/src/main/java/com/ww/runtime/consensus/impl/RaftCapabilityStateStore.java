package com.ww.runtime.consensus.impl;

import com.ww.runtime.capability.CapabilityStateStore;
import com.ww.runtime.common.CapabilityState;
import com.ww.runtime.common.CapabilityType;
import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.DeleteCapabilityCmd;
import com.ww.runtime.proto.consensus.SetActualCmd;
import com.ww.runtime.proto.consensus.SetDesiredCmd;

import java.util.List;
import java.util.Optional;

/** {@link CapabilityStateStore} 的共识实现。 */
public final class RaftCapabilityStateStore extends AbstractRaftStore implements CapabilityStateStore {

    public RaftCapabilityStateStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        super(stateMachine, sink, clock);
    }

    @Override
    public Optional<CapabilityRecord> get(NodeId node, CapabilityType type) {
        return stateMachine.capabilities().get(node, type);
    }

    @Override
    public void setDesired(NodeId node, CapabilityType type, CapabilityState desired) {
        sink.submit(CommandEnvelope.newBuilder().setSetDesired(SetDesiredCmd.newBuilder()
                        .setNodeId(node.value())
                        .setCapability(type.name())
                        .setDesiredState(desired.name())
                        .setProposeTimeMillis(now()))
                .build());
    }

    @Override
    public void setActual(NodeId node, CapabilityType type, CapabilityState actual) {
        sink.submit(CommandEnvelope.newBuilder().setSetActual(SetActualCmd.newBuilder()
                        .setNodeId(node.value())
                        .setCapability(type.name())
                        .setActualState(actual.name())
                        .setProposeTimeMillis(now()))
                .build());
    }

    @Override
    public List<CapabilityRecord> list() {
        return stateMachine.capabilities().list();
    }

    @Override
    public void delete(NodeId node) {
        sink.submit(CommandEnvelope.newBuilder()
                .setDeleteCapability(DeleteCapabilityCmd.newBuilder().setNodeId(node.value()))
                .build());
    }
}
