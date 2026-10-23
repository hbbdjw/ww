package com.ww.runtime.consensus.impl;

import com.ww.runtime.cluster.decommission.DecommissionRecord;
import com.ww.runtime.cluster.decommission.DecommissionState;
import com.ww.runtime.cluster.decommission.DecommissionStore;
import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.consensus.ControlPlaneCodec;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.SetDecommissionStateCmd;
import com.ww.runtime.proto.consensus.UpsertDecommissionCmd;

import java.util.List;
import java.util.Optional;

/** {@link DecommissionStore} 的共识实现。 */
public final class RaftDecommissionStore extends AbstractRaftStore implements DecommissionStore {

    public RaftDecommissionStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        super(stateMachine, sink, clock);
    }

    @Override
    public Optional<DecommissionRecord> get(NodeId node) {
        return stateMachine.decommissions().get(node);
    }

    @Override
    public List<DecommissionRecord> listActive() {
        return stateMachine.decommissions().listActive();
    }

    @Override
    public void upsert(DecommissionRecord record) {
        sink.submit(CommandEnvelope.newBuilder()
                .setUpsertDecommission(UpsertDecommissionCmd.newBuilder()
                        .setRecord(ControlPlaneCodec.toProto(record)))
                .build());
    }

    @Override
    public void setState(NodeId node, DecommissionState state, String detail) {
        sink.submit(CommandEnvelope.newBuilder()
                .setSetDecommissionState(SetDecommissionStateCmd.newBuilder()
                        .setNodeId(node.value())
                        .setState(state.name())
                        .setDetail(detail == null ? "" : detail)
                        .setProposeTimeMillis(now()))
                .build());
    }
}
