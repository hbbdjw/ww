package com.ww.runtime.consensus.impl;

import com.ww.runtime.cluster.ClusterConfigStore;
import com.ww.runtime.common.Clock;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.DeleteConfigCmd;
import com.ww.runtime.proto.consensus.PutConfigCmd;

import java.util.Optional;

/** {@link ClusterConfigStore} 的共识实现（version 乐观锁语义由状态机 CAS 承载）。 */
public final class RaftClusterConfigStore extends AbstractRaftStore implements ClusterConfigStore {

    public RaftClusterConfigStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        super(stateMachine, sink, clock);
    }

    @Override
    public Optional<Entry> get(String key) {
        return stateMachine.configs().get(key);
    }

    @Override
    public long versionOf(String key) {
        return stateMachine.configs().versionOf(key);
    }

    @Override
    public boolean putIfVersion(String key, String value, long expectedVersion) {
        return sink.submitCas(CommandEnvelope.newBuilder().setPutConfig(PutConfigCmd.newBuilder()
                        .setKey(key)
                        .setValue(value)
                        .setExpectedVersion(expectedVersion))
                .build());
    }

    @Override
    public boolean deleteIfVersion(String key, long expectedVersion) {
        return sink.submitCas(CommandEnvelope.newBuilder().setDeleteConfig(DeleteConfigCmd.newBuilder()
                        .setKey(key)
                        .setExpectedVersion(expectedVersion))
                .build());
    }
}
