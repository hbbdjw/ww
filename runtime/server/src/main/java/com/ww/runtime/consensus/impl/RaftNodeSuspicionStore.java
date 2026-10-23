package com.ww.runtime.consensus.impl;

import com.ww.runtime.cluster.NodeSuspicionStore;
import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.proto.consensus.ClearSuspicionCmd;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.PruneSuspicionCmd;
import com.ww.runtime.proto.consensus.RecallSuspicionCmd;
import com.ww.runtime.proto.consensus.VoteSuspicionCmd;

import java.util.Map;

/**
 * {@link NodeSuspicionStore} 的共识实现：投票时间戳由提交方随命令携带
 * （vote_millis），TTL 截断在读侧（freshVoteCount*）以调用方 now 判定，语义与 JDBC 版一致。
 */
public final class RaftNodeSuspicionStore extends AbstractRaftStore implements NodeSuspicionStore {

    public RaftNodeSuspicionStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        super(stateMachine, sink, clock);
    }

    @Override
    public void vote(NodeId suspect, NodeId observer, double phi) {
        sink.submit(CommandEnvelope.newBuilder().setVoteSuspicion(VoteSuspicionCmd.newBuilder()
                        .setSuspect(suspect.value())
                        .setObserver(observer.value())
                        .setPhi(phi)
                        .setVoteMillis(now()))
                .build());
    }

    @Override
    public void recall(NodeId suspect, NodeId observer) {
        sink.submit(CommandEnvelope.newBuilder()
                .setRecallSuspicion(RecallSuspicionCmd.newBuilder()
                        .setSuspect(suspect.value())
                        .setObserver(observer.value()))
                .build());
    }

    @Override
    public int freshVoteCount(NodeId suspect, long now, long ttlMillis) {
        return stateMachine.suspicions().freshVoteCount(suspect, now, ttlMillis);
    }

    @Override
    public Map<NodeId, Integer> freshVoteCounts(long now, long ttlMillis) {
        return stateMachine.suspicions().freshVoteCounts(now, ttlMillis);
    }

    @Override
    public void clear(NodeId suspect) {
        sink.submit(CommandEnvelope.newBuilder()
                .setClearSuspicion(ClearSuspicionCmd.newBuilder().setSuspect(suspect.value()))
                .build());
    }

    @Override
    public void pruneExpired(long now, long ttlMillis) {
        // cutoff 由提交方计算入日志，apply 侧 ttl=0 → cutoff=now 语义等价
        sink.submit(CommandEnvelope.newBuilder()
                .setPruneSuspicion(PruneSuspicionCmd.newBuilder()
                        .setCutoffMillis(now - ttlMillis))
                .build());
    }
}
