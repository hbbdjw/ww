package com.ww.runtime.consensus.impl;

import com.ww.runtime.common.Clock;
import com.ww.runtime.common.MigrationTaskState;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.migration.MigrationTask;
import com.ww.runtime.migration.MigrationTaskStore;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.CreateMigrationTaskCmd;
import com.ww.runtime.proto.consensus.ResultEnvelope;
import com.ww.runtime.proto.consensus.SaveMigrationProgressCmd;
import com.ww.runtime.proto.consensus.TransitionMigrationTaskCmd;

import java.util.List;
import java.util.Optional;

/**
 * {@link MigrationTaskStore} 的共识实现：task_id 由状态机计数器确定性分配，
 * create 经 numeric_result 返回（与 JDBC BIGSERIAL 语义等价、跨副本一致）。
 */
public final class RaftMigrationTaskStore extends AbstractRaftStore implements MigrationTaskStore {

    public RaftMigrationTaskStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        super(stateMachine, sink, clock);
    }

    @Override
    public long create(String capability, int partition, NodeId from, NodeId to) {
        ResultEnvelope result = sink.send(CommandEnvelope.newBuilder()
                .setCreateMigrationTask(CreateMigrationTaskCmd.newBuilder()
                        .setCapability(capability)
                        .setPartition(partition)
                        .setFromNode(from == null ? "" : from.value())
                        .setToNode(to.value())
                        .setProposeTimeMillis(now()))
                .build());
        if (!result.getOk()) {
            throw new com.ww.runtime.common.MigrationException(
                    "raft create migration task failed: " + result.getMessage());
        }
        return result.getNumericResult();
    }

    @Override
    public Optional<MigrationTask> get(long taskId) {
        return stateMachine.migrations().get(taskId);
    }

    @Override
    public List<MigrationTask> listActive() {
        return stateMachine.migrations().listActive();
    }

    @Override
    public List<MigrationTask> listAll() {
        return stateMachine.migrations().listAll();
    }

    @Override
    public boolean transition(long taskId, MigrationTaskState newState) {
        return sink.submitCas(CommandEnvelope.newBuilder()
                .setTransitionMigrationTask(TransitionMigrationTaskCmd.newBuilder()
                        .setTaskId(taskId)
                        .setNewState(newState.name())
                        .setProposeTimeMillis(now()))
                .build());
    }

    @Override
    public void saveProgress(long taskId, long checkpointOffset, long itemsDone, String checkpointJson) {
        sink.submit(CommandEnvelope.newBuilder()
                .setSaveMigrationProgress(SaveMigrationProgressCmd.newBuilder()
                        .setTaskId(taskId)
                        .setCheckpointOffset(checkpointOffset)
                        .setItemsDone(itemsDone)
                        .setCheckpointJson(checkpointJson == null ? "" : checkpointJson)
                        .setProposeTimeMillis(now()))
                .build());
    }
}
