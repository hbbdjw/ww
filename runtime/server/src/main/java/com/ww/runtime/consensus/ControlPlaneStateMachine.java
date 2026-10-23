package com.ww.runtime.consensus;

import com.ww.runtime.capability.InMemoryCapabilityStateStore;
import com.ww.runtime.cluster.InMemoryClusterConfigStore;
import com.ww.runtime.cluster.InMemoryNodeRegistry;
import com.ww.runtime.cluster.InMemoryNodeSuspicionStore;
import com.ww.runtime.cluster.InMemoryNodeSuspicionStore.VoteView;
import com.ww.runtime.cluster.decommission.InMemoryDecommissionStore;
import com.ww.runtime.common.CapabilityState;
import com.ww.runtime.common.CapabilityType;
import com.ww.runtime.common.MigrationTaskState;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.migration.InMemoryMigrationTaskStore;
import com.ww.runtime.placement.DegradedPartition;
import com.ww.runtime.placement.InMemoryDegradedPartitionStore;
import com.ww.runtime.placement.InMemoryPlacementStore;
import com.ww.runtime.placement.Placement;
import com.ww.runtime.proto.consensus.CapabilityRevisionV;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.ResultEnvelope;
import com.ww.runtime.proto.consensus.SnapshotEnvelope;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

/**
 * 控制面共识状态机：8 张 rt_* 表的权威副本。
 *
 * <p>内部状态直接复用各模块 InMemory* store（语义与 memory 模式完全一致），
 * 写命令经 {@link CommandEnvelope} 分发；所有取时经 {@link CommandClock}
 * （apply 前设置为命令携带的 propose 时刻），保证多副本 apply 逐字节一致。</p>
 *
 * <p>CAS 失败（epoch 失配、非法跃迁、版本冲突等）不抛异常：日志条目照常提交，
 * {@link ResultEnvelope#getMessage()} 携带原因、ok=false，各副本确定性一致。</p>
 *
 * <p>快照为全量单文件（{@link SnapshotEnvelope}），tmp→fsync→原子 rename；
 * 元数据体量小（数千行级），不做增量快照。</p>
 */
public final class ControlPlaneStateMachine extends BaseStateMachine {

    private static final Logger LOG = LoggerFactory.getLogger(ControlPlaneStateMachine.class);

    /** 暴露 SimpleStateMachineStorage 的 protected tmp 文件访问。 */
    private static final class SnapshotStorage extends SimpleStateMachineStorage {
        File tmpSnapshotFile(long term, long index) {
            return getTmpSnapshotFile(term, index);
        }
    }

    private final SnapshotStorage storage = new SnapshotStorage();
    private final CommandClock commandClock = new CommandClock();
    private long applyCount;

    private final InMemoryNodeRegistry nodes = new InMemoryNodeRegistry();
    private final InMemoryPlacementStore placements = new InMemoryPlacementStore();
    private final InMemoryCapabilityStateStore capabilities = new InMemoryCapabilityStateStore(commandClock);
    private final InMemoryMigrationTaskStore migrations = new InMemoryMigrationTaskStore(commandClock);
    private final InMemoryDecommissionStore decommissions = new InMemoryDecommissionStore(commandClock);
    private final InMemoryClusterConfigStore configs = new InMemoryClusterConfigStore();
    private final InMemoryNodeSuspicionStore suspicions = new InMemoryNodeSuspicionStore(commandClock);
    private final InMemoryDegradedPartitionStore degraded = new InMemoryDegradedPartitionStore(commandClock);

    // ---- 本地读句柄（voter 副本全量在本地，读不走共识） ----

    public InMemoryNodeRegistry nodes() {
        return nodes;
    }

    public InMemoryPlacementStore placements() {
        return placements;
    }

    public InMemoryCapabilityStateStore capabilities() {
        return capabilities;
    }

    public InMemoryMigrationTaskStore migrations() {
        return migrations;
    }

    public InMemoryDecommissionStore decommissions() {
        return decommissions;
    }

    public InMemoryClusterConfigStore configs() {
        return configs;
    }

    public InMemoryNodeSuspicionStore suspicions() {
        return suspicions;
    }

    public InMemoryDegradedPartitionStore degraded() {
        return degraded;
    }

    @Override
    public org.apache.ratis.statemachine.StateMachineStorage getStateMachineStorage() {
        return storage;
    }

    @Override
    public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage raftStorage)
            throws IOException {
        super.initialize(server, groupId, raftStorage);
        storage.init(raftStorage);
        SingleFileSnapshotInfo latest = storage.loadLatestSnapshot();
        if (latest != null) {
            byte[] bytes = Files.readAllBytes(latest.getFile().getPath());
            restore(SnapshotEnvelope.parseFrom(bytes));
            setLastAppliedTermIndex(latest.getTermIndex());
            LOG.info("control-plane state machine restored from snapshot {} ({} bytes)",
                    latest.getTermIndex(), bytes.length);
        }
    }

    // ---- apply ----

    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
        TermIndex termIndex = TermIndex.valueOf(trx.getLogEntry());
        ResultEnvelope result;
        try {
            CommandEnvelope command = CommandEnvelope.parseFrom(
                    trx.getStateMachineLogEntry().getLogData().toByteArray());
            commandClock.setNowMillis(proposeTimeOf(command));
            result = dispatch(command);
        } catch (RuntimeException | IOException e) {
            // 解析失败也必须提交确定性结果（各副本一致），不抛出、不中断日志流
            result = fail(e);
        }
        updateLastAppliedTermIndex(termIndex);
        // T4.3 门禁：每 1000 条 apply 输出状态哈希——跨节点日志互比即一致性哨兵，
        // 分叉（非确定性 apply）会以哈希不一致的形式立刻显性化
        if (++applyCount % 1000 == 0) {
            LOG.info("control-plane state checkpoint: applied={} {} stateHash={}",
                    applyCount, termIndex, stateHash());
        }
        return CompletableFuture.completedFuture(Message.valueOf(
                org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(result.toByteArray())));
    }

    private ResultEnvelope dispatch(CommandEnvelope env) {
        switch (env.getCmdCase()) {
            case REGISTER_NODE: {
                nodes.register(ControlPlaneCodec.fromProto(env.getRegisterNode().getInfo()));
                return ok();
            }
            case MARK_NODE_STATE: {
                NodeId id = NodeId.of(env.getMarkNodeState().getNodeId());
                nodes.markState(id, NodeState.valueOf(env.getMarkNodeState().getNewState()));
                long epoch = nodes.get(id).map(NodeInfo::stateEpoch).orElse(-1L);
                return ResultEnvelope.newBuilder().setOk(true).setNumericResult(epoch).build();
            }
            case TOMBSTONE_NODE: {
                nodes.tombstone(NodeId.of(env.getTombstoneNode().getNodeId()));
                return ok();
            }
            case REPLACE_ALL_PLACEMENTS: {
                List<Placement> list = new ArrayList<>(env.getReplaceAllPlacements().getPlacementsCount());
                for (com.ww.runtime.proto.consensus.PlacementV v : env.getReplaceAllPlacements().getPlacementsList()) {
                    list.add(ControlPlaneCodec.fromProto(v));
                }
                placements.replaceAll(env.getReplaceAllPlacements().getCapability(), list);
                return ok();
            }
            case CUTOVER:
                return ResultEnvelope.newBuilder()
                        .setOk(placements.cutover(env.getCutover().getCapability(),
                                env.getCutover().getPartition(),
                                NodeId.of(env.getCutover().getNewNode()),
                                env.getCutover().getExpectedEpoch(),
                                env.getCutover().getValidAfterMillis()))
                        .build();
            case PROMOTE_REPLICA:
                return ResultEnvelope.newBuilder()
                        .setOk(placements.promoteReplica(env.getPromoteReplica().getCapability(),
                                env.getPromoteReplica().getPartition(),
                                NodeId.of(env.getPromoteReplica().getNewNode()),
                                env.getPromoteReplica().getExpectedEpoch(),
                                env.getPromoteReplica().getValidAfterMillis()))
                        .build();
            case REASSIGN_REPLICAS: {
                Map<Integer, List<NodeId>> fixes = new LinkedHashMap<>();
                for (com.ww.runtime.proto.consensus.PartitionReplicasFixV fix
                        : env.getReassignReplicas().getFixesList()) {
                    List<NodeId> replicas = new ArrayList<>(fix.getNewReplicasCount());
                    for (String node : fix.getNewReplicasList()) {
                        replicas.add(NodeId.of(node));
                    }
                    fixes.put(fix.getPartition(), replicas);
                }
                placements.reassignReplicasBatch(env.getReassignReplicas().getCapability(), fixes);
                return ok();
            }
            case SET_DESIRED: {
                capabilities.setDesired(NodeId.of(env.getSetDesired().getNodeId()),
                        CapabilityType.parse(env.getSetDesired().getCapability()),
                        CapabilityState.valueOf(env.getSetDesired().getDesiredState()));
                return ok();
            }
            case SET_ACTUAL: {
                capabilities.setActual(NodeId.of(env.getSetActual().getNodeId()),
                        CapabilityType.parse(env.getSetActual().getCapability()),
                        CapabilityState.valueOf(env.getSetActual().getActualState()));
                return ok();
            }
            case DELETE_CAPABILITY: {
                capabilities.delete(NodeId.of(env.getDeleteCapability().getNodeId()));
                return ok();
            }
            case CREATE_MIGRATION_TASK: {
                long taskId = migrations.create(env.getCreateMigrationTask().getCapability(),
                        env.getCreateMigrationTask().getPartition(),
                        env.getCreateMigrationTask().getFromNode().isEmpty()
                                ? null : NodeId.of(env.getCreateMigrationTask().getFromNode()),
                        NodeId.of(env.getCreateMigrationTask().getToNode()));
                return ResultEnvelope.newBuilder().setOk(true).setNumericResult(taskId).build();
            }
            case TRANSITION_MIGRATION_TASK: {
                boolean done = migrations.transition(env.getTransitionMigrationTask().getTaskId(),
                        MigrationTaskState.valueOf(env.getTransitionMigrationTask().getNewState()));
                return ResultEnvelope.newBuilder().setOk(done).build();
            }
            case SAVE_MIGRATION_PROGRESS: {
                migrations.saveProgress(env.getSaveMigrationProgress().getTaskId(),
                        env.getSaveMigrationProgress().getCheckpointOffset(),
                        env.getSaveMigrationProgress().getItemsDone(),
                        env.getSaveMigrationProgress().getCheckpointJson().isEmpty()
                                ? null : env.getSaveMigrationProgress().getCheckpointJson());
                return ok();
            }
            case UPSERT_DECOMMISSION: {
                decommissions.upsert(ControlPlaneCodec.fromProto(env.getUpsertDecommission().getRecord()));
                return ok();
            }
            case SET_DECOMMISSION_STATE: {
                decommissions.setState(NodeId.of(env.getSetDecommissionState().getNodeId()),
                        com.ww.runtime.cluster.decommission.DecommissionState.valueOf(
                                env.getSetDecommissionState().getState()),
                        env.getSetDecommissionState().getDetail().isEmpty()
                                ? null : env.getSetDecommissionState().getDetail());
                return ok();
            }
            case PUT_CONFIG:
                return ResultEnvelope.newBuilder()
                        .setOk(configs.putIfVersion(env.getPutConfig().getKey(),
                                env.getPutConfig().getValue(),
                                env.getPutConfig().getExpectedVersion()))
                        .build();
            case DELETE_CONFIG:
                return ResultEnvelope.newBuilder()
                        .setOk(configs.deleteIfVersion(env.getDeleteConfig().getKey(),
                                env.getDeleteConfig().getExpectedVersion()))
                        .build();
            case VOTE_SUSPICION: {
                suspicions.vote(NodeId.of(env.getVoteSuspicion().getSuspect()),
                        NodeId.of(env.getVoteSuspicion().getObserver()),
                        env.getVoteSuspicion().getPhi());
                return ok();
            }
            case RECALL_SUSPICION: {
                suspicions.recall(NodeId.of(env.getRecallSuspicion().getSuspect()),
                        NodeId.of(env.getRecallSuspicion().getObserver()));
                return ok();
            }
            case CLEAR_SUSPICION: {
                suspicions.clear(NodeId.of(env.getClearSuspicion().getSuspect()));
                return ok();
            }
            case PRUNE_SUSPICION: {
                // cutoff 由 leader 计算随命令携带；ttl=0 使 cutoff=now 语义成立
                suspicions.pruneExpired(env.getPruneSuspicion().getCutoffMillis(), 0L);
                return ok();
            }
            case MARK_DEGRADED: {
                degraded.mark(env.getMarkDegraded().getCapability(),
                        env.getMarkDegraded().getPartition(),
                        NodeId.of(env.getMarkDegraded().getOwner()),
                        env.getMarkDegraded().getReason().isEmpty()
                                ? null : env.getMarkDegraded().getReason());
                return ok();
            }
            case CLEAR_DEGRADED: {
                degraded.clear(env.getClearDegraded().getCapability(), env.getClearDegraded().getPartition());
                return ok();
            }
            case BOOTSTRAP_IMPORT: {
                // 影子期一次性导入：restore 为逐表 upsert，重复 apply 幂等
                restore(env.getBootstrapImport().getState());
                return ok();
            }
            case HEARTBEAT_NODE: {
                nodes.heartbeat(NodeId.of(env.getHeartbeatNode().getNodeId()),
                        ControlPlaneCodec.fromProto(env.getHeartbeatNode().getResources()));
                return ok();
            }
            default:
                return ResultEnvelope.newBuilder()
                        .setOk(false)
                        .setMessage("unknown command: " + env.getCmdCase())
                        .build();
        }
    }

    /** 取该命令携带的 propose 时刻；无时钟语义的命令返回 0（不触发取时）。 */
    private static long proposeTimeOf(CommandEnvelope env) {
        switch (env.getCmdCase()) {
            case REGISTER_NODE: return env.getRegisterNode().getProposeTimeMillis();
            case MARK_NODE_STATE: return env.getMarkNodeState().getProposeTimeMillis();
            case TOMBSTONE_NODE: return env.getTombstoneNode().getProposeTimeMillis();
            case REPLACE_ALL_PLACEMENTS: return env.getReplaceAllPlacements().getProposeTimeMillis();
            case SET_DESIRED: return env.getSetDesired().getProposeTimeMillis();
            case SET_ACTUAL: return env.getSetActual().getProposeTimeMillis();
            case CREATE_MIGRATION_TASK: return env.getCreateMigrationTask().getProposeTimeMillis();
            case TRANSITION_MIGRATION_TASK: return env.getTransitionMigrationTask().getProposeTimeMillis();
            case SAVE_MIGRATION_PROGRESS: return env.getSaveMigrationProgress().getProposeTimeMillis();
            case SET_DECOMMISSION_STATE: return env.getSetDecommissionState().getProposeTimeMillis();
            case VOTE_SUSPICION: return env.getVoteSuspicion().getVoteMillis();
            case MARK_DEGRADED: return env.getMarkDegraded().getMarkMillis();
            case HEARTBEAT_NODE: return env.getHeartbeatNode().getProposeTimeMillis();
            default: return 0L;
        }
    }

    private static ResultEnvelope ok() {
        return ResultEnvelope.newBuilder().setOk(true).build();
    }

    private static ResultEnvelope fail(Throwable e) {
        return ResultEnvelope.newBuilder()
                .setOk(false)
                .setMessage(e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()))
                .build();
    }

    // ---- 快照 ----

    @Override
    public long takeSnapshot() throws IOException {
        TermIndex last = getLastAppliedTermIndex();
        if (last == null || (last.getTerm() <= 0 && last.getIndex() <= 0)) {
            return last == null ? 0L : last.getIndex();
        }
        byte[] bytes = dump().toByteArray();
        File tmp = storage.tmpSnapshotFile(last.getTerm(), last.getIndex());
        Files.createDirectories(tmp.getParentFile().toPath());
        try (FileOutputStream out = new FileOutputStream(tmp)) {
            out.write(bytes);
            out.getChannel().force(true);
        }
        File target = storage.getSnapshotFile(last.getTerm(), last.getIndex());
        try {
            Files.move(tmp.toPath(), target.toPath(),
                    StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING);
        }
        storage.loadLatestSnapshot();
        LOG.debug("control-plane snapshot taken at {} ({} bytes)", last, bytes.length);
        return last.getIndex();
    }

    /** 全量 dump：所有集合按稳定键排序，保证跨副本逐字节一致（哈希互比依赖此性质）。 */
    public SnapshotEnvelope dump() {
        SnapshotEnvelope.Builder builder = SnapshotEnvelope.newBuilder();
        List<NodeInfo> nodeList = new ArrayList<>(nodes.listAll());
        nodeList.sort(Comparator.comparing(info -> info.id().value()));
        for (NodeInfo info : nodeList) {
            builder.addNodes(ControlPlaneCodec.toProto(info));
        }
        List<String> caps = new ArrayList<>(placements.capabilityNames());
        caps.sort(Comparator.naturalOrder());
        for (String capability : caps) {
            for (Placement placement : placements.list(capability)) {
                builder.addPlacements(ControlPlaneCodec.toProto(capability, placement));
            }
            builder.addPlacementRevisions(CapabilityRevisionV.newBuilder()
                    .setCapability(capability)
                    .setRevision(placements.revision(capability))
                    .build());
        }
        for (com.ww.runtime.capability.CapabilityStateStore.CapabilityRecord record : capabilities.list()) {
            builder.addCapabilities(ControlPlaneCodec.toProto(record));
        }
        for (com.ww.runtime.migration.MigrationTask task : migrations.listAll()) {
            builder.addMigrationTasks(ControlPlaneCodec.toProto(task));
        }
        builder.setNextMigrationTaskId(migrations.nextTaskId());
        List<com.ww.runtime.cluster.decommission.DecommissionRecord> decommissionList =
                new ArrayList<>(decommissions.listAll());
        decommissionList.sort(Comparator.comparing(r -> r.node().value()));
        for (com.ww.runtime.cluster.decommission.DecommissionRecord record : decommissionList) {
            builder.addDecommissions(ControlPlaneCodec.toProto(record));
        }
        for (Map.Entry<String, com.ww.runtime.cluster.ClusterConfigStore.Entry> entry
                : new TreeMap<>(configs.entries()).entrySet()) {
            builder.addConfigs(ControlPlaneCodec.toProto(entry.getKey(), entry.getValue()));
        }
        List<VoteView> voteList = new ArrayList<>(suspicions.allVotes());
        voteList.sort(Comparator.comparing((VoteView v) -> v.suspect().value())
                .thenComparing(v -> v.observer().value()));
        for (VoteView vote : voteList) {
            builder.addSuspicions(ControlPlaneCodec.toProto(vote));
        }
        for (DegradedPartition record : degraded.listAll()) {
            builder.addDegraded(ControlPlaneCodec.toProto(record));
        }
        return builder.build();
    }

    /** 快照加载：仅应在 initialize（进程启动、无并发 apply）时调用。 */
    public void restore(SnapshotEnvelope snapshot) {
        for (com.ww.runtime.proto.consensus.NodeInfoV v : snapshot.getNodesList()) {
            nodes.restore(ControlPlaneCodec.fromProto(v));
        }
        Map<String, List<Placement>> byCapability = new LinkedHashMap<>();
        for (com.ww.runtime.proto.consensus.PlacementV v : snapshot.getPlacementsList()) {
            byCapability.computeIfAbsent(v.getCapability(), ignored -> new ArrayList<>())
                    .add(ControlPlaneCodec.fromProto(v));
        }
        byCapability.forEach(placements::replaceAll);
        for (CapabilityRevisionV revision : snapshot.getPlacementRevisionsList()) {
            placements.restoreRevision(revision.getCapability(), revision.getRevision());
        }
        for (com.ww.runtime.proto.consensus.CapabilityRecordV v : snapshot.getCapabilitiesList()) {
            capabilities.restoreRecord(ControlPlaneCodec.fromProto(v));
        }
        for (com.ww.runtime.proto.consensus.MigrationTaskV v : snapshot.getMigrationTasksList()) {
            migrations.restoreTask(ControlPlaneCodec.fromProto(v));
        }
        if (snapshot.getNextMigrationTaskId() > 0) {
            migrations.restoreIdSeq(snapshot.getNextMigrationTaskId());
        }
        for (com.ww.runtime.proto.consensus.DecommissionRecordV v : snapshot.getDecommissionsList()) {
            decommissions.upsert(ControlPlaneCodec.fromProto(v));
        }
        for (com.ww.runtime.proto.consensus.ConfigEntryV v : snapshot.getConfigsList()) {
            configs.restoreEntry(v.getKey(), v.getValue(), v.getVersion());
        }
        for (com.ww.runtime.proto.consensus.SuspicionVoteV v : snapshot.getSuspicionsList()) {
            suspicions.restoreVote(ControlPlaneCodec.fromProto(v));
        }
        for (com.ww.runtime.proto.consensus.DegradedPartitionV v : snapshot.getDegradedList()) {
            degraded.restore(ControlPlaneCodec.fromProto(v));
        }
    }

    /** 全量状态 SHA-256（十六进制）：跨副本一致性互比与确定性测试用。 */
    public String stateHash() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(dump().toByteArray()));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
