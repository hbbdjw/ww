package com.ww.runtime.consensus;

import com.ww.runtime.capability.CapabilityStateStore.CapabilityRecord;
import com.ww.runtime.cluster.ClusterConfigStore;
import com.ww.runtime.cluster.InMemoryNodeSuspicionStore.VoteView;
import com.ww.runtime.cluster.decommission.DecommissionRecord;
import com.ww.runtime.cluster.decommission.DecommissionState;
import com.ww.runtime.common.CapabilityState;
import com.ww.runtime.common.CapabilityType;
import com.ww.runtime.common.MigrationTaskState;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.PlacementRole;
import com.ww.runtime.common.ResourceSnapshot;
import com.ww.runtime.migration.MigrationTask;
import com.ww.runtime.placement.DegradedPartition;
import com.ww.runtime.placement.Placement;
import com.ww.runtime.proto.consensus.CapabilityRecordV;
import com.ww.runtime.proto.consensus.ConfigEntryV;
import com.ww.runtime.proto.consensus.DecommissionRecordV;
import com.ww.runtime.proto.consensus.DegradedPartitionV;
import com.ww.runtime.proto.consensus.MigrationTaskV;
import com.ww.runtime.proto.consensus.NodeInfoV;
import com.ww.runtime.proto.consensus.PlacementV;
import com.ww.runtime.proto.consensus.ResourceSnapshotV;
import com.ww.runtime.proto.consensus.SuspicionVoteV;

/**
 * consensus.proto 消息与领域 record 的双向转换（快照 dump/restore 与命令构造共用）。
 * 枚举以字符串承载（演进弹性），转换失败抛 IllegalArgumentException，由调用方归入命令失败结果。
 */
public final class ControlPlaneCodec {

    private ControlPlaneCodec() {
    }

    // ---- NodeInfo ----

    public static NodeInfoV toProto(NodeInfo info) {
        NodeInfoV.Builder builder = NodeInfoV.newBuilder()
                .setNodeId(info.id().value())
                .setHost(info.host())
                .setGrpcPort(info.grpcPort())
                .setHttpPort(info.httpPort())
                .setState(info.state().name())
                .setStateEpoch(info.stateEpoch())
                .setWeight(info.weight())
                .setZone(info.zone() == null ? "" : info.zone());
        if (info.resources() != null) {
            builder.setResources(toProto(info.resources()));
        }
        return builder.build();
    }

    public static NodeInfo fromProto(NodeInfoV v) {
        // NodeInfo 校验 resources/zone 非 null：缺省资源映射为零值快照、空 zone 保留 ""
        return NodeInfo.of(NodeId.of(v.getNodeId()), v.getHost(), v.getGrpcPort(), v.getHttpPort(),
                NodeState.valueOf(v.getState()), v.getStateEpoch(), v.getWeight(),
                v.hasResources() ? fromProto(v.getResources())
                        : ResourceSnapshot.of(0, 0, 0, 0, 0, 0L),
                v.getZone());
    }

    public static ResourceSnapshotV toProto(ResourceSnapshot snapshot) {
        return ResourceSnapshotV.newBuilder()
                .setCpuPercent(snapshot.cpuPercent())
                .setMemTotalBytes(snapshot.memTotalBytes())
                .setMemUsedBytes(snapshot.memUsedBytes())
                .setDiskTotalBytes(snapshot.diskTotalBytes())
                .setDiskUsedBytes(snapshot.diskUsedBytes())
                .setUpdatedAtMillis(snapshot.updatedAtMillis())
                .build();
    }

    public static ResourceSnapshot fromProto(ResourceSnapshotV v) {
        return ResourceSnapshot.of(v.getCpuPercent(), v.getMemTotalBytes(), v.getMemUsedBytes(),
                v.getDiskTotalBytes(), v.getDiskUsedBytes(), v.getUpdatedAtMillis());
    }

    // ---- Placement ----

    public static PlacementV toProto(String capability, Placement placement) {
        return PlacementV.newBuilder()
                .setCapability(capability)
                .setPartition(placement.partition())
                .setNodeId(placement.node().value())
                .setRole(placement.role().name())
                .setEpoch(placement.epoch())
                .setValidAfterMs(placement.validAfterMs())
                .build();
    }

    public static Placement fromProto(PlacementV v) {
        return new Placement(v.getPartition(), NodeId.of(v.getNodeId()),
                PlacementRole.valueOf(v.getRole()), v.getEpoch(), v.getValidAfterMs());
    }

    // ---- CapabilityRecord ----

    public static CapabilityRecordV toProto(CapabilityRecord record) {
        return CapabilityRecordV.newBuilder()
                .setNodeId(record.node().value())
                .setCapability(record.type().name())
                .setDesired(record.desired().name())
                .setActual(record.actual().name())
                .setUpdatedAtMillis(record.updatedAtMillis())
                .build();
    }

    public static CapabilityRecord fromProto(CapabilityRecordV v) {
        return new CapabilityRecord(NodeId.of(v.getNodeId()), CapabilityType.valueOf(v.getCapability()),
                CapabilityState.valueOf(v.getDesired()), CapabilityState.valueOf(v.getActual()),
                v.getUpdatedAtMillis());
    }

    // ---- MigrationTask ----

    public static MigrationTaskV toProto(MigrationTask task) {
        return MigrationTaskV.newBuilder()
                .setTaskId(task.taskId())
                .setCapability(task.capability())
                .setPartition(task.partition())
                .setFromNode(task.fromNode() == null ? "" : task.fromNode().value())
                .setToNode(task.toNode().value())
                .setState(task.state().name())
                .setCheckpointOffset(task.checkpointOffset())
                .setItemsDone(task.itemsDone())
                .setCheckpointJson(task.checkpointJson() == null ? "" : task.checkpointJson())
                .setUpdatedAtMillis(task.updatedAtMillis())
                .build();
    }

    public static MigrationTask fromProto(MigrationTaskV v) {
        return new MigrationTask(v.getTaskId(), v.getCapability(), v.getPartition(),
                v.getFromNode().isEmpty() ? null : NodeId.of(v.getFromNode()),
                NodeId.of(v.getToNode()), MigrationTaskState.valueOf(v.getState()),
                v.getCheckpointOffset(), v.getItemsDone(),
                v.getCheckpointJson().isEmpty() ? null : v.getCheckpointJson(),
                v.getUpdatedAtMillis());
    }

    // ---- DecommissionRecord ----

    public static DecommissionRecordV toProto(DecommissionRecord record) {
        DecommissionRecordV.Builder builder = DecommissionRecordV.newBuilder()
                .setNodeId(record.node().value())
                .setState(record.state().name())
                .setForce(record.force())
                .setDetail(record.detail() == null ? "" : record.detail())
                .setStartedAtMillis(record.startedAtMillis())
                .setUpdatedAtMillis(record.updatedAtMillis());
        if (record.completedAtMillis() != null) {
            builder.setCompletedAtMillis(record.completedAtMillis());
        }
        return builder.build();
    }

    public static DecommissionRecord fromProto(DecommissionRecordV v) {
        return new DecommissionRecord(NodeId.of(v.getNodeId()), DecommissionState.valueOf(v.getState()),
                v.getForce(), v.getDetail().isEmpty() ? null : v.getDetail(),
                v.getStartedAtMillis(), v.getUpdatedAtMillis(),
                v.hasCompletedAtMillis() ? v.getCompletedAtMillis() : null);
    }

    // ---- ClusterConfigStore.Entry ----

    public static ConfigEntryV toProto(String key, ClusterConfigStore.Entry entry) {
        return ConfigEntryV.newBuilder()
                .setKey(key)
                .setValue(entry.value())
                .setVersion(entry.version())
                .build();
    }

    // ---- Suspicion VoteView ----

    public static SuspicionVoteV toProto(VoteView vote) {
        return SuspicionVoteV.newBuilder()
                .setSuspect(vote.suspect().value())
                .setObserver(vote.observer().value())
                .setPhi(vote.phi())
                .setUpdatedAtMillis(vote.updatedAtMillis())
                .build();
    }

    public static VoteView fromProto(SuspicionVoteV v) {
        return new VoteView(NodeId.of(v.getSuspect()), NodeId.of(v.getObserver()),
                v.getPhi(), v.getUpdatedAtMillis());
    }

    // ---- DegradedPartition ----

    public static DegradedPartitionV toProto(DegradedPartition record) {
        return DegradedPartitionV.newBuilder()
                .setCapability(record.capability())
                .setPartition(record.partition())
                .setOwner(record.owner().value())
                .setSinceMs(record.sinceMs())
                .setReason(record.reason() == null ? "" : record.reason())
                .build();
    }

    public static DegradedPartition fromProto(DegradedPartitionV v) {
        return new DegradedPartition(v.getCapability(), v.getPartition(), NodeId.of(v.getOwner()),
                v.getSinceMs(), v.getReason().isEmpty() ? null : v.getReason());
    }
}
