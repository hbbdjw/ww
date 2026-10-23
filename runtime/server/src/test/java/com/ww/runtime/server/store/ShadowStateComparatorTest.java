package com.ww.runtime.server.store;

import com.ww.runtime.proto.consensus.CapabilityRevisionV;
import com.ww.runtime.proto.consensus.MigrationTaskV;
import com.ww.runtime.proto.consensus.NodeInfoV;
import com.ww.runtime.proto.consensus.PlacementV;
import com.ww.runtime.proto.consensus.ResourceSnapshotV;
import com.ww.runtime.proto.consensus.SnapshotEnvelope;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 影子全量比对：时间戳/资源/taskId/revision 归一化后语义一致 = 零 diff；
 * 结构性差异（缺行、epoch 不同）必须暴露。
 */
class ShadowStateComparatorTest {

    private static NodeInfoV node(String id, long epoch, long resourcesAt) {
        return NodeInfoV.newBuilder()
                .setNodeId(id).setHost("10.0.0.1").setGrpcPort(9100).setHttpPort(8090)
                .setState("ACTIVE").setStateEpoch(epoch).setWeight(1.0).setZone("z1")
                .setResources(ResourceSnapshotV.newBuilder()
                        .setCpuPercent(10).setMemTotalBytes(100).setMemUsedBytes(20)
                        .setDiskTotalBytes(1000).setDiskUsedBytes(300)
                        .setUpdatedAtMillis(resourcesAt))
                .build();
    }

    private static PlacementV placement(String cap, int partition, String node, String role,
                                        long epoch, long validAfter) {
        return PlacementV.newBuilder()
                .setCapability(cap).setPartition(partition).setNodeId(node)
                .setRole(role).setEpoch(epoch).setValidAfterMs(validAfter)
                .build();
    }

    private static MigrationTaskV task(long id, String cap, int partition, String to,
                                       String state, long updatedAt) {
        return MigrationTaskV.newBuilder()
                .setTaskId(id).setCapability(cap).setPartition(partition)
                .setFromNode("n1").setToNode(to).setState(state)
                .setCheckpointOffset(0).setItemsDone(0).setUpdatedAtMillis(updatedAt)
                .build();
    }

    @Test
    void timestampsResourcesTaskIdsAndRevisionsAreNormalizedAway() {
        SnapshotEnvelope jdbc = SnapshotEnvelope.newBuilder()
                .addNodes(node("n1", 3L, 111L))
                .addPlacements(placement("STORAGE", 0, "n1", "PRIMARY", 5L, 999L))
                .addPlacementRevisions(CapabilityRevisionV.newBuilder()
                        .setCapability("STORAGE").setRevision(42L))
                .addMigrationTasks(task(7L, "STORAGE", 0, "n2", "COPYING", 123L))
                .build();
        // 影子侧：资源/时间戳/taskId/revision 全不同，结构语义相同
        SnapshotEnvelope raft = SnapshotEnvelope.newBuilder()
                .addNodes(node("n1", 3L, 222L))
                .addPlacements(placement("STORAGE", 0, "n1", "PRIMARY", 5L, 0L))
                .addPlacementRevisions(CapabilityRevisionV.newBuilder()
                        .setCapability("STORAGE").setRevision(7L))
                .addMigrationTasks(task(9L, "STORAGE", 0, "n2", "COPYING", 456L))
                .build();
        assertThat(ShadowStateComparator.diff(jdbc, raft)).isEmpty();
    }

    @Test
    void structuralDifferencesAreReported() {
        SnapshotEnvelope jdbc = SnapshotEnvelope.newBuilder()
                .addNodes(node("n1", 3L, 111L))
                .addNodes(node("n2", 1L, 111L))
                .addPlacements(placement("STORAGE", 0, "n1", "PRIMARY", 5L, 0L))
                .build();
        SnapshotEnvelope raft = SnapshotEnvelope.newBuilder()
                .addNodes(node("n1", 4L, 111L))          // epoch 漂移
                .addPlacements(placement("STORAGE", 0, "n2", "PRIMARY", 5L, 0L)) // 属主不同
                .build();
        List<String> diffs = ShadowStateComparator.diff(jdbc, raft);
        assertThat(diffs).anyMatch(d -> d.startsWith("nodes missing-in-raft: n2"));
        assertThat(diffs).anyMatch(d -> d.startsWith("nodes value-differs: n1"));
        assertThat(diffs).anyMatch(d -> d.startsWith("placements missing-in-jdbc"));
        assertThat(diffs).anyMatch(d -> d.startsWith("placements missing-in-raft"));
    }

    @Test
    void taskMatchingIgnoresIdOrdering() {
        // 同内容任务、不同 taskId 与列出顺序 → 归一化排序后一致
        SnapshotEnvelope jdbc = SnapshotEnvelope.newBuilder()
                .addMigrationTasks(task(1L, "STORAGE", 5, "n2", "PENDING", 100L))
                .addMigrationTasks(task(2L, "STORAGE", 3, "n3", "PENDING", 100L))
                .build();
        SnapshotEnvelope raft = SnapshotEnvelope.newBuilder()
                .addMigrationTasks(task(8L, "STORAGE", 3, "n3", "PENDING", 700L))
                .addMigrationTasks(task(9L, "STORAGE", 5, "n2", "PENDING", 700L))
                .build();
        assertThat(ShadowStateComparator.diff(jdbc, raft)).isEmpty();
    }
}
