package com.ww.runtime.server.store;

import com.ww.runtime.proto.consensus.CapabilityRecordV;
import com.ww.runtime.proto.consensus.ConfigEntryV;
import com.ww.runtime.proto.consensus.DecommissionRecordV;
import com.ww.runtime.proto.consensus.DegradedPartitionV;
import com.ww.runtime.proto.consensus.MigrationTaskV;
import com.ww.runtime.proto.consensus.NodeInfoV;
import com.ww.runtime.proto.consensus.PlacementV;
import com.ww.runtime.proto.consensus.ResourceSnapshotV;
import com.ww.runtime.proto.consensus.SnapshotEnvelope;
import com.ww.runtime.proto.consensus.SuspicionVoteV;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * 影子全量比对：JDBC dump 与状态机 dump 归一化后逐段 diff。
 *
 * <p>归一化规则（两侧时钟源不同、影子异步滞后，只比结构语义不比瞬时值）：
 * 时间戳/资源快照/valid_after/since_ms 归零；migration task_id 归零并按
 * (capability, partition, from, to) 匹配；placement_revisions 不参与比对
 * （两侧计数源不同）。</p>
 */
public final class ShadowStateComparator {

    /** 单次报告的最大 diff 条数（防止全表漂移刷爆日志）。 */
    private static final int MAX_DIFFS = 20;

    private ShadowStateComparator() {
    }

    public static SnapshotEnvelope normalize(SnapshotEnvelope raw) {
        SnapshotEnvelope.Builder out = SnapshotEnvelope.newBuilder();
        List<NodeInfoV> nodes = new ArrayList<>(raw.getNodesList().stream()
                .map(node -> node.toBuilder()
                        .setStateEpoch(node.getStateEpoch())
                        .setResources(ResourceSnapshotV.getDefaultInstance())
                        .build())
                .toList());
        nodes.sort(Comparator.comparing(NodeInfoV::getNodeId));
        out.addAllNodes(nodes);

        List<PlacementV> placements = new ArrayList<>(raw.getPlacementsList().stream()
                .map(p -> p.toBuilder().setValidAfterMs(0L).build())
                .toList());
        placements.sort(Comparator.comparing(PlacementV::getCapability)
                .thenComparingInt(PlacementV::getPartition)
                .thenComparing(PlacementV::getRole)
                .thenComparing(PlacementV::getNodeId));
        out.addAllPlacements(placements);
        // placement_revisions 有意不复制（不参与比对）

        List<CapabilityRecordV> capabilities = new ArrayList<>(raw.getCapabilitiesList().stream()
                .map(c -> c.toBuilder().setUpdatedAtMillis(0L).build())
                .toList());
        capabilities.sort(Comparator.comparing(CapabilityRecordV::getNodeId)
                .thenComparing(CapabilityRecordV::getCapability));
        out.addAllCapabilities(capabilities);

        List<MigrationTaskV> tasks = new ArrayList<>(raw.getMigrationTasksList().stream()
                .map(t -> t.toBuilder().setTaskId(0L).setUpdatedAtMillis(0L).build())
                .toList());
        tasks.sort(Comparator.comparing(MigrationTaskV::getCapability)
                .thenComparingInt(MigrationTaskV::getPartition)
                .thenComparing(MigrationTaskV::getFromNode)
                .thenComparing(MigrationTaskV::getToNode));
        out.addAllMigrationTasks(tasks);

        List<DecommissionRecordV> decommissions = new ArrayList<>(raw.getDecommissionsList().stream()
                .map(d -> d.toBuilder()
                        .setStartedAtMillis(0L).setUpdatedAtMillis(0L).clearCompletedAtMillis()
                        .build())
                .toList());
        decommissions.sort(Comparator.comparing(DecommissionRecordV::getNodeId));
        out.addAllDecommissions(decommissions);

        List<ConfigEntryV> configs = new ArrayList<>(raw.getConfigsList());
        configs.sort(Comparator.comparing(ConfigEntryV::getKey));
        out.addAllConfigs(configs);

        List<SuspicionVoteV> suspicions = new ArrayList<>(raw.getSuspicionsList().stream()
                .map(s -> s.toBuilder().setUpdatedAtMillis(0L).setPhi(0d).build())
                .toList());
        suspicions.sort(Comparator.comparing(SuspicionVoteV::getSuspect)
                .thenComparing(SuspicionVoteV::getObserver));
        out.addAllSuspicions(suspicions);

        List<DegradedPartitionV> degraded = new ArrayList<>(raw.getDegradedList().stream()
                .map(d -> d.toBuilder().setSinceMs(0L).build())
                .toList());
        degraded.sort(Comparator.comparing(DegradedPartitionV::getCapability)
                .thenComparingInt(DegradedPartitionV::getPartition));
        out.addAllDegraded(degraded);
        return out.build();
    }

    /** 返回逐段 diff 描述；空列表 = 完全一致。 */
    public static List<String> diff(SnapshotEnvelope jdbcRaw, SnapshotEnvelope raftRaw) {
        SnapshotEnvelope jdbc = normalize(jdbcRaw);
        SnapshotEnvelope raft = normalize(raftRaw);
        List<String> diffs = new ArrayList<>();
        diffSection(diffs, "nodes", jdbc.getNodesList(), raft.getNodesList(), NodeInfoV::getNodeId);
        diffSection(diffs, "placements", jdbc.getPlacementsList(), raft.getPlacementsList(),
                p -> p.getCapability() + "/" + p.getPartition() + "/" + p.getRole() + "/" + p.getNodeId());
        diffSection(diffs, "capabilities", jdbc.getCapabilitiesList(), raft.getCapabilitiesList(),
                c -> c.getNodeId() + "/" + c.getCapability());
        diffSection(diffs, "migrationTasks", jdbc.getMigrationTasksList(), raft.getMigrationTasksList(),
                t -> t.getCapability() + "/" + t.getPartition() + "/" + t.getToNode());
        diffSection(diffs, "decommissions", jdbc.getDecommissionsList(), raft.getDecommissionsList(),
                DecommissionRecordV::getNodeId);
        diffSection(diffs, "configs", jdbc.getConfigsList(), raft.getConfigsList(), ConfigEntryV::getKey);
        diffSection(diffs, "suspicions", jdbc.getSuspicionsList(), raft.getSuspicionsList(),
                s -> s.getSuspect() + "/" + s.getObserver());
        diffSection(diffs, "degraded", jdbc.getDegradedList(), raft.getDegradedList(),
                d -> d.getCapability() + "/" + d.getPartition());
        return diffs;
    }

    private static <T> void diffSection(List<String> diffs, String section,
                                        List<T> jdbc, List<T> raft,
                                        java.util.function.Function<T, String> keyOf) {
        if (jdbc.equals(raft)) {
            return;
        }
        java.util.Map<String, T> jdbcByKey = new java.util.LinkedHashMap<>();
        jdbc.forEach(item -> jdbcByKey.put(keyOf.apply(item), item));
        java.util.Map<String, T> raftByKey = new java.util.LinkedHashMap<>();
        raft.forEach(item -> raftByKey.put(keyOf.apply(item), item));
        for (var entry : jdbcByKey.entrySet()) {
            T other = raftByKey.get(entry.getKey());
            addDiff(diffs, section, other == null
                    ? "missing-in-raft: " + entry.getKey()
                    : (other.equals(entry.getValue()) ? null
                            : "value-differs: " + entry.getKey()
                                    + " jdbc=" + brief(entry.getValue()) + " raft=" + brief(other)));
        }
        for (String key : raftByKey.keySet()) {
            if (!jdbcByKey.containsKey(key)) {
                addDiff(diffs, section, "missing-in-jdbc: " + key);
            }
        }
    }

    private static void addDiff(List<String> diffs, String section, String detail) {
        if (detail != null && diffs.size() < MAX_DIFFS) {
            diffs.add(section + " " + detail);
        }
    }

    /** protobuf TextFormat 太长，toString 单行化并截断。 */
    private static String brief(Object value) {
        String text = String.valueOf(value).replace('\n', ' ');
        return text.length() > 200 ? text.substring(0, 200) + "..." : text;
    }
}
