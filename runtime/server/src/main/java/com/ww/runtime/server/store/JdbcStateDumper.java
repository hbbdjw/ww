package com.ww.runtime.server.store;

import com.ww.runtime.capability.CapabilityStateStore;
import com.ww.runtime.cluster.NodeRegistry;
import com.ww.runtime.common.CapabilityType;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.consensus.ControlPlaneCodec;
import com.ww.runtime.migration.MigrationTask;
import com.ww.runtime.migration.MigrationTaskStore;
import com.ww.runtime.placement.DegradedPartition;
import com.ww.runtime.placement.DegradedPartitionStore;
import com.ww.runtime.placement.Placement;
import com.ww.runtime.placement.PlacementStore;
import com.ww.runtime.proto.consensus.CapabilityRevisionV;
import com.ww.runtime.proto.consensus.ConfigEntryV;
import com.ww.runtime.proto.consensus.SnapshotEnvelope;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * JDBC 侧全量状态 dump（影子比对与 bootstrap 导入共用）：
 * 8 张 rt_* 表 → {@link SnapshotEnvelope}，排序规则与状态机 dump() 完全一致。
 *
 * <p>接口能枚举的走 store 接口；只有读接口的表（config/suspicion/decommission 全量）
 * 走只读 SQL。心跳/资源列照常导出（bootstrap 导入需要完整 NodeInfo），
 * 比对时由 {@link ShadowStateComparator#normalize} 归零。</p>
 */
public final class JdbcStateDumper {

    private final DataSource dataSource;
    private final NodeRegistry nodeRegistry;
    private final PlacementStore placementStore;
    private final CapabilityStateStore capabilityStore;
    private final MigrationTaskStore migrationTaskStore;
    private final DegradedPartitionStore degradedStore;

    public JdbcStateDumper(DataSource dataSource,
                           NodeRegistry nodeRegistry,
                           PlacementStore placementStore,
                           CapabilityStateStore capabilityStore,
                           MigrationTaskStore migrationTaskStore,
                           DegradedPartitionStore degradedStore) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.nodeRegistry = Objects.requireNonNull(nodeRegistry, "nodeRegistry");
        this.placementStore = Objects.requireNonNull(placementStore, "placementStore");
        this.capabilityStore = Objects.requireNonNull(capabilityStore, "capabilityStore");
        this.migrationTaskStore = Objects.requireNonNull(migrationTaskStore, "migrationTaskStore");
        this.degradedStore = Objects.requireNonNull(degradedStore, "degradedStore");
    }

    public SnapshotEnvelope dump() throws SQLException {
        SnapshotEnvelope.Builder builder = SnapshotEnvelope.newBuilder();

        List<NodeInfo> nodes = new ArrayList<>(nodeRegistry.listAll());
        nodes.sort(Comparator.comparing(info -> info.id().value()));
        for (NodeInfo info : nodes) {
            builder.addNodes(ControlPlaneCodec.toProto(info));
        }

        for (CapabilityType type : CapabilityType.values()) {
            String capability = type.name();
            List<Placement> rows = placementStore.list(capability);
            if (rows.isEmpty()) {
                continue;
            }
            for (Placement placement : rows) {
                builder.addPlacements(ControlPlaneCodec.toProto(capability, placement));
            }
            builder.addPlacementRevisions(CapabilityRevisionV.newBuilder()
                    .setCapability(capability)
                    .setRevision(placementStore.revision(capability))
                    .build());
        }

        capabilityStore.list().forEach(record ->
                builder.addCapabilities(ControlPlaneCodec.toProto(record)));

        long maxTaskId = 0L;
        for (MigrationTask task : migrationTaskStore.listAll()) {
            builder.addMigrationTasks(ControlPlaneCodec.toProto(task));
            maxTaskId = Math.max(maxTaskId, task.taskId());
        }
        builder.setNextMigrationTaskId(maxTaskId + 1);

        dumpDecommissions(builder);
        dumpConfigs(builder);
        dumpSuspicions(builder);

        for (DegradedPartition record : degradedStore.listAll()) {
            builder.addDegraded(ControlPlaneCodec.toProto(record));
        }
        return builder.build();
    }

    private void dumpDecommissions(SnapshotEnvelope.Builder builder) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT node_id, state, force_flag, detail, started_at, updated_at, completed_at "
                             + "FROM rt_decommission ORDER BY node_id")) {
            while (rs.next()) {
                var record = com.ww.runtime.proto.consensus.DecommissionRecordV.newBuilder()
                        .setNodeId(rs.getString("node_id"))
                        .setState(rs.getString("state"))
                        .setForce(rs.getBoolean("force_flag"))
                        .setDetail(rs.getString("detail") == null ? "" : rs.getString("detail"))
                        .setStartedAtMillis(rs.getLong("started_at"))
                        .setUpdatedAtMillis(rs.getLong("updated_at"));
                long completedAt = rs.getLong("completed_at");
                if (!rs.wasNull()) {
                    record.setCompletedAtMillis(completedAt);
                }
                builder.addDecommissions(record);
            }
        }
    }

    private void dumpConfigs(SnapshotEnvelope.Builder builder) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT cfg_key, cfg_value, version FROM rt_cluster_config ORDER BY cfg_key")) {
            while (rs.next()) {
                String value = rs.getString("cfg_value");
                builder.addConfigs(ConfigEntryV.newBuilder()
                        .setKey(rs.getString("cfg_key"))
                        .setValue(value == null ? "" : value)
                        .setVersion(rs.getLong("version")));
            }
        }
    }

    private void dumpSuspicions(SnapshotEnvelope.Builder builder) throws SQLException {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT suspect_node_id, observer_node_id, phi, updated_at_ms "
                             + "FROM rt_node_suspicion ORDER BY suspect_node_id, observer_node_id")) {
            while (rs.next()) {
                builder.addSuspicions(com.ww.runtime.proto.consensus.SuspicionVoteV.newBuilder()
                        .setSuspect(rs.getString("suspect_node_id"))
                        .setObserver(rs.getString("observer_node_id"))
                        .setPhi(rs.getDouble("phi"))
                        .setUpdatedAtMillis(rs.getLong("updated_at_ms")));
            }
        }
    }
}
