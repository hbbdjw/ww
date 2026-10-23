package com.ww.runtime.server.projection;

import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.proto.consensus.CapabilityRecordV;
import com.ww.runtime.proto.consensus.CapabilityRevisionV;
import com.ww.runtime.proto.consensus.ConfigEntryV;
import com.ww.runtime.proto.consensus.DecommissionRecordV;
import com.ww.runtime.proto.consensus.DegradedPartitionV;
import com.ww.runtime.proto.consensus.MigrationTaskV;
import com.ww.runtime.proto.consensus.NodeInfoV;
import com.ww.runtime.proto.consensus.PlacementV;
import com.ww.runtime.proto.consensus.SnapshotEnvelope;
import com.ww.runtime.proto.consensus.SuspicionVoteV;
import com.ww.runtime.server.store.ShadowStateComparator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * PG 投影器（raft 模式专用）：leader 周期性把状态机已提交状态投影回 rt_* 表，
 * PG 从"事实源"降级为"只读查询索引 + rt_log 日志库"——UI/Admin/运维 SQL 体验不变。
 *
 * <p>投影可丢可重建：任何失败只告警重试，绝不影响共识链路。两级节流：</p>
 * <ul>
 *   <li>结构哈希门控——归一化 dump（时间戳/资源/taskId 归零，复用
 *       {@link ShadowStateComparator#normalize}）的 SHA-256 未变则跳过全量投影；</li>
 *   <li>遥测小写——rt_node 资源/心跳列每周期独立 UPDATE（N 行级，秒级新鲜度，
 *       不受结构哈希门控影响）。</li>
 * </ul>
 *
 * <p>游标表 rt_projection_cursor 记录 last_hash，重启后避免冗余重投影；
 * 即使丢失，全量重投影亦幂等。</p>
 *
 * <p><b>影子模式（store=jdbc）严禁启用</b>：JDBC 是事实源，回写会造成噪声与竞争。</p>
 */
public final class PgProjector implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(PgProjector.class);

    private static final String CURSOR_DDL = """
            CREATE TABLE IF NOT EXISTS rt_projection_cursor (
                id           INT PRIMARY KEY,
                last_hash    VARCHAR(64),
                projected_at BIGINT
            )""";

    private final DataSource dataSource;
    private final ControlPlaneStateMachine stateMachine;
    private final long intervalMillis;
    private final BooleanSupplier activeLeader;

    private volatile String lastHash;
    private volatile boolean running;
    private ScheduledExecutorService scheduler;

    /**
     * @param activeLeader 每周期判定是否执行（raft leader 才投影，防多写者竞争）
     */
    public PgProjector(DataSource dataSource,
                       ControlPlaneStateMachine stateMachine,
                       long intervalMillis,
                       BooleanSupplier activeLeader) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.intervalMillis = intervalMillis;
        this.activeLeader = Objects.requireNonNull(activeLeader, "activeLeader");
    }

    public void start() {
        // 容错启动：raft 模式下 PG 可能晚于/暂不可用（投影是可丢的重建链路），
        // 游标表 DDL 与读取失败只告警，由每周期 projectSafely 重试
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute(CURSOR_DDL);
            loadCursor(conn);
        } catch (SQLException e) {
            LOG.warn("projection cursor init deferred (pg unavailable?): {}", e.toString());
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "rt-pg-projector");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.scheduleWithFixedDelay(this::projectSafely, intervalMillis, intervalMillis,
                TimeUnit.MILLISECONDS);
        running = true;
        LOG.info("pg projector started (interval={}ms)", intervalMillis);
    }

    @Override
    public void close() {
        running = false;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    public boolean isRunning() {
        return running;
    }

    void projectSafely() {
        try {
            projectOnce();
        } catch (Throwable t) {
            LOG.warn("pg projection cycle failed (will retry): {}", t.toString());
        }
    }

    /** 单轮投影：遥测每周期写；结构变更才全量写（单事务）。 */
    void projectOnce() throws SQLException {
        if (!activeLeader.getAsBoolean()) {
            return;
        }
        SnapshotEnvelope dump = stateMachine.dump();
        projectTelemetry(dump);
        String hash = structuralHash(dump);
        if (hash.equals(lastHash)) {
            return;
        }
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute(CURSOR_DDL); // 幂等：start 时 PG 不可达的兜底
                }
                upsertNodes(conn, dump);
                replacePlacements(conn, dump);
                upsertCapabilities(conn, dump);
                upsertMigrationTasks(conn, dump);
                upsertDecommissions(conn, dump);
                replaceConfigs(conn, dump);
                replaceSuspicions(conn, dump);
                replaceDegraded(conn, dump);
                saveCursor(conn, hash);
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        }
        lastHash = hash;
        LOG.info("pg projection applied: nodes={} placements={} tasks={} configs={} hash={}",
                dump.getNodesCount(), dump.getPlacementsCount(),
                dump.getMigrationTasksCount(), dump.getConfigsCount(), hash.substring(0, 12));
    }

    static String structuralHash(SnapshotEnvelope dump) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(ShadowStateComparator.normalize(dump).toByteArray());
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private void loadCursor(Connection conn) {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT last_hash FROM rt_projection_cursor WHERE id = 1");
             var rs = ps.executeQuery()) {
            if (rs.next()) {
                lastHash = rs.getString(1);
            }
        } catch (SQLException e) {
            LOG.warn("cannot load projection cursor (full re-projection will happen): {}", e.toString());
        }
    }

    private void saveCursor(Connection conn, String hash) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_projection_cursor (id, last_hash, projected_at) VALUES (1, ?, ?) "
                        + "ON CONFLICT (id) DO UPDATE SET last_hash = EXCLUDED.last_hash, "
                        + "projected_at = EXCLUDED.projected_at")) {
            ps.setString(1, hash);
            ps.setLong(2, System.currentTimeMillis());
            ps.executeUpdate();
        }
    }

    /** 遥测列独立小写：资源/心跳秒级新鲜，不触发全量投影。 */
    private void projectTelemetry(SnapshotEnvelope dump) throws SQLException {
        if (dump.getNodesCount() == 0) {
            return;
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "UPDATE rt_node SET cpu_percent = ?, mem_total_bytes = ?, mem_used_bytes = ?, "
                             + "disk_total_bytes = ?, disk_used_bytes = ?, resources_at = ?, heartbeat_at = ? "
                             + "WHERE node_id = ?")) {
            for (NodeInfoV node : dump.getNodesList()) {
                ps.setDouble(1, node.getResources().getCpuPercent());
                ps.setLong(2, node.getResources().getMemTotalBytes());
                ps.setLong(3, node.getResources().getMemUsedBytes());
                ps.setLong(4, node.getResources().getDiskTotalBytes());
                ps.setLong(5, node.getResources().getDiskUsedBytes());
                ps.setLong(6, node.getResources().getUpdatedAtMillis());
                ps.setLong(7, node.getResources().getUpdatedAtMillis());
                ps.setString(8, node.getNodeId());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private void upsertNodes(Connection conn, SnapshotEnvelope dump) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO rt_node (node_id, host, grpc_port, http_port, state, state_epoch,
                                     weight, zone, registered_at,
                                     cpu_percent, mem_total_bytes, mem_used_bytes,
                                     disk_total_bytes, disk_used_bytes, resources_at, heartbeat_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (node_id) DO UPDATE SET
                    host = EXCLUDED.host, grpc_port = EXCLUDED.grpc_port,
                    http_port = EXCLUDED.http_port, state = EXCLUDED.state,
                    state_epoch = EXCLUDED.state_epoch, weight = EXCLUDED.weight,
                    zone = EXCLUDED.zone""")) {
            long now = System.currentTimeMillis();
            for (NodeInfoV node : dump.getNodesList()) {
                ps.setString(1, node.getNodeId());
                ps.setString(2, node.getHost());
                ps.setInt(3, node.getGrpcPort());
                ps.setInt(4, node.getHttpPort());
                ps.setString(5, node.getState());
                ps.setLong(6, node.getStateEpoch());
                ps.setDouble(7, node.getWeight());
                ps.setString(8, node.getZone());
                ps.setLong(9, now);
                ps.setDouble(10, node.getResources().getCpuPercent());
                ps.setLong(11, node.getResources().getMemTotalBytes());
                ps.setLong(12, node.getResources().getMemUsedBytes());
                ps.setLong(13, node.getResources().getDiskTotalBytes());
                ps.setLong(14, node.getResources().getDiskUsedBytes());
                ps.setLong(15, node.getResources().getUpdatedAtMillis());
                ps.setLong(16, node.getResources().getUpdatedAtMillis());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private void replacePlacements(Connection conn, SnapshotEnvelope dump) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("DELETE FROM rt_partition_placement");
        }
        long now = System.currentTimeMillis();
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_partition_placement (capability, partition_id, node_id, role, "
                        + "epoch, lease_until_ms, valid_after_ms, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")) {
            for (PlacementV placement : dump.getPlacementsList()) {
                ps.setString(1, placement.getCapability());
                ps.setInt(2, placement.getPartition());
                ps.setString(3, placement.getNodeId());
                ps.setString(4, placement.getRole());
                ps.setLong(5, placement.getEpoch());
                // raft 模式租约为 leader 本地语义，DB 列仅存档：与 valid_after 对齐
                ps.setLong(6, placement.getValidAfterMs());
                ps.setLong(7, placement.getValidAfterMs());
                ps.setLong(8, now);
                ps.addBatch();
            }
            ps.executeBatch();
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_placement_revision (capability, revision, updated_at) VALUES (?, ?, ?) "
                        + "ON CONFLICT (capability) DO UPDATE SET revision = EXCLUDED.revision, "
                        + "updated_at = EXCLUDED.updated_at")) {
            for (CapabilityRevisionV revision : dump.getPlacementRevisionsList()) {
                ps.setString(1, revision.getCapability());
                ps.setLong(2, revision.getRevision());
                ps.setLong(3, now);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private void upsertCapabilities(Connection conn, SnapshotEnvelope dump) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_capability_state (node_id, capability, desired, actual, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?) ON CONFLICT (node_id, capability) DO UPDATE SET "
                        + "desired = EXCLUDED.desired, actual = EXCLUDED.actual, "
                        + "updated_at = EXCLUDED.updated_at")) {
            for (CapabilityRecordV record : dump.getCapabilitiesList()) {
                ps.setString(1, record.getNodeId());
                ps.setString(2, record.getCapability());
                ps.setString(3, record.getDesired());
                ps.setString(4, record.getActual());
                ps.setLong(5, record.getUpdatedAtMillis());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private void upsertMigrationTasks(Connection conn, SnapshotEnvelope dump) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_migration_task (task_id, capability, partition_id, from_node, to_node, "
                        + "state, checkpoint_offset, items_done, checkpoint_json, created_at, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (task_id) DO UPDATE SET "
                        + "state = EXCLUDED.state, checkpoint_offset = EXCLUDED.checkpoint_offset, "
                        + "items_done = EXCLUDED.items_done, checkpoint_json = EXCLUDED.checkpoint_json, "
                        + "updated_at = EXCLUDED.updated_at")) {
            for (MigrationTaskV task : dump.getMigrationTasksList()) {
                ps.setLong(1, task.getTaskId());
                ps.setString(2, task.getCapability());
                ps.setInt(3, task.getPartition());
                if (task.getFromNode().isEmpty()) {
                    ps.setNull(4, java.sql.Types.VARCHAR);
                } else {
                    ps.setString(4, task.getFromNode());
                }
                ps.setString(5, task.getToNode());
                ps.setString(6, task.getState());
                ps.setLong(7, task.getCheckpointOffset());
                ps.setLong(8, task.getItemsDone());
                if (task.getCheckpointJson().isEmpty()) {
                    ps.setNull(9, java.sql.Types.VARCHAR);
                } else {
                    ps.setString(9, task.getCheckpointJson());
                }
                ps.setLong(10, task.getUpdatedAtMillis());
                ps.setLong(11, task.getUpdatedAtMillis());
                ps.addBatch();
            }
            ps.executeBatch();
        }
        // 显式 task_id 插入后对齐 BIGSERIAL 序列：raft→jdbc 回退时 create 不撞主键
        if (dump.getMigrationTasksCount() > 0) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("SELECT setval(pg_get_serial_sequence('rt_migration_task', 'task_id'), "
                        + "GREATEST((SELECT MAX(task_id) FROM rt_migration_task), 1))");
            }
        }
    }

    private void upsertDecommissions(Connection conn, SnapshotEnvelope dump) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_decommission (node_id, state, force_flag, detail, started_at, "
                        + "updated_at, completed_at) VALUES (?, ?, ?, ?, ?, ?, ?) "
                        + "ON CONFLICT (node_id) DO UPDATE SET state = EXCLUDED.state, "
                        + "force_flag = EXCLUDED.force_flag, detail = EXCLUDED.detail, "
                        + "started_at = EXCLUDED.started_at, updated_at = EXCLUDED.updated_at, "
                        + "completed_at = EXCLUDED.completed_at")) {
            for (DecommissionRecordV record : dump.getDecommissionsList()) {
                ps.setString(1, record.getNodeId());
                ps.setString(2, record.getState());
                ps.setBoolean(3, record.getForce());
                ps.setString(4, record.getDetail().isEmpty() ? null : record.getDetail());
                ps.setLong(5, record.getStartedAtMillis());
                ps.setLong(6, record.getUpdatedAtMillis());
                if (record.hasCompletedAtMillis()) {
                    ps.setLong(7, record.getCompletedAtMillis());
                } else {
                    ps.setNull(7, java.sql.Types.BIGINT);
                }
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private void replaceConfigs(Connection conn, SnapshotEnvelope dump) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_cluster_config (cfg_key, cfg_value, version) VALUES (?, ?, ?) "
                        + "ON CONFLICT (cfg_key) DO UPDATE SET cfg_value = EXCLUDED.cfg_value, "
                        + "version = EXCLUDED.version")) {
            for (ConfigEntryV entry : dump.getConfigsList()) {
                ps.setString(1, entry.getKey());
                ps.setString(2, entry.getValue().isEmpty() ? null : entry.getValue());
                ps.setLong(3, entry.getVersion());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private void replaceSuspicions(Connection conn, SnapshotEnvelope dump) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("DELETE FROM rt_node_suspicion");
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_node_suspicion (suspect_node_id, observer_node_id, phi, updated_at_ms) "
                        + "VALUES (?, ?, ?, ?)")) {
            for (SuspicionVoteV vote : dump.getSuspicionsList()) {
                ps.setString(1, vote.getSuspect());
                ps.setString(2, vote.getObserver());
                ps.setDouble(3, vote.getPhi());
                ps.setLong(4, vote.getUpdatedAtMillis());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private void replaceDegraded(Connection conn, SnapshotEnvelope dump) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("DELETE FROM rt_degraded_partition");
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO rt_degraded_partition (capability, partition_id, node_id, since_ms, reason) "
                        + "VALUES (?, ?, ?, ?, ?)")) {
            for (DegradedPartitionV record : dump.getDegradedList()) {
                ps.setString(1, record.getCapability());
                ps.setInt(2, record.getPartition());
                ps.setString(3, record.getOwner());
                ps.setLong(4, record.getSinceMs());
                ps.setString(5, record.getReason().isEmpty() ? "degraded" : record.getReason());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }
}
