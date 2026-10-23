package com.ww.runtime.server.projection;

import com.ww.runtime.capability.CapabilitySchema;
import com.ww.runtime.capability.CapabilityStateStore.CapabilityRecord;
import com.ww.runtime.capability.JdbcCapabilityStateStore;
import com.ww.runtime.cluster.ClusterSchema;
import com.ww.runtime.cluster.JdbcClusterConfigStore;
import com.ww.runtime.cluster.JdbcNodeRegistry;
import com.ww.runtime.cluster.JdbcNodeSuspicionStore;
import com.ww.runtime.cluster.decommission.DecommissionRecord;
import com.ww.runtime.cluster.decommission.DecommissionState;
import com.ww.runtime.cluster.decommission.JdbcDecommissionStore;
import com.ww.runtime.common.CapabilityState;
import com.ww.runtime.common.CapabilityType;
import com.ww.runtime.common.MigrationTaskState;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.PlacementRole;
import com.ww.runtime.common.ResourceSnapshot;
import com.ww.runtime.common.SystemClock;
import com.ww.runtime.consensus.ControlPlaneStateMachine;
import com.ww.runtime.migration.JdbcMigrationTaskStore;
import com.ww.runtime.migration.MigrationSchema;
import com.ww.runtime.migration.MigrationTask;
import com.ww.runtime.placement.DegradedPartition;
import com.ww.runtime.placement.JdbcDegradedPartitionStore;
import com.ww.runtime.placement.JdbcPlacementStore;
import com.ww.runtime.placement.Placement;
import com.ww.runtime.placement.PlacementSchema;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * PgProjector 真实 PG 集成验证（failsafe）：状态机 dump → rt_* 表投影 →
 * Jdbc*Store 读回一致；结构哈希门控、遥测独立小写、迁移序列 setval 回退安全。
 */
@Testcontainers
class PgProjectorIT {

    @Container
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("rt")
                    .withUsername("rt")
                    .withPassword("rt");

    private static DataSource dataSource;

    @BeforeAll
    static void bootstrapSchema() {
        dataSource = new DriverManagerDataSource(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        ClusterSchema.bootstrap(dataSource);
        CapabilitySchema.bootstrap(dataSource);
        PlacementSchema.bootstrap(dataSource);
        MigrationSchema.bootstrap(dataSource);
        com.ww.runtime.placement.DegradedPartitionSchema.bootstrap(dataSource);
    }

    /** 直接向状态机内部 store 灌入一份有代表性的全量状态。 */
    private static ControlPlaneStateMachine populatedStateMachine() {
        ControlPlaneStateMachine sm = new ControlPlaneStateMachine();
        sm.nodes().restore(NodeInfo.of(NodeId.of("n1"), "10.0.0.1", 9101, 8091,
                NodeState.ACTIVE, 2L, 1.0, ResourceSnapshot.of(11, 100, 20, 1000, 300, 5_000L), "z1"));
        sm.nodes().restore(NodeInfo.of(NodeId.of("n2"), "10.0.0.2", 9102, 8092,
                NodeState.JOINING, 0L, 1.5, ResourceSnapshot.of(22, 100, 40, 1000, 500, 5_000L), "z2"));
        sm.placements().replaceAll("STORAGE", List.of(
                new Placement(0, NodeId.of("n1"), PlacementRole.PRIMARY, 3L, 1_000L),
                new Placement(0, NodeId.of("n2"), PlacementRole.REPLICA, 3L),
                new Placement(1, NodeId.of("n2"), PlacementRole.PRIMARY, 1L)));
        sm.placements().restoreRevision("STORAGE", 7L);
        sm.capabilities().restoreRecord(new CapabilityRecord(NodeId.of("n1"), CapabilityType.STORAGE,
                CapabilityState.ACTIVE, CapabilityState.ACTIVE, 6_000L));
        sm.migrations().restoreTask(new MigrationTask(4L, "STORAGE", 9, NodeId.of("n1"), NodeId.of("n2"),
                MigrationTaskState.COPYING, 128L, 42L, "{\"cursor\":\"k9\"}", 7_000L));
        sm.migrations().restoreIdSeq(5L);
        sm.decommissions().upsert(new DecommissionRecord(NodeId.of("n2"), DecommissionState.DRAINING,
                true, "scale-in", 4_000L, 7_500L, null));
        sm.configs().restoreEntry("monitor.config", "{\"interval\":5}", 3L);
        // 怀疑票时间戳须用真实墙钟：JdbcNodeSuspicionStore 的 TTL 截断走 DB NOW()
        sm.suspicions().restoreVote(new com.ww.runtime.cluster.InMemoryNodeSuspicionStore.VoteView(
                NodeId.of("n2"), NodeId.of("n1"), 4.5, System.currentTimeMillis()));
        sm.degraded().restore(new DegradedPartition("STORAGE", 5, NodeId.of("n1"), 8_500L, "no-replica"));
        return sm;
    }

    @Test
    void projectionRoundTripsThroughJdbcStores() throws Exception {
        ControlPlaneStateMachine sm = populatedStateMachine();
        try (PgProjector projector = new PgProjector(dataSource, sm, 60_000L, () -> true)) {
            projector.start();
            projector.projectOnce();

            JdbcNodeRegistry nodes = new JdbcNodeRegistry(dataSource);
            List<NodeInfo> all = nodes.listAll();
            assertThat(all).hasSize(2);
            NodeInfo n1 = nodes.get(NodeId.of("n1")).orElseThrow();
            assertThat(n1.state()).isEqualTo(NodeState.ACTIVE);
            assertThat(n1.stateEpoch()).isEqualTo(2L);
            assertThat(n1.zone()).isEqualTo("z1");
            assertThat(n1.resources().cpuPercent()).isEqualTo(11.0);

            JdbcPlacementStore placements = new JdbcPlacementStore(dataSource);
            assertThat(placements.list("STORAGE")).hasSize(3);
            assertThat(placements.primaries("STORAGE"))
                    .containsEntry(0, NodeId.of("n1"))
                    .containsEntry(1, NodeId.of("n2"));
            assertThat(placements.get("STORAGE", 0).orElseThrow().epoch()).isEqualTo(3L);
            assertThat(placements.get("STORAGE", 0).orElseThrow().validAfterMs()).isEqualTo(1_000L);
            assertThat(placements.revision("STORAGE")).isEqualTo(7L);

            JdbcCapabilityStateStore capabilities = new JdbcCapabilityStateStore(dataSource, SystemClock.instance());
            CapabilityRecord record = capabilities.get(NodeId.of("n1"), CapabilityType.STORAGE).orElseThrow();
            assertThat(record.desired()).isEqualTo(CapabilityState.ACTIVE);
            assertThat(record.actual()).isEqualTo(CapabilityState.ACTIVE);

            JdbcMigrationTaskStore tasks = new JdbcMigrationTaskStore(dataSource, SystemClock.instance());
            MigrationTask task = tasks.get(4L).orElseThrow();
            assertThat(task.state()).isEqualTo(MigrationTaskState.COPYING);
            assertThat(task.checkpointOffset()).isEqualTo(128L);
            assertThat(task.checkpointJson()).isEqualTo("{\"cursor\":\"k9\"}");

            // setval 对齐后，JDBC 侧 create（回退路径）拿到的是下一个 id，不撞投影主键
            long nextId = tasks.create("STORAGE", 10, NodeId.of("n1"), NodeId.of("n2"));
            assertThat(nextId).isEqualTo(5L);

            JdbcDecommissionStore decommissions = new JdbcDecommissionStore(dataSource, SystemClock.instance());
            DecommissionRecord decommission = decommissions.get(NodeId.of("n2")).orElseThrow();
            assertThat(decommission.state()).isEqualTo(DecommissionState.DRAINING);
            assertThat(decommission.force()).isTrue();

            JdbcClusterConfigStore configs = new JdbcClusterConfigStore(dataSource);
            assertThat(configs.get("monitor.config").orElseThrow().value()).isEqualTo("{\"interval\":5}");
            assertThat(configs.versionOf("monitor.config")).isEqualTo(3L);

            JdbcNodeSuspicionStore suspicions = new JdbcNodeSuspicionStore(dataSource, SystemClock.instance());
            assertThat(suspicions.freshVoteCount(NodeId.of("n2"), System.currentTimeMillis(), 60_000L))
                    .isEqualTo(1);

            JdbcDegradedPartitionStore degraded = new JdbcDegradedPartitionStore(dataSource);
            assertThat(degraded.listAll()).hasSize(1);
            assertThat(degraded.isDegraded("STORAGE", 5)).isTrue();
        }
    }

    @Test
    void structuralHashGatesFullProjectionButTelemetryAlwaysFlows() throws Exception {
        ControlPlaneStateMachine sm = populatedStateMachine();
        try (PgProjector projector = new PgProjector(dataSource, sm, 60_000L, () -> true)) {
            projector.start();
            projector.projectOnce();

            // 仅遥测变化（资源快照）：结构哈希不变，但 rt_node 资源列必须刷新
            sm.nodes().heartbeat(NodeId.of("n1"), ResourceSnapshot.of(77, 100, 20, 1000, 300, 9_000L));
            projector.projectOnce();
            try (Connection conn = dataSource.getConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(
                         "SELECT cpu_percent, heartbeat_at FROM rt_node WHERE node_id = 'n1'")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getDouble("cpu_percent")).isEqualTo(77.0);
                assertThat(rs.getLong("heartbeat_at")).isEqualTo(9_000L);
            }

            // 结构变化（状态跃迁）：全量投影生效
            sm.nodes().markState(NodeId.of("n2"), NodeState.ACTIVE);
            projector.projectOnce();
            JdbcNodeRegistry nodes = new JdbcNodeRegistry(dataSource);
            assertThat(nodes.get(NodeId.of("n2")).orElseThrow().state()).isEqualTo(NodeState.ACTIVE);
        }
    }

    @Test
    void inactiveLeaderSkipsProjection() throws Exception {
        ControlPlaneStateMachine sm = populatedStateMachine();
        try (PgProjector projector = new PgProjector(dataSource, sm, 60_000L, () -> false)) {
            projector.start();
            projector.projectOnce(); // activeLeader=false → no-op，不抛异常
        }
    }
}
