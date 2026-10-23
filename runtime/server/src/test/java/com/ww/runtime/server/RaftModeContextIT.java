package com.ww.runtime.server;

import com.ww.runtime.common.NodeId;
import com.ww.runtime.consensus.RaftNodeBootstrap;
import com.ww.runtime.placement.PlacementStore;
import com.ww.runtime.scheduler.LeaderService;
import com.ww.runtime.scheduler.ReconcileLoop;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.Comparator;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * T3.4 门禁：runtime.store=raft 全链路上下文验证（Testcontainers PG + 1-voter 内嵌 Raft）。
 *
 * <p>覆盖：Raft 节点随 bean 初始化启动（早于 Bootstrapper）→ 节点注册走共识 →
 * RaftLeaderService 领导 ReconcileLoop → MOCK 能力放置引导（64 分区）→
 * PgProjector 把状态机投影回 rt_node / rt_partition_placement（PG 只读索引）。</p>
 */
@Testcontainers
@SpringBootTest(properties = {
        "runtime.store=raft",
        "runtime.node.id=node-it",
        "runtime.node.grpc-port=0",
        "server.port=0",
        "runtime.raft.state-dir=./target/it-raft-data",
        "runtime.capabilities.mock-desired=true",
        "runtime.capabilities.cache-desired=false",
        "runtime.capabilities.storage-desired=false",
        "runtime.heartbeat-interval-ms=200",
        "runtime.scheduler.reconcile-interval-ms=300",
        "runtime.partition-count=64",
        "runtime.projection.interval-ms=1000",
        "runtime.log.enabled=false",
})
class RaftModeContextIT {

    @Container
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("rt")
                    .withUsername("rt")
                    .withPassword("rt");

    private static final int RAFT_PORT = freePort();

    static {
        // 每次运行前清空 raft 数据目录：FORMAT 全新启动，避免上次运行的日志/快照残留
        deleteRecursively(Path.of("./target/it-raft-data"));
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("runtime.raft.voters", () -> "node-it@127.0.0.1:" + RAFT_PORT);
    }

    @Autowired
    private RaftNodeBootstrap raftNode;
    @Autowired
    private LeaderService leaderService;
    @Autowired
    private ReconcileLoop reconcileLoop;
    @Autowired
    private PlacementStore placementStore;
    @Autowired
    private DataSource dataSource;

    @Test
    void raftModeBootstrapsConsensusPlacementAndProjection() throws Exception {
        // 1-voter：本节点必须迅速成为可服务 leader
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(raftNode::isLeaderReady);
        assertThat(leaderService.acquireLeadership()).isGreaterThanOrEqualTo(0L);
        assertThat(leaderService.currentLeader()).isEqualTo("node-it");

        // 调谐以 Raft leader 身份运转：MOCK 能力 64 分区放置引导完成（读状态机本地副本）
        Awaitility.await().atMost(Duration.ofSeconds(60))
                .until(() -> placementStore.primaries("MOCK").size() == 64);
        assertThat(reconcileLoop.isLeader()).isTrue();

        // 节点注册走了共识：状态机内可见 node-it ACTIVE
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> raftNode.stateMachine()
                .nodes().get(NodeId.of("node-it"))
                .map(info -> info.state() == com.ww.runtime.common.NodeState.ACTIVE)
                .orElse(false));

        // PgProjector 把状态机投影回 PG：rt_node 与 rt_partition_placement 可读回
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(this::projectedPlacementCount,
                org.hamcrest.Matchers.greaterThanOrEqualTo(64));
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT state, state_epoch FROM rt_node WHERE node_id = 'node-it'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("state")).isEqualTo("ACTIVE");
        }
        // 投影游标已落盘
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT last_hash FROM rt_projection_cursor WHERE id = 1")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("last_hash")).hasSize(64);
        }
    }

    private int projectedPlacementCount() throws Exception {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT COUNT(*) FROM rt_partition_placement WHERE capability = 'MOCK'")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void deleteRecursively(Path root) {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                    // 尽力清理
                }
            });
        } catch (IOException e) {
            throw new IllegalStateException("cannot clean " + root, e);
        }
    }
}
