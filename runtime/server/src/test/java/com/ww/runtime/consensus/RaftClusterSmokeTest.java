package com.ww.runtime.consensus;

import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.PlacementRole;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.MarkNodeStateCmd;
import com.ww.runtime.proto.consensus.NodeInfoV;
import com.ww.runtime.proto.consensus.PlacementV;
import com.ww.runtime.proto.consensus.RegisterNodeCmd;
import com.ww.runtime.proto.consensus.ReplaceAllPlacementsCmd;
import com.ww.runtime.proto.consensus.ResultEnvelope;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * S1 门禁：单 JVM 起 3 个真实 RaftServer（gRPC，127.0.0.1 随机端口），
 * 验证选主、命令提交、三副本状态一致、杀主后重选与恢复 rejoins。
 */
class RaftClusterSmokeTest {

    @TempDir
    Path tempDir;

    private final List<RaftNodeBootstrap> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (RaftNodeBootstrap node : nodes) {
            node.close();
        }
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void threeNodeClusterElectsCommitsAndSurvivesLeaderKill() throws Exception {
        UUID groupUuid = UUID.fromString("6a5c1f6e-9c3a-4a4e-9f6c-2b8d1e0f0a01");
        List<String> voters = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            voters.add("n" + i + "@127.0.0.1:" + freePort());
        }
        for (int i = 0; i < 3; i++) {
            RaftRuntimeConfig config = new RaftRuntimeConfig(true, "n" + (i + 1), voters,
                    tempDir.resolve("raft-n" + (i + 1)), groupUuid);
            RaftNodeBootstrap node = new RaftNodeBootstrap(config);
            node.start();
            nodes.add(node);
        }

        // 1. 选出 leader
        RaftNodeBootstrap leader = awaitLeader();

        // 1.5 LeaderService 语义：leader 取得 term≥0 且 isLeaderAt 成立，follower 一律 -1
        RaftLeaderService leaderService = new RaftLeaderService(leader);
        long term = leaderService.acquireLeadership();
        assertThat(term).isGreaterThanOrEqualTo(0L);
        assertThat(leaderService.isLeaderAt(term)).isTrue();
        assertThat(leaderService.isSelfLeader()).isTrue();
        assertThat(leaderService.currentLeader()).isEqualTo(leader.config().selfId());
        for (RaftNodeBootstrap other : nodes) {
            if (other != leader) {
                assertThat(new RaftLeaderService(other).acquireLeadership()).isEqualTo(-1L);
            }
        }

        // 2. 经任意节点的 gateway 提交命令（client 自动路由 leader；从 n3 提交验证路由）
        RaftNodeBootstrap submitter = nodes.get(2);
        ResultEnvelope registered = submitter.gateway().send(CommandEnvelope.newBuilder()
                .setRegisterNode(RegisterNodeCmd.newBuilder()
                        .setInfo(NodeInfoV.newBuilder()
                                .setNodeId("node-a").setHost("10.0.0.9").setGrpcPort(9199)
                                .setHttpPort(8099).setState(NodeState.JOINING.name())
                                .setStateEpoch(0).setWeight(1.0).setZone("z1"))
                        .setProposeTimeMillis(System.currentTimeMillis()))
                .build());
        assertThat(registered.getOk()).isTrue();

        ResultEnvelope activated = submitter.gateway().send(CommandEnvelope.newBuilder()
                .setMarkNodeState(MarkNodeStateCmd.newBuilder()
                        .setNodeId("node-a").setNewState(NodeState.ACTIVE.name())
                        .setProposeTimeMillis(System.currentTimeMillis()))
                .build());
        assertThat(activated.getOk()).isTrue();
        assertThat(activated.getNumericResult()).isEqualTo(1L);

        // 3. 三副本 apply 后状态哈希一致（轮询等待 follower 追平）
        awaitTrue(() -> {
            String hash = nodes.get(0).stateMachine().stateHash();
            return nodes.stream().allMatch(n -> n.stateMachine().stateHash().equals(hash))
                    && nodes.get(0).stateMachine().nodes().listAll().size() == 1;
        }, "3 replicas converge to identical state hash");

        // 4. 杀 leader，剩余两节点重选
        leader.close();
        nodes.remove(leader);
        RaftNodeBootstrap newLeader = awaitLeader();
        assertThat(newLeader).isNotSameAs(leader);

        // 4.5 换届后 term 严格递增：旧 epoch 的 isLeaderAt 必然失效（fencing 契约）
        RaftLeaderService newLeaderService = new RaftLeaderService(newLeader);
        long newTerm = newLeaderService.acquireLeadership();
        assertThat(newTerm).isGreaterThan(term);
        assertThat(newLeaderService.isLeaderAt(term)).isFalse();
        assertThat(newLeaderService.isLeaderAt(newTerm)).isTrue();

        // 5. 新 leader 上继续提交（放置写入 + CAS cutover 成功路径）
        ResultEnvelope placed = newLeader.gateway().send(CommandEnvelope.newBuilder()
                .setReplaceAllPlacements(ReplaceAllPlacementsCmd.newBuilder()
                        .setCapability("storage").setProposeTimeMillis(System.currentTimeMillis())
                        .addPlacements(PlacementV.newBuilder().setCapability("storage")
                                .setPartition(0).setNodeId("node-a")
                                .setRole(PlacementRole.PRIMARY.name()).setEpoch(0)))
                .build());
        assertThat(placed.getOk()).isTrue();
        awaitTrue(() -> nodes.stream().allMatch(n ->
                        n.stateMachine().placements().primaries("storage").size() == 1),
                "placement visible on both survivors");

        // 6. 被杀节点以原数据目录重启：追日志/装快照后哈希重新收敛
        RaftRuntimeConfig killedConfig = new RaftRuntimeConfig(true, leaderIdOf(leader),
                voters, tempDir.resolve("raft-" + leaderIdOf(leader)), groupUuid);
        RaftNodeBootstrap rejoined = new RaftNodeBootstrap(killedConfig);
        rejoined.start();
        nodes.add(rejoined);
        awaitTrue(() -> {
            String hash = nodes.get(0).stateMachine().stateHash();
            return nodes.stream().allMatch(n -> n.stateMachine().stateHash().equals(hash));
        }, "rejoined node converges to same state hash");
    }

    private String leaderIdOf(RaftNodeBootstrap node) {
        return node.config().selfId();
    }

    private RaftNodeBootstrap awaitLeader() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            for (RaftNodeBootstrap node : nodes) {
                if (node.isLeaderReady()) {
                    return node;
                }
            }
            sleep(200);
        }
        throw new AssertionError("no leader elected within 60s");
    }

    private static void awaitTrue(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(200);
        }
        throw new AssertionError("condition not met within 60s: " + description);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
