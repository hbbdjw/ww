package com.ww.runtime.consensus;

import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.TimeDuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Raft 节点引导：内嵌 RaftServer（voter）+ 共享 RaftClient。
 *
 * <p>生命周期由宿主（server 模块）编排：start 须早于节点注册/调谐，
 * stop 逆序。数据目录布局 {@code <stateDir>/{current,sm}}（Ratis 约定），
 * 禁止用旧磁盘快照回滚（Raft 日志分叉）；重置节点 = 清空 stateDir 重新加入。</p>
 */
public final class RaftNodeBootstrap implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RaftNodeBootstrap.class);

    /** 传输级重试：固定 250ms × 最多 40 次（约 10s，覆盖一轮选举窗口）。 */
    private static final int RETRY_MAX = 40;
    private static final TimeDuration RETRY_SLEEP = TimeDuration.valueOf(250, TimeUnit.MILLISECONDS);

    private final RaftRuntimeConfig config;
    private final ControlPlaneStateMachine stateMachine;
    private RaftGroup group;
    private RaftServer server;
    private RaftClient client;
    private RaftCommandGateway gateway;

    public RaftNodeBootstrap(RaftRuntimeConfig config) {
        this(config, new ControlPlaneStateMachine());
    }

    public RaftNodeBootstrap(RaftRuntimeConfig config, ControlPlaneStateMachine stateMachine) {
        this.config = Objects.requireNonNull(config, "config");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
    }

    public void start() throws IOException {
        if (!config.enabled()) {
            throw new IllegalStateException("RaftNodeBootstrap.start called while raft disabled");
        }
        config.ensureStateDir();
        RaftProperties properties = new RaftProperties();
        RaftConfigKeys.Rpc.setType(properties, SupportedRpcType.GRPC);
        RaftRuntimeConfig.Voter self = config.self();
        int colon = self.address().lastIndexOf(':');
        if (colon <= 0 || colon == self.address().length() - 1) {
            throw new IllegalStateException("invalid raft self address: " + self.address());
        }
        GrpcConfigKeys.Server.setHost(properties, self.address().substring(0, colon));
        GrpcConfigKeys.Server.setPort(properties, Integer.parseInt(self.address().substring(colon + 1)));
        RaftServerConfigKeys.setStorageDir(properties, List.of(config.stateDir().toFile()));

        group = RaftGroup.valueOf(RaftGroupId.valueOf(config.groupUuid()), config.peers());
        server = RaftServer.newBuilder()
                .setServerId(RaftPeerId.valueOf(self.nodeId()))
                .setGroup(group)
                .setStateMachine(stateMachine)
                .setProperties(properties)
                .setOption(isFreshStateDir()
                        ? org.apache.ratis.server.storage.RaftStorage.StartupOption.FORMAT
                        : org.apache.ratis.server.storage.RaftStorage.StartupOption.RECOVER)
                .build();
        server.start();
        LOG.info("raft server started: id={} group={} voters={} dir={}",
                self.nodeId(), config.groupUuid(), config.voters(), config.stateDir());

        client = RaftClient.newBuilder()
                .setProperties(properties)
                .setRaftGroup(group)
                .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(RETRY_MAX, RETRY_SLEEP))
                .build();
        gateway = new RaftCommandGateway(client);
    }

    @Override
    public void close() {
        if (client != null) {
            try {
                client.close();
            } catch (IOException e) {
                LOG.warn("raft client close failed", e);
            }
            client = null;
            gateway = null;
        }
        if (server != null) {
            try {
                server.close();
            } catch (IOException e) {
                LOG.warn("raft server close failed", e);
            }
            server = null;
        }
        LOG.info("raft node stopped: id={}", config.selfId());
    }

    public RaftCommandGateway gateway() {
        requireStarted();
        return gateway;
    }

    public ControlPlaneStateMachine stateMachine() {
        return stateMachine;
    }

    public RaftRuntimeConfig config() {
        return config;
    }

    /** 本节点是否为可服务的 leader（leader 且状态机已追上提交点）。 */
    public boolean isLeaderReady() {
        requireStarted();
        try {
            return server.getDivision(group.getGroupId()).getInfo().isLeaderReady();
        } catch (IOException e) {
            return false; // fail-closed：查不到 division 即视为非 leader
        }
    }

    /** 当前任期：ReconcileLoop 的 leader_epoch 语义由它承载（term 变更即 fencing 失效）。 */
    public long currentTerm() {
        requireStarted();
        try {
            return server.getDivision(group.getGroupId()).getInfo().getCurrentTerm();
        } catch (IOException e) {
            return -1L; // fail-closed
        }
    }

    private void requireStarted() {
        if (server == null || client == null) {
            throw new IllegalStateException("raft node not started");
        }
    }

    /** 首次启动（目录为空）FORMAT，重启（已有 Raft 数据）RECOVER。 */
    private boolean isFreshStateDir() {
        try (java.util.stream.Stream<java.nio.file.Path> entries =
                     java.nio.file.Files.list(config.stateDir())) {
            return entries.findAny().isEmpty();
        } catch (IOException e) {
            throw new IllegalStateException("cannot inspect raft state dir: " + config.stateDir(), e);
        }
    }
}
