package com.ww.runtime.consensus;

import org.apache.ratis.protocol.RaftPeer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Raft 运行时配置（零 Spring，由宿主翻译注入）。
 *
 * @param enabled   是否启用共识层（false 时节点为纯客户端/不启动 server）
 * @param selfId    本节点 ID（与 RUNTIME_NODE_ID 一致）
 * @param voters    voter 列表，格式 {@code nodeId@host:port}（单元素即 1-voter 退化模式）
 * @param stateDir  Raft 数据根目录（日志/状态机/快照，须独立于应用数据且禁止磁盘快照回滚）
 * @param groupUuid Raft 组 UUID（全集群一致的固定常量）
 */
public record RaftRuntimeConfig(boolean enabled,
                                String selfId,
                                List<String> voters,
                                Path stateDir,
                                UUID groupUuid) {

    /** voter 条目解析结果。 */
    public record Voter(String nodeId, String address) {
    }

    public RaftRuntimeConfig {
        if (selfId == null || selfId.isBlank()) {
            throw new IllegalArgumentException("raft selfId must not be null or blank");
        }
        if (voters == null || voters.isEmpty()) {
            throw new IllegalArgumentException("raft voters must not be empty");
        }
        voters = List.copyOf(voters);
        if (java.util.Objects.isNull(groupUuid)) {
            throw new IllegalArgumentException("raft groupUuid must not be null");
        }
        if (java.util.Objects.isNull(stateDir)) {
            throw new IllegalArgumentException("raft stateDir must not be null");
        }
    }

    /** 解析全部 voter 条目（保持配置顺序）。 */
    public List<Voter> parsedVoters() {
        List<Voter> out = new ArrayList<>(voters.size());
        for (String entry : voters) {
            out.add(parseVoter(entry));
        }
        return out;
    }

    /** 本节点的 voter 条目（enabled 时 selfId 必须在 voter 列表内）。 */
    public Voter self() {
        for (String entry : voters) {
            Voter voter = parseVoter(entry);
            if (voter.nodeId().equals(selfId)) {
                return voter;
            }
        }
        throw new IllegalStateException(
                "raft selfId " + selfId + " not found in voters " + voters);
    }

    public List<RaftPeer> peers() {
        List<RaftPeer> peers = new ArrayList<>(voters.size());
        for (Voter voter : parsedVoters()) {
            peers.add(RaftPeer.newBuilder()
                    .setId(voter.nodeId())
                    .setAddress(voter.address())
                    .build());
        }
        return List.copyOf(peers);
    }

    private static Voter parseVoter(String entry) {
        int at = entry.indexOf('@');
        if (at <= 0 || at == entry.length() - 1) {
            throw new IllegalArgumentException(
                    "invalid raft voter entry (expected nodeId@host:port): " + entry);
        }
        return new Voter(entry.substring(0, at), entry.substring(at + 1));
    }

    /** 校验并准备数据目录（enabled 时必须可写）。 */
    public void ensureStateDir() {
        try {
            Files.createDirectories(stateDir);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("cannot create raft state dir: " + stateDir, e);
        }
    }
}
