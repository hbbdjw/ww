package com.ww.runtime.consensus;

import com.ww.runtime.scheduler.LeaderService;

/**
 * {@link LeaderService} 的 Raft 实现：领导权 = 本地 Division 的 isLeaderReady，
 * epoch = Raft term（换届必变、单调递增，天然满足 fencing 契约）。
 *
 * <p>与租约实现的差异：无需续约动作（Raft 心跳由协议维持），acquireLeadership
 * 退化为只读判定；查询失败一律 fail-closed（-1 / false）。</p>
 */
public final class RaftLeaderService implements LeaderService {

    private final RaftNodeBootstrap raftNode;

    public RaftLeaderService(RaftNodeBootstrap raftNode) {
        this.raftNode = raftNode;
    }

    @Override
    public long acquireLeadership() {
        try {
            return raftNode.isLeaderReady() ? raftNode.currentTerm() : -1L;
        } catch (RuntimeException e) {
            return -1L; // 节点已关闭/查询失败：fail-closed（契约要求不抛异常）
        }
    }

    @Override
    public boolean isLeaderAt(long epoch) {
        // 两次读取之间可能换届：term 不等即判失败，保守方向安全
        try {
            return raftNode.isLeaderReady() && raftNode.currentTerm() == epoch;
        } catch (RuntimeException e) {
            return false;
        }
    }

    @Override
    public boolean isSelfLeader() {
        try {
            return raftNode.isLeaderReady();
        } catch (RuntimeException e) {
            return false;
        }
    }

    @Override
    public String currentLeader() {
        return isSelfLeader() ? raftNode.config().selfId() : null;
    }
}
