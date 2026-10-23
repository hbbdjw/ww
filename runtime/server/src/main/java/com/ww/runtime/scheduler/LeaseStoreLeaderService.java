package com.ww.runtime.scheduler;

import com.ww.runtime.common.NodeId;

import java.util.Objects;

/**
 * {@link LeaderService} 的租约实现：包装既有 {@link LeaseStore}
 * （PG 单行租约 CAS + leader_epoch fencing），保持 jdbc/memory 模式行为不变，
 * 也是 raft 模式的一键回退路径。
 */
public final class LeaseStoreLeaderService implements LeaderService {

    private final LeaseStore leaseStore;
    private final NodeId self;
    private final long ttlMillis;

    public LeaseStoreLeaderService(LeaseStore leaseStore, NodeId self, long ttlMillis) {
        this.leaseStore = Objects.requireNonNull(leaseStore, "leaseStore");
        this.self = Objects.requireNonNull(self, "self");
        this.ttlMillis = ttlMillis;
    }

    @Override
    public long acquireLeadership() {
        return leaseStore.acquireOrRenewWithEpoch(self.value(), ttlMillis);
    }

    @Override
    public boolean isLeaderAt(long epoch) {
        return leaseStore.isCurrent(self.value(), epoch);
    }

    @Override
    public boolean isSelfLeader() {
        return leaseStore.currentOwner().filter(owner -> owner.equals(self.value())).isPresent();
    }

    @Override
    public String currentLeader() {
        return leaseStore.currentOwner().orElse(null);
    }
}
