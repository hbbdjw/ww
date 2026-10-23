package com.ww.runtime.scheduler;

import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.TestClock;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** 租约版 LeaderService 语义：epoch 单调、失权 fail-closed、接管换代。 */
class LeaseStoreLeaderServiceTest {

    private static final long TTL = 10_000L;

    @Test
    void acquireRenewAndFencing() {
        TestClock clock = new TestClock(1_000L);
        InMemoryLeaseStore store = new InMemoryLeaseStore(clock);
        LeaseStoreLeaderService self = new LeaseStoreLeaderService(store, NodeId.of("n1"), TTL);
        LeaseStoreLeaderService other = new LeaseStoreLeaderService(store, NodeId.of("n2"), TTL);

        long epoch = self.acquireLeadership();
        assertThat(epoch).isGreaterThanOrEqualTo(0L);
        assertThat(self.isLeaderAt(epoch)).isTrue();
        assertThat(self.isSelfLeader()).isTrue();
        assertThat(self.currentLeader()).isEqualTo("n1");
        assertThat(other.acquireLeadership()).isEqualTo(-1L);
        assertThat(other.isSelfLeader()).isFalse();

        // 续约不改 epoch
        assertThat(self.acquireLeadership()).isEqualTo(epoch);

        // TTL 过期后他节点接管：epoch 换代，旧 epoch 复核必然失效
        clock.advance(TTL + 1);
        long newEpoch = other.acquireLeadership();
        assertThat(newEpoch).isGreaterThan(epoch);
        assertThat(self.isLeaderAt(epoch)).isFalse();
        assertThat(other.isLeaderAt(newEpoch)).isTrue();
        assertThat(self.currentLeader()).isEqualTo("n2");
    }
}
