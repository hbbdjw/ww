package com.ww.runtime.server.store;

import com.ww.runtime.cluster.InMemoryNodeRegistry;
import com.ww.runtime.cluster.NodeRegistry;
import com.ww.runtime.common.IllegalStateTransitionException;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.PlacementRole;
import com.ww.runtime.common.ResourceSnapshot;
import com.ww.runtime.placement.InMemoryPlacementStore;
import com.ww.runtime.placement.Placement;
import com.ww.runtime.placement.PlacementStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 影子双写代理行为：主写同步权威、影子异步重放、异常不提交影子、
 * boolean CAS 结果比对计数、读方法不进影子。
 */
class ShadowStoresTest {

    private ShadowExecutor executor;
    private InMemoryNodeRegistry primaryRegistry;
    private InMemoryNodeRegistry shadowRegistry;
    private NodeRegistry wrapped;

    @BeforeEach
    void setUp() {
        executor = new ShadowExecutor(1000);
        primaryRegistry = new InMemoryNodeRegistry();
        shadowRegistry = new InMemoryNodeRegistry();
        wrapped = ShadowStores.wrap(NodeRegistry.class, primaryRegistry, shadowRegistry, executor);
    }

    @AfterEach
    void tearDown() {
        executor.close();
    }

    private static NodeInfo node(String id) {
        return NodeInfo.of(NodeId.of(id), "10.0.0.1", 9100, 8090, NodeState.JOINING, 0L, 1.0,
                ResourceSnapshot.of(1, 4, 1, 8, 2, 1L), "z1");
    }

    private static void awaitIdle(ShadowExecutor executor) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            Long pending = executor.counters().get("queueSize");
            long submitted = executor.counters().get("submitted");
            long done = executor.counters().get("applied") + executor.counters().get("errored")
                    + executor.counters().get("discarded");
            if (pending == 0L && done >= submitted) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("shadow executor not idle within 5s");
    }

    @Test
    void writeGoesToPrimarySyncAndShadowAsync() throws Exception {
        wrapped.register(node("n1"));
        // 主侧同步立即可见
        assertThat(primaryRegistry.get(NodeId.of("n1"))).isPresent();
        awaitIdle(executor);
        // 影子侧异步重放完成
        assertThat(shadowRegistry.get(NodeId.of("n1"))).isPresent();
        assertThat(executor.counters()).containsEntry("submitted", 1L).containsEntry("applied", 1L);
    }

    @Test
    void primaryFailurePropagatesAndShadowNotSubmitted() throws Exception {
        wrapped.register(node("n1"));
        wrapped.markState(NodeId.of("n1"), NodeState.ACTIVE);
        awaitIdle(executor);
        // ACTIVE→JOINING 非法：主侧抛原异常，影子不提交
        assertThatThrownBy(() -> wrapped.markState(NodeId.of("n1"), NodeState.JOINING))
                .isInstanceOf(IllegalStateTransitionException.class);
        awaitIdle(executor);
        assertThat(shadowRegistry.get(NodeId.of("n1")).orElseThrow().state())
                .isEqualTo(NodeState.ACTIVE);
    }

    @Test
    void readsAreNotShadowed() throws Exception {
        wrapped.register(node("n1"));
        awaitIdle(executor);
        long submittedBefore = executor.counters().get("submitted");
        List<NodeInfo> alive = wrapped.listAlive();
        assertThat(alive).hasSize(1);
        assertThat(executor.counters()).containsEntry("submitted", submittedBefore);
    }

    @Test
    void heartbeatIsNotShadowedByDesign() throws Exception {
        wrapped.register(node("n1"));
        awaitIdle(executor);
        long submittedBefore = executor.counters().get("submitted");
        wrapped.heartbeat(NodeId.of("n1"), ResourceSnapshot.of(2, 4, 2, 8, 3, 2L));
        assertThat(executor.counters()).containsEntry("submitted", submittedBefore);
    }

    @Test
    void casResultMismatchIsCounted() throws Exception {
        InMemoryPlacementStore primary = new InMemoryPlacementStore();
        InMemoryPlacementStore shadow = new InMemoryPlacementStore();
        PlacementStore wrappedStore = ShadowStores.wrap(
                PlacementStore.class, primary, shadow, executor);
        // 主侧有放置、影子侧空：同参 cutover 主 true 影子 false → mismatch 计数
        primary.replaceAll("storage", List.of(
                new Placement(0, NodeId.of("n1"), PlacementRole.PRIMARY, 0)));
        assertThat(wrappedStore.cutover("storage", 0, NodeId.of("n2"), 0L)).isTrue();
        awaitIdle(executor);
        assertThat(executor.counters().get("mismatched")).isEqualTo(1L);
    }
}
