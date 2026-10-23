package com.ww.runtime.cluster;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** InMemoryClusterConfigStore 乐观锁语义单测（与 JDBC 实现同契约）。 */
class InMemoryClusterConfigStoreTest {

    @Test
    void createWithExpectedZeroThenVersionedUpdates() {
        InMemoryClusterConfigStore store = new InMemoryClusterConfigStore();
        assertThat(store.versionOf("k")).isZero();
        assertThat(store.get("k")).isEmpty();

        assertThat(store.putIfVersion("k", "v1", 0L)).isTrue();
        assertThat(store.get("k")).hasValueSatisfying(e -> {
            assertThat(e.value()).isEqualTo("v1");
            assertThat(e.version()).isEqualTo(1L);
        });

        // expected=0 再建：行已存在 → 冲突
        assertThat(store.putIfVersion("k", "again", 0L)).isFalse();
        // 版本不匹配（模拟并发后写者）→ 冲突，不覆盖
        assertThat(store.putIfVersion("k", "stale", 0L)).isFalse();
        assertThat(store.putIfVersion("k", "stale", 99L)).isFalse();
        assertThat(store.get("k")).hasValueSatisfying(e -> assertThat(e.value()).isEqualTo("v1"));

        assertThat(store.putIfVersion("k", "v2", 1L)).isTrue();
        assertThat(store.versionOf("k")).isEqualTo(2L);

        // 删除同样要带版本；重置后回到"不存在"
        assertThat(store.deleteIfVersion("k", 1L)).isFalse();
        assertThat(store.deleteIfVersion("k", 2L)).isTrue();
        assertThat(store.versionOf("k")).isZero();
    }
}
