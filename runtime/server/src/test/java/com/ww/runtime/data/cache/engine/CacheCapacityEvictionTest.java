package com.ww.runtime.data.cache.engine;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * CACHE key 数上限（{@code runtime.capabilities.cache-max-size}）回归测试。
 *
 * <p>背景：默认 100000 的 LRU 上限让「key 总数到 99999/100000 后加不上去」——
 * 写入返回成功，但每新增一个就静默淘汰最老的一个。本类锚定修复后的语义：</p>
 * <ul>
 *   <li>maxSize 稳态严格等于上限（不能退化成 maxSize-1 的 off-by-one）；</li>
 *   <li>{@code maxSize <= 0} 表示不做 key 数淘汰，可越过默认 10 万；</li>
 *   <li>淘汰必须落 AOF REMOVE，否则重启回放会「复活」被淘汰的 key；</li>
 *   <li>store / keyIndex / LRU 簿记在淘汰后保持一致。</li>
 * </ul>
 */
@DisplayName("CACHE 容量上限与 LRU 淘汰回归")
class CacheCapacityEvictionTest {

    @TempDir
    File dir;

    private AofProperties aofProps() {
        AofProperties p = new AofProperties();
        p.setEnabled(true);
        p.setDir(dir.getPath());
        p.setAppendfsync("no");
        return p;
    }

    @Test
    @DisplayName("maxSize 稳态严格等于上限；淘汰后 store / keyIndex / 计数一致")
    void steadyStateIsExactlyMaxSize() {
        SimpleCache<String, Object> cache = new SimpleCache<>(null, 3);
        for (int i = 1; i <= 5; i++) {
            cache.put("k" + i, "v" + i);
        }

        assertThat(cache.size()).as("稳态必须是 maxSize，不能是 maxSize-1").isEqualTo(3);
        assertThat(cache.allKeys()).containsExactlyInAnyOrder("k3", "k4", "k5");
        assertThat(cache.get("k1")).isNull();
        assertThat(cache.get("k2")).as("最老的两个应被淘汰").isNull();
        assertThat(cache.get("k3")).isEqualTo("v3");
        assertThat(cache.get("k5")).isEqualTo("v5");
        assertThat(cache.getLruEvictions()).isEqualTo(2);
        assertThat(cache.stats())
                .containsEntry("maxSize", 3)
                .containsEntry("maxSizeEnabled", true)
                .containsEntry("keys", 3);
    }

    @Test
    @DisplayName("maxSize=0 表示不限：key 数可越过默认 10 万上限且零淘汰")
    @Timeout(120)
    void zeroMaxSizeAllowsMoreThanDefaultLimit() {
        // 旧实现会把 0 悄悄回落成 DEFAULT_MAX_SIZE=100000，到 10 万即开始静默淘汰
        int total = 100_005;
        SimpleCache<String, Object> cache = new SimpleCache<>(null, 0);
        for (int i = 0; i < total; i++) {
            cache.put("k" + i, i);
        }

        assertThat(cache.size()).isEqualTo(total);
        assertThat(cache.getLruEvictions()).isZero();
        assertThat(cache.get("k0")).isEqualTo(0);
        assertThat(cache.get("k" + (total - 1))).isEqualTo(total - 1);
        assertThat(cache.stats())
                .containsEntry("maxSize", 0)
                .containsEntry("maxSizeEnabled", false);
    }

    @Test
    @DisplayName("maxSize<0 同样表示不限（配置不再被启动校验拒绝）")
    void negativeMaxSizeIsUnlimited() {
        SimpleCache<String, Object> cache = new SimpleCache<>(null, -1);
        for (int i = 0; i < 1_000; i++) {
            cache.put("k" + i, i);
        }
        assertThat(cache.size()).isEqualTo(1_000);
        assertThat(cache.getLruEvictions()).isZero();
    }

    @Test
    @DisplayName("覆盖已存在 key 不触发淘汰，也不误伤其它 key")
    void overwritingExistingKeyDoesNotEvict() {
        SimpleCache<String, Object> cache = new SimpleCache<>(null, 3);
        cache.put("a", "1");
        cache.put("b", "2");
        cache.put("c", "3");
        long before = cache.getLruEvictions();

        cache.put("a", "1-new");

        assertThat(cache.size()).isEqualTo(3);
        assertThat(cache.getLruEvictions()).isEqualTo(before);
        assertThat(cache.get("a")).isEqualTo("1-new");
        assertThat(cache.get("b")).isEqualTo("2");
        assertThat(cache.get("c")).isEqualTo("3");
    }

    @Test
    @DisplayName("C21 回归：容量将满时优先驱逐近侧过期条目，热点 key 不受伤")
    void expiredKeyStillEvictedFirst() throws InterruptedException {
        SimpleCache<String, Object> cache = new SimpleCache<>(null, 2);
        cache.put("hot", "stay");
        cache.put("expiring", "gone", 1L);
        Thread.sleep(30);

        cache.put("second", "keep");

        assertThat(cache.get("expiring")).isNull();
        assertThat(cache.get("hot")).isEqualTo("stay");
        assertThat(cache.get("second")).isEqualTo("keep");
        assertThat(cache.size()).isEqualTo(2);
        assertThat(cache.getLruEvictions()).isGreaterThanOrEqualTo(1);
    }

    @Test
    @DisplayName("LRU 淘汰落 AOF REMOVE：重启回放不得复活被淘汰 key")
    void evictionPersistsRemoveSoReplayDoesNotResurrect() throws IOException {
        AofProperties props = aofProps();
        SimpleCache<String, Object> cache = new SimpleCache<>(null, 2);
        AofService aof = new AofService(props, cache);
        aof.start();
        cache.setAofService(aof); // 挂接后写路径（含淘汰）才会落盘

        cache.put("a", "1");
        cache.put("b", "2");
        cache.put("c", "3"); // a 被淘汰，必须同步记一条 REMOVE
        assertThat(cache.get("a")).isNull();
        aof.stop();

        SimpleCache<String, Object> restored = new SimpleCache<>(null, 100);
        AofService replay = new AofService(props, restored);
        replay.start();
        replay.replay(restored); // 回放期间不挂 AOF，与 CacheCapability.start 顺序一致
        try {
            assertThat(restored.get("a"))
                    .as("被 LRU 淘汰的 key 若未在 AOF 记 REMOVE，回放后会复活并再次触发淘汰")
                    .isNull();
            assertThat(restored.get("b")).isEqualTo("2");
            assertThat(restored.get("c")).isEqualTo("3");
            assertThat(restored.size()).isEqualTo(2);
        } finally {
            replay.stop();
        }
    }
}
