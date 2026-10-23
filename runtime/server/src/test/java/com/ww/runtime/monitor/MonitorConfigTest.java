package com.ww.runtime.monitor;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** MonitorConfig 紧凑构造器校验红线（页面 PUT 与启动绑定共用）。 */
class MonitorConfigTest {

    private static MonitorConfig base() {
        return MonitorConfig.DEFAULTS;
    }

    @Test
    void defaultsAreValid() {
        MonitorConfig c = base();
        assertThat(c.enabled()).isTrue();
        assertThat(c.intervalSeconds()).isEqualTo(5);
        assertThat(c.retentionDays()).isEqualTo(30);
    }

    @Test
    void rejectsOutOfRangeValues() {
        assertThatThrownBy(() -> withInterval(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> withRetention(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> withPush(999)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> withBatch(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> withFlush(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> withMaxPoints(9)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> withPoll(0)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nullCollectorsFallBackToAllOn() {
        MonitorConfig c = new MonitorConfig(true, 5, 5000, 30, 12, 60_000L, 500, 10_000L, "", null);
        assertThat(c.collectors().os()).isTrue();
        assertThat(c.collectors().io()).isTrue();
        assertThat(c.collectors().net()).isTrue();
        assertThat(c.collectors().jvm()).isTrue();
    }

    @Test
    void nullDiskMountsBecomesEmptyString() {
        MonitorConfig c = new MonitorConfig(true, 5, 5000, 30, 12, 60_000L, 500, 10_000L, null,
                new MonitorConfig.Collectors(false, false, false, false));
        assertThat(c.diskMounts()).isEmpty();
    }

    private static MonitorConfig withInterval(int v) {
        return rebuild(v, base().pushIntervalMs(), base().retentionDays(), base().batchSize(),
                base().flushIntervalMs(), base().historyMaxPoints(), base().configPollMs());
    }

    private static MonitorConfig withRetention(int v) {
        return rebuild(base().intervalSeconds(), base().pushIntervalMs(), v, base().batchSize(),
                base().flushIntervalMs(), base().historyMaxPoints(), base().configPollMs());
    }

    private static MonitorConfig withPush(int v) {
        return rebuild(base().intervalSeconds(), v, base().retentionDays(), base().batchSize(),
                base().flushIntervalMs(), base().historyMaxPoints(), base().configPollMs());
    }

    private static MonitorConfig withBatch(int v) {
        return rebuild(base().intervalSeconds(), base().pushIntervalMs(), base().retentionDays(), v,
                base().flushIntervalMs(), base().historyMaxPoints(), base().configPollMs());
    }

    private static MonitorConfig withFlush(long v) {
        return rebuild(base().intervalSeconds(), base().pushIntervalMs(), base().retentionDays(),
                base().batchSize(), v, base().historyMaxPoints(), base().configPollMs());
    }

    private static MonitorConfig withMaxPoints(int v) {
        return rebuild(base().intervalSeconds(), base().pushIntervalMs(), base().retentionDays(),
                base().batchSize(), base().flushIntervalMs(), v, base().configPollMs());
    }

    private static MonitorConfig withPoll(long v) {
        return rebuild(base().intervalSeconds(), base().pushIntervalMs(), base().retentionDays(),
                base().batchSize(), base().flushIntervalMs(), base().historyMaxPoints(), v);
    }

    private static MonitorConfig rebuild(int interval, int push, int retention, int batch,
                                         long flush, int maxPoints, long poll) {
        return new MonitorConfig(true, interval, push, retention, batch, flush, maxPoints, poll,
                "", base().collectors());
    }
}
