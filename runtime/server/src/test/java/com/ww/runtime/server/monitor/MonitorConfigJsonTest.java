package com.ww.runtime.server.monitor;

import com.ww.runtime.monitor.MonitorConfig;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 动态配置 JSON 合并语义单测：部分覆盖、缺省回落、未知字段忽略、
 * 非法值经 MonitorConfig 校验拒绝（写入口 400 的依据）。
 */
class MonitorConfigJsonTest {

    private final ObjectMapper mapper = JsonMapper.builder().build();

    @Test
    void partialOverrideMergesWithDefaults() {
        MonitorConfig merged = MonitorConfigJson.merge(MonitorConfig.DEFAULTS,
                mapper.readTree("{\"intervalSeconds\":10,\"collectors\":{\"net\":false}}"));
        assertThat(merged.intervalSeconds()).isEqualTo(10);
        assertThat(merged.collectors().net()).isFalse();
        // 未出现的字段全部回落默认
        assertThat(merged.enabled()).isTrue();
        assertThat(merged.retentionDays()).isEqualTo(30);
        assertThat(merged.collectors().os()).isTrue();
    }

    @Test
    void unknownFieldsAndNonObjectAreIgnored() {
        MonitorConfig merged = MonitorConfigJson.merge(MonitorConfig.DEFAULTS,
                mapper.readTree("{\"futureKnob\":1,\"pushIntervalMs\":2000}"));
        assertThat(merged.pushIntervalMs()).isEqualTo(2000);
        assertThat(MonitorConfigJson.merge(MonitorConfig.DEFAULTS, mapper.readTree("[1,2]")))
                .isEqualTo(MonitorConfig.DEFAULTS);
        assertThat(MonitorConfigJson.merge(MonitorConfig.DEFAULTS, null))
                .isEqualTo(MonitorConfig.DEFAULTS);
    }

    @Test
    void invalidMergedValuesRejectedAtWriteEntry() {
        assertThatThrownBy(() -> MonitorConfigJson.merge(MonitorConfig.DEFAULTS,
                mapper.readTree("{\"retentionDays\":0}")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MonitorConfigJson.merge(MonitorConfig.DEFAULTS,
                mapper.readTree("{\"pushIntervalMs\":500}")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
