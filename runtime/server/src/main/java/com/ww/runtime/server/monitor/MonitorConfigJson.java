package com.ww.runtime.server.monitor;

import com.ww.runtime.monitor.MonitorConfig;
import tools.jackson.databind.JsonNode;

/**
 * 监控配置 JSON 合并工具：部分覆盖语义——JSON 里出现的字段生效，缺省字段回落
 * 启动默认值；合并结果经 {@link MonitorConfig} 紧凑构造器校验，非法值在写入口
 * 即抛 {@link IllegalArgumentException}（控制器转 400），坏配置永不落库。
 *
 * <p>字段类型不符（如字符串塞进数值字段）按 Jackson asXxx 语义回落默认值，
 * 未知字段忽略——前端旧版本多发字段不炸新版本。</p>
 */
public final class MonitorConfigJson {

    private MonitorConfigJson() {
    }

    public static MonitorConfig merge(MonitorConfig defaults, JsonNode node) {
        if (node == null || !node.isObject()) {
            return defaults;
        }
        JsonNode collectors = node.path("collectors");
        MonitorConfig.Collectors base = defaults.collectors();
        MonitorConfig.Collectors on = new MonitorConfig.Collectors(
                collectors.path("os").asBoolean(base.os()),
                collectors.path("io").asBoolean(base.io()),
                collectors.path("net").asBoolean(base.net()),
                collectors.path("jvm").asBoolean(base.jvm()));
        return new MonitorConfig(
                node.path("enabled").asBoolean(defaults.enabled()),
                node.path("intervalSeconds").asInt(defaults.intervalSeconds()),
                node.path("pushIntervalMs").asInt(defaults.pushIntervalMs()),
                node.path("retentionDays").asInt(defaults.retentionDays()),
                node.path("batchSize").asInt(defaults.batchSize()),
                node.path("flushIntervalMs").asLong(defaults.flushIntervalMs()),
                node.path("historyMaxPoints").asInt(defaults.historyMaxPoints()),
                node.path("configPollMs").asLong(defaults.configPollMs()),
                node.path("diskMounts").asString(defaults.diskMounts()),
                on);
    }
}
