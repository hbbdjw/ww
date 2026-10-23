package com.ww.runtime.server.monitor;

import com.ww.runtime.cluster.ClusterConfigStore;
import com.ww.runtime.monitor.MonitorConfig;
import com.ww.runtime.monitor.MonitorConfigSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * 基于集群配置表的监控动态配置源：读 {@code rt_cluster_config.monitor.config}
 * （JSON 部分覆盖，缺省字段回落启动默认值）。
 *
 * <p>version 未变则复用缓存——轮询路径每节点每 10s 只有一次 PK SELECT。</p>
 */
public final class ClusterMonitorConfigSource implements MonitorConfigSource {

    /** 动态配置在 rt_cluster_config 中的唯一键。 */
    public static final String CONFIG_KEY = "monitor.config";

    private final ClusterConfigStore store;
    private final MonitorConfig defaults;
    private final ObjectMapper mapper;

    private volatile long cachedVersion = -1;
    private volatile MonitorConfig cached;

    public ClusterMonitorConfigSource(ClusterConfigStore store, MonitorConfig defaults, ObjectMapper mapper) {
        this.store = store;
        this.defaults = defaults;
        this.mapper = mapper;
    }

    @Override
    public MonitorConfig load() {
        ClusterConfigStore.Entry entry = store.get(CONFIG_KEY).orElse(null);
        long version = entry == null ? 0L : entry.version();
        MonitorConfig current = cached;
        if (current != null && version == cachedVersion) {
            return current;
        }
        MonitorConfig merged = entry == null || entry.value() == null || entry.value().isBlank()
                ? defaults
                : MonitorConfigJson.merge(defaults, mapper.readTree(entry.value()));
        cached = merged;
        cachedVersion = version;
        return merged;
    }
}
