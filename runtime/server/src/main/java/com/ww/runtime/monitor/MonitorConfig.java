package com.ww.runtime.monitor;

/**
 * 节点监控运行配置（不可变；热更新时整体替换引用，读方无锁）。
 *
 * <p>校验集中在紧凑构造器：启动绑定（{@code RuntimeProperties.Monitor} →
 * {@link #toMonitorConfig()}）与页面 PUT 动态配置共用同一套红线，
 * 非法配置在写入口即被拒绝，不会流入运行期。</p>
 *
 * @param enabled          总开关：false 时不采样、不落库（保留清理仍运行）
 * @param intervalSeconds  采样周期（秒）
 * @param pushIntervalMs   SSE 推送周期（毫秒）
 * @param retentionDays    指标保留天数（存储有界红线）
 * @param batchSize        落库单批样本数上限
 * @param flushIntervalMs  落库最长滞留时间（毫秒），与 batchSize 先到者触发
 * @param historyMaxPoints 历史查询降采样点数上限
 * @param configPollMs     动态配置轮询周期（毫秒）
 * @param diskMounts       磁盘挂载点白名单（逗号分隔，空=自动探测物理文件系统）
 * @param collectors       分采集器开关
 */
public record MonitorConfig(
        boolean enabled,
        int intervalSeconds,
        int pushIntervalMs,
        int retentionDays,
        int batchSize,
        long flushIntervalMs,
        int historyMaxPoints,
        long configPollMs,
        String diskMounts,
        Collectors collectors) {

    /** 分采集器开关（性能与可观测的取舍粒度）。 */
    public record Collectors(boolean os, boolean io, boolean net, boolean jvm) {
    }

    /** 代码级默认值（yml 缺省时的兜底，与 RuntimeProperties.Monitor @DefaultValue 一致）。 */
    public static final MonitorConfig DEFAULTS = new MonitorConfig(
            true, 5, 5000, 30, 12, 60_000L, 500, 10_000L, "",
            new Collectors(true, true, true, true));

    public MonitorConfig {
        if (intervalSeconds < 1) {
            throw new IllegalArgumentException("monitor.interval-seconds must be >= 1, got " + intervalSeconds);
        }
        if (pushIntervalMs < 1000) {
            throw new IllegalArgumentException("monitor.push-interval-ms must be >= 1000, got " + pushIntervalMs);
        }
        if (retentionDays < 1) {
            throw new IllegalArgumentException("monitor.retention-days must be >= 1, got " + retentionDays);
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("monitor.batch-size must be >= 1, got " + batchSize);
        }
        if (flushIntervalMs < 1000) {
            throw new IllegalArgumentException("monitor.flush-interval-ms must be >= 1000, got " + flushIntervalMs);
        }
        if (historyMaxPoints < 10) {
            throw new IllegalArgumentException("monitor.history-max-points must be >= 10, got " + historyMaxPoints);
        }
        if (configPollMs < 1000) {
            throw new IllegalArgumentException("monitor.config-poll-ms must be >= 1000, got " + configPollMs);
        }
        if (diskMounts == null) {
            diskMounts = "";
        }
        if (collectors == null) {
            collectors = new Collectors(true, true, true, true);
        }
    }
}
