package com.ww.runtime.monitor;

import java.util.Collection;
import java.util.List;

/**
 * 节点指标存储端口：批量写入、保留清理、降采样历史查询。
 *
 * <p>实现方（JDBC 落库 / 空实现）不持有配置——批大小、刷盘间隔、保留期由
 * 采样器按当前动态配置逐次传入，热更新即时生效。</p>
 */
public interface MonitorStore {

    /** 入队一个样本；缓冲达到 batchSize 时实现方可选择立即刷盘。实现必须非阻塞。 */
    void offer(NodeMetricSample sample, int batchSize);

    /** 距上次刷盘超过 flushIntervalMs 或缓冲已达 batchSize 时落库（调用方每个 tick 触发）。 */
    void flushIfDue(long nowMillis, int batchSize, long flushIntervalMs);

    /** 按保留期删除过期数据（实现内部限频，如每日一次；启动后首次调用必执行）。 */
    void cleanupIfDue(long nowMillis, int retentionDays);

    /**
     * 降采样历史查询：按 {@code floor(ts/step)*step} 分桶、按节点分组聚合。
     *
     * @param nodeIds   节点过滤；空集合 = 全部节点
     * @param fromMillis/toMillis 时间闭区间
     * @param stepMillis 分桶宽度（调用方按 maxPoints 预先算好）
     */
    List<MetricBucket> queryHistory(Collection<String> nodeIds, long fromMillis, long toMillis, long stepMillis);

    /** 一个降采样桶：聚合值为 null 表示桶内无该指标样本（采集器关闭/平台不支持），前端呈现缺口。 */
    record MetricBucket(
            String nodeId,
            long bucketTs,
            Double cpuPercent,
            Double load1,
            Long memTotalBytes,
            Long memUsedBytes,
            Long diskTotalBytes,
            Long diskUsedBytes,
            Double ioReadBps,
            Double ioWriteBps,
            Double ioUtilPercent,
            Double iowaitPercent,
            Double netRxBps,
            Double netTxBps,
            Integer tcpEstab,
            Integer tcpTw,
            Long jvmHeapUsedBytes,
            Long jvmHeapMaxBytes,
            Long gcCountDelta,
            Long gcTimeDeltaMs,
            Integer threadCount) {
    }
}
