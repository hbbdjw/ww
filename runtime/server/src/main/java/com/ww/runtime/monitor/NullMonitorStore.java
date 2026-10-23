package com.ww.runtime.monitor;

import java.util.Collection;
import java.util.List;

/**
 * 空实现（{@code runtime.store=memory}）：只丢不存——采样/SSE 实时链路照常工作，
 * 历史查询与保留清理为 no-op（无 PG 可写，也不报错）。
 */
public final class NullMonitorStore implements MonitorStore {

    @Override
    public void offer(NodeMetricSample sample, int batchSize) {
    }

    @Override
    public void flushIfDue(long nowMillis, int batchSize, long flushIntervalMs) {
    }

    @Override
    public void cleanupIfDue(long nowMillis, int retentionDays) {
    }

    @Override
    public List<MetricBucket> queryHistory(Collection<String> nodeIds, long fromMillis,
                                           long toMillis, long stepMillis) {
        return List.of();
    }
}
