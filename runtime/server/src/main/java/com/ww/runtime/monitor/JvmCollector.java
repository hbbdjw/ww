package com.ww.runtime.monitor;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.lang.management.ThreadMXBean;
import java.util.List;

/**
 * JVM 采集器：堆用量、GC 次数/耗时增量、线程数、fd 数。
 *
 * <p>GC 输出为相邻采样增量（delta），历史表按桶 sum 即可还原区间 GC 总量；
 * 首个采样增量记 0。fd 依赖 {@code com.sun.management.UnixOperatingSystemMXBean}，
 * Windows 记 -1（前端显示 "—"）。</p>
 */
public final class JvmCollector {

    private final MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
    private final List<GarbageCollectorMXBean> gcBeans = ManagementFactory.getGarbageCollectorMXBeans();
    private final ThreadMXBean threads = ManagementFactory.getThreadMXBean();
    private final com.sun.management.OperatingSystemMXBean osBean;

    private long previousGcCount;
    private long previousGcTimeMs;
    private boolean gcBaselineReady;

    public JvmCollector() {
        this.osBean = ManagementFactory.getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class);
    }

    public synchronized NodeMetricSample.Jvm collect() {
        MemoryUsage heap = memory.getHeapMemoryUsage();
        long heapUsed = Math.max(0L, heap.getUsed());
        // heap max：-1 表示无上限，用 committed 兜底（前端使用率按 committed 算）
        long heapMax = heap.getCommitted() > 0
                ? Math.max(heap.getUsed(), heap.getMax() > 0 ? heap.getMax() : heap.getCommitted())
                : 0L;

        long gcCount = 0;
        long gcTimeMs = 0;
        for (GarbageCollectorMXBean bean : gcBeans) {
            long c = bean.getCollectionCount();
            long t = bean.getCollectionTime();
            if (c > 0) {
                gcCount += c;
            }
            if (t > 0) {
                gcTimeMs += t;
            }
        }
        long gcCountDelta = gcBaselineReady ? Math.max(0L, gcCount - previousGcCount) : 0L;
        long gcTimeDeltaMs = gcBaselineReady ? Math.max(0L, gcTimeMs - previousGcTimeMs) : 0L;
        previousGcCount = gcCount;
        previousGcTimeMs = gcTimeMs;
        gcBaselineReady = true;

        long openFd = -1L;
        long maxFd = -1L;
        if (osBean instanceof com.sun.management.UnixOperatingSystemMXBean unix) {
            openFd = unix.getOpenFileDescriptorCount();
            maxFd = unix.getMaxFileDescriptorCount();
        }

        return new NodeMetricSample.Jvm(heapUsed, heapMax, gcCountDelta, gcTimeDeltaMs,
                threads.getThreadCount(), openFd, maxFd);
    }
}
