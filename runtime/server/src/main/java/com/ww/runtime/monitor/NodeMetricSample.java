package com.ww.runtime.monitor;

import java.util.List;

/**
 * 一帧节点指标样本：各采集器产出自己的分节（section），采集器关闭或平台不支持时
 * 对应分节为 {@code null}——消费端（SSE 帧 / 落库 / 历史查询）按 null 呈现缺口，
 * 不以 0 冒充真实值（Grafana 折线缺口语义）。
 *
 * <p>速记：速率类字段（bps/iops）均为相邻两次采样的差值折算；GC 为增量
 * （delta），便于按桶求和还原区间总 GC 量。</p>
 */
public record NodeMetricSample(
        String nodeId,
        long tsMillis,
        Os os,
        List<Mount> mounts,
        Io io,
        Net net,
        Jvm jvm) {

    /** OS 分节：CPU%/负载/内存/运行时长；load 与 uptime 不可用时记 -1。 */
    public record Os(
            double cpuPercent,
            double load1,
            double load5,
            double load15,
            long memTotalBytes,
            long memUsedBytes,
            long memAvailableBytes,
            long uptimeSeconds,
            int cpuCores) {
    }

    /** 物理文件系统挂载点容量（ext、xfs、btrfs、nfs 等）。 */
    public record Mount(
            String device,
            String fsType,
            String mountPoint,
            long totalBytes,
            long usedBytes) {
    }

    /**
     * 磁盘 IO 分节（Linux /proc/diskstats + /proc/stat 差值）。
     * {@code available=false} 表示平台不支持或首个采样（无差值基线）。
     * utilPercent 取各物理盘最大值（最坏盘语义，对齐 Grafana IOutil 列）。
     */
    public record Io(
            boolean available,
            double readBytesPerSecond,
            double writeBytesPerSecond,
            double readIops,
            double writeIops,
            double utilPercent,
            double iowaitPercent,
            List<Disk> disks) {
    }

    /** 单物理盘速率明细（进 detail_json，供节点明细面板）。 */
    public record Disk(
            String name,
            double readBytesPerSecond,
            double writeBytesPerSecond,
            double utilPercent) {
    }

    /** 网络分节（Linux /proc/net/dev 差值 + TCP 连接计数）。 */
    public record Net(
            boolean available,
            double rxBytesPerSecond,
            double txBytesPerSecond,
            int tcpEstab,
            int tcpTw,
            List<Nic> nics) {
    }

    /** 单网卡速率明细。 */
    public record Nic(
            String name,
            double rxBytesPerSecond,
            double txBytesPerSecond) {
    }

    /** JVM 分节：堆/GC 增量/线程/fd；fd 不可得（非 Unix MXBean）记 -1。 */
    public record Jvm(
            long heapUsedBytes,
            long heapMaxBytes,
            long gcCountDelta,
            long gcTimeDeltaMs,
            int threadCount,
            long openFdCount,
            long maxFdCount) {
    }

    /** 挂载点容量合计（按设备去重，避免 bind mount / 子卷双计）。 */
    public long diskTotalBytes() {
        return mountSum(true);
    }

    /** 挂载点已用合计（口径与 {@link #diskTotalBytes()} 一致）。 */
    public long diskUsedBytes() {
        return mountSum(false);
    }

    private long mountSum(boolean total) {
        if (mounts == null || mounts.isEmpty()) {
            return 0L;
        }
        long sum = 0L;
        java.util.Set<String> seenDevices = new java.util.HashSet<>();
        for (Mount m : mounts) {
            if (m.device() != null && !m.device().isEmpty() && !seenDevices.add(m.device())) {
                continue;
            }
            sum += Math.max(0L, total ? m.totalBytes() : m.usedBytes());
        }
        return sum;
    }
}
