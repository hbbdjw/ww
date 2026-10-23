package com.ww.runtime.monitor;

import com.ww.runtime.common.Clock;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * 磁盘 IO 采集器：Linux {@code /proc/diskstats}（读写字节/IOPS/util）+
 * {@code /proc/stat} iowait 占比，均为相邻采样差值。
 *
 * <p>只统计整盘（sd/vd/nvme/xvd），排除分区与 dm/loop/ram——分区与 device-mapper
 * 会和底层物理盘双计。文件读不到（非 Linux/容器裁剪）或首个采样（无基线）
 * 返回 {@code available=false}。</p>
 */
public final class IoCollector {

    /** 整盘名匹配：sda/vda/nvme0n1/xvda…（含多段 nvme 命名）。 */
    private static final Pattern WHOLE_DISK =
            Pattern.compile("^(sd[a-z]+|vd[a-z]+|xvd[a-z]+|nvme\\d+n\\d+)$");

    /** diskstats 扇区字段以 512 字节计（与块层无关，规范固定）。 */
    private static final long SECTOR_BYTES = 512L;

    private final Clock clock;
    private final String diskStatsPath;
    private final String statPath;

    /** device → [readsCompleted, readSectors, writesCompleted, writeSectors, ioMillis] */
    private Map<String, long[]> previousDisks;
    private long previousStatTotalTicks;
    private long previousStatIowaitTicks;
    private long previousTsMillis;

    public IoCollector(Clock clock) {
        this(clock, "/proc/diskstats", "/proc/stat");
    }

    /** 路径注入构造（单测 fixture）。 */
    IoCollector(Clock clock, String diskStatsPath, String statPath) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.diskStatsPath = diskStatsPath;
        this.statPath = statPath;
    }

    /** 采集一次差值并推进基线；不可用时也推进基线（下次采样窗口从当前起算）。 */
    public synchronized NodeMetricSample.Io collect() {
        long now = clock.nowMillis();
        Map<String, long[]> currentDisks = readDiskStats();
        long[] cpuTicks = readCpuTicks();

        Map<String, long[]> previous = this.previousDisks;
        long previousTs = this.previousTsMillis;
        long previousTotalTicks = this.previousStatTotalTicks;
        long previousIowaitTicks = this.previousStatIowaitTicks;
        this.previousDisks = currentDisks;
        if (cpuTicks != null) {
            this.previousStatTotalTicks = cpuTicks[0];
            this.previousStatIowaitTicks = cpuTicks[1];
        }
        this.previousTsMillis = now;

        if (currentDisks == null || previous == null || previousTs <= 0
                || now <= previousTs || cpuTicks == null) {
            return unavailable();
        }
        double dtSeconds = (now - previousTs) / 1000.0;

        double readBps = 0;
        double writeBps = 0;
        double readIops = 0;
        double writeIops = 0;
        double utilMax = 0;
        List<NodeMetricSample.Disk> disks = new ArrayList<>(currentDisks.size());
        for (Map.Entry<String, long[]> entry : currentDisks.entrySet()) {
            long[] prev = previous.get(entry.getKey());
            if (prev == null) {
                continue; // 采样窗口内新出现的盘：无基线，本轮跳过
            }
            long[] cur = entry.getValue();
            double diskReadBps = delta(cur[1], prev[1]) * SECTOR_BYTES / dtSeconds;
            double diskWriteBps = delta(cur[3], prev[3]) * SECTOR_BYTES / dtSeconds;
            double diskReadIops = delta(cur[0], prev[0]) / dtSeconds;
            double diskWriteIops = delta(cur[2], prev[2]) / dtSeconds;
            // util = 盘忙碌毫秒增量 / 窗口毫秒（单盘可到 100%+，封顶 100）
            double diskUtil = Math.min(100.0, delta(cur[4], prev[4]) / (dtSeconds * 1000.0) * 100.0);
            readBps += diskReadBps;
            writeBps += diskWriteBps;
            readIops += diskReadIops;
            writeIops += diskWriteIops;
            utilMax = Math.max(utilMax, diskUtil);
            disks.add(new NodeMetricSample.Disk(entry.getKey(), diskReadBps, diskWriteBps, diskUtil));
        }

        double totalDeltaTicks = delta(cpuTicks[0], previousTotalTicks);
        double iowaitDeltaTicks = delta(cpuTicks[1], previousIowaitTicks);
        double iowaitPercent = totalDeltaTicks > 0
                ? Math.min(100.0, iowaitDeltaTicks / totalDeltaTicks * 100.0) : 0.0;

        return new NodeMetricSample.Io(true, readBps, writeBps, readIops, writeIops,
                utilMax, iowaitPercent, List.copyOf(disks));
    }

    /** 解析 diskstats 整盘行；返回空 map 表示无匹配盘（仍视为可用平台）。 */
    private Map<String, long[]> readDiskStats() {
        List<String> lines = ProcFiles.readLines(diskStatsPath);
        if (lines == null) {
            return null;
        }
        Map<String, long[]> result = new LinkedHashMap<>();
        for (String line : lines) {
            String[] parts = line.trim().split("\\s+");
            // 0-based: 2=name 3=reads完成 5=读扇区 7=writes完成 9=写扇区 12=IO忙碌毫秒
            if (parts.length < 14 || !WHOLE_DISK.matcher(parts[2]).matches()) {
                continue;
            }
            result.put(parts[2], new long[] {
                    parseLong(parts[3]), parseLong(parts[5]),
                    parseLong(parts[7]), parseLong(parts[9]),
                    parseLong(parts[12]) });
        }
        return result;
    }

    /** stat cpu 行 → [总 jiffies(除 guest 重复项), iowait jiffies]。 */
    private long[] readCpuTicks() {
        List<String> lines = ProcFiles.readLines(statPath);
        if (lines == null) {
            return null;
        }
        for (String line : lines) {
            if (!line.startsWith("cpu ")) {
                continue;
            }
            String[] parts = line.trim().split("\\s+");
            // user nice system idle iowait irq softirq steal guest guest_nice
            if (parts.length < 6) {
                return null;
            }
            long total = 0;
            for (int i = 1; i <= 8 && i < parts.length; i++) {
                total += parseLong(parts[i]);
            }
            return new long[] {total, parseLong(parts[5])};
        }
        return null;
    }

    private static NodeMetricSample.Io unavailable() {
        return new NodeMetricSample.Io(false, 0, 0, 0, 0, 0, 0, List.of());
    }

    /** 计数器回绕/盘消失导致的负增量按 0 处理。 */
    private static long delta(long current, long previous) {
        return Math.max(0L, current - previous);
    }

    private static long parseLong(String raw) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }
}
