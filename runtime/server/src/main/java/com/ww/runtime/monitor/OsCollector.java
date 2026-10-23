package com.ww.runtime.monitor;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * OS 采集器：CPU/负载/内存/运行时长 + 物理挂载点容量。
 *
 * <p>CPU/内存走 {@code com.sun.management.OperatingSystemMXBean}（跨平台）；
 * load1/5/15 与 OS 运行时长优先读 /proc（Linux），Windows 开发机回退
 * {@code getSystemLoadAverage()} / JVM 运行时长。挂载点每 tick 现探测——
 * {@code disk-mounts} 配置热变更自然生效，无需重探测钩子。</p>
 */
public final class OsCollector {

    /** 自动探测时认定的"物理"文件系统类型（对齐 node_exporter 的 EXT/XFS/NFS 口径）。 */
    private static final Set<String> PHYSICAL_FS_TYPES =
            Set.of("ext2", "ext3", "ext4", "xfs", "btrfs", "nfs", "nfs4", "f2fs");

    private final com.sun.management.OperatingSystemMXBean osBean;

    public OsCollector() {
        this.osBean = ManagementFactory.getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class);
    }

    /** 采集 OS 分节；load 不可用记 -1，内存/核心数恒可得。 */
    public NodeMetricSample.Os collect() {
        double cpuPercent = clampPercent(osBean.getCpuLoad() * 100.0);

        double load1 = Math.max(-1.0, osBean.getSystemLoadAverage());
        double load5 = -1.0;
        double load15 = -1.0;
        List<String> loadavg = ProcFiles.readLines("/proc/loadavg");
        if (loadavg != null && !loadavg.isEmpty()) {
            String[] parts = loadavg.get(0).trim().split("\\s+");
            if (parts.length >= 3) {
                load1 = parseDoubleOr(parts[0], load1);
                load5 = parseDoubleOr(parts[1], -1.0);
                load15 = parseDoubleOr(parts[2], -1.0);
            }
        }

        long memTotal = Math.max(0L, osBean.getTotalMemorySize());
        long memFree = Math.max(0L, osBean.getFreeMemorySize());
        // available 优先 /proc/meminfo MemAvailable（含可回收 page cache，与 Grafana 口径一致），
        // 非 Linux 回退 free（偏保守：used 会略高估）
        long memAvailable = memAvailable(memFree);

        long uptimeSeconds = uptimeSeconds();
        return new NodeMetricSample.Os(cpuPercent, load1, load5, load15,
                memTotal, Math.max(0L, memTotal - memAvailable), memAvailable,
                uptimeSeconds, osBean.getAvailableProcessors());
    }

    /**
     * 挂载点容量列表。
     *
     * @param csvOverride {@code disk-mounts} 配置：非空则只采白名单路径（device/fsType 未知记空串）；
     *                    空则优先解析 /proc/mounts 过滤物理类型并按设备去重，
     *                    读不到（非 Linux）退化为盘符根列表
     */
    public List<NodeMetricSample.Mount> collectMounts(String csvOverride) {
        if (csvOverride != null && !csvOverride.isBlank()) {
            List<NodeMetricSample.Mount> mounts = new ArrayList<>();
            for (String path : csvOverride.split(",")) {
                String trimmed = path.trim();
                if (!trimmed.isEmpty()) {
                    mounts.add(mountOf("", "", trimmed));
                }
            }
            return mounts;
        }
        List<String> mountLines = ProcFiles.readLines("/proc/mounts");
        if (mountLines != null) {
            return parseLinuxMounts(mountLines);
        }
        List<NodeMetricSample.Mount> roots = new ArrayList<>();
        for (File root : Objects.requireNonNullElse(File.listRoots(), new File[0])) {
            roots.add(mountOf(root.getPath(), "", root.getPath()));
        }
        return roots;
    }

    private List<NodeMetricSample.Mount> parseLinuxMounts(List<String> lines) {
        List<NodeMetricSample.Mount> mounts = new ArrayList<>();
        Set<String> seenDevices = new HashSet<>();
        for (String line : lines) {
            String[] parts = line.split("\\s+");
            if (parts.length < 3) {
                continue;
            }
            String device = parts[0];
            String mountPoint = unescapeMountPoint(parts[1]);
            String fsType = parts[2];
            if (!PHYSICAL_FS_TYPES.contains(fsType) || mountPoint.startsWith("/proc")
                    || mountPoint.startsWith("/sys") || mountPoint.startsWith("/run")) {
                continue;
            }
            // 同设备多挂载（bind/子卷）只计一次，容量列取首个
            if (!seenDevices.add(device)) {
                continue;
            }
            mounts.add(mountOf(device, fsType, mountPoint));
        }
        return mounts;
    }

    private NodeMetricSample.Mount mountOf(String device, String fsType, String mountPoint) {
        File file = new File(mountPoint);
        long total = Math.max(0L, file.getTotalSpace());
        long usable = Math.max(0L, file.getUsableSpace());
        return new NodeMetricSample.Mount(device, fsType, mountPoint, total, total - usable);
    }

    private long memAvailable(long fallbackFreeBytes) {
        List<String> lines = ProcFiles.readLines("/proc/meminfo");
        if (lines != null) {
            for (String line : lines) {
                if (line.startsWith("MemAvailable:")) {
                    long kb = parseLongOr(line.replaceAll("\\D+", ""), -1L);
                    if (kb > 0) {
                        return kb * 1024L;
                    }
                }
            }
        }
        return fallbackFreeBytes;
    }

    private long uptimeSeconds() {
        List<String> lines = ProcFiles.readLines("/proc/uptime");
        if (lines != null && !lines.isEmpty()) {
            String first = lines.get(0).trim().split("\\s+")[0];
            double seconds = parseDoubleOr(first, -1.0);
            if (seconds >= 0) {
                return (long) seconds;
            }
        }
        return ManagementFactory.getRuntimeMXBean().getUptime() / 1000L;
    }

    /** getCpuLoad 不可用时返回 -1，统一收敛到 [0,100]（与 OsResourceMonitor 同语义）。 */
    private static double clampPercent(double value) {
        if (!Double.isFinite(value) || value < 0.0) {
            return 0.0;
        }
        return Math.min(100.0, value);
    }

    private static double parseDoubleOr(String raw, double fallback) {
        try {
            return Double.parseDouble(raw);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static long parseLongOr(String raw, long fallback) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** /proc/mounts 对空格等以八进制转义（\040=空格），仅还原最常见的一种。 */
    private static String unescapeMountPoint(String point) {
        return point.replace("\\040", " ");
    }
}
