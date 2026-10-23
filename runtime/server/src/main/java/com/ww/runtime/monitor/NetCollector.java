package com.ww.runtime.monitor;

import com.ww.runtime.common.Clock;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 网络采集器：Linux {@code /proc/net/dev}（网卡收发字节差值→速率）+
 * {@code /proc/net/snmp} Tcp CurrEstab（连接数）+ {@code /proc/net/sockstat} TCP tw。
 *
 * <p>排除 lo；容器/桥接网卡一并计入（与 node_exporter 默认口径一致，
 * 展示层按网卡明细区分）。proc 文件读不到（非 Linux/容器裁剪）或首个采样
 * 返回 {@code available=false}。</p>
 */
public final class NetCollector {

    private final Clock clock;
    private final String netDevPath;
    private final String snmpPath;
    private final String sockstatPath;

    /** nic → [rxBytes, txBytes] */
    private Map<String, long[]> previousNics;
    private long previousTsMillis;

    public NetCollector(Clock clock) {
        this(clock, "/proc/net/dev", "/proc/net/snmp", "/proc/net/sockstat");
    }

    /** 路径注入构造（单测 fixture）。 */
    NetCollector(Clock clock, String netDevPath, String snmpPath, String sockstatPath) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.netDevPath = netDevPath;
        this.snmpPath = snmpPath;
        this.sockstatPath = sockstatPath;
    }

    /** 采集一次差值并推进基线；TCP 计数为瞬时值，不依赖基线。 */
    public synchronized NodeMetricSample.Net collect() {
        long now = clock.nowMillis();
        Map<String, long[]> currentNics = readNetDev();
        int tcpEstab = readTcpEstab();
        int tcpTw = readTcpTw();

        Map<String, long[]> previous = this.previousNics;
        long previousTs = this.previousTsMillis;
        this.previousNics = currentNics;
        this.previousTsMillis = now;

        if (currentNics == null || previous == null || previousTs <= 0 || now <= previousTs) {
            return new NodeMetricSample.Net(false, 0, 0, Math.max(0, tcpEstab),
                    Math.max(0, tcpTw), List.of());
        }
        double dtSeconds = (now - previousTs) / 1000.0;

        double totalRx = 0;
        double totalTx = 0;
        List<NodeMetricSample.Nic> nics = new ArrayList<>(currentNics.size());
        for (Map.Entry<String, long[]> entry : currentNics.entrySet()) {
            long[] prev = previous.get(entry.getKey());
            if (prev == null) {
                continue; // 窗口内新出现的网卡：无基线，本轮跳过
            }
            long[] cur = entry.getValue();
            double rxBps = Math.max(0L, cur[0] - prev[0]) / dtSeconds;
            double txBps = Math.max(0L, cur[1] - prev[1]) / dtSeconds;
            totalRx += rxBps;
            totalTx += txBps;
            nics.add(new NodeMetricSample.Nic(entry.getKey(), rxBps, txBps));
        }
        return new NodeMetricSample.Net(true, totalRx, totalTx, Math.max(0, tcpEstab),
                Math.max(0, tcpTw), List.copyOf(nics));
    }

    /** net/dev：跳过表头与 lo，取 rxBytes(字段0)/txBytes(字段8)。 */
    private Map<String, long[]> readNetDev() {
        List<String> lines = ProcFiles.readLines(netDevPath);
        if (lines == null) {
            return null;
        }
        Map<String, long[]> result = new LinkedHashMap<>();
        for (String line : lines) {
            int colon = line.indexOf(':');
            if (colon < 0) {
                continue; // 表头无冒号
            }
            String name = line.substring(0, colon).trim();
            String[] fields = line.substring(colon + 1).trim().split("\\s+");
            if (name.isEmpty() || "lo".equals(name) || fields.length < 9) {
                continue;
            }
            result.put(name, new long[] {parseLong(fields[0]), parseLong(fields[8])});
        }
        return result;
    }

    /** snmp 的 Tcp 段：表头行 + 数值行配对取 CurrEstab；不可得记 -1。 */
    private int readTcpEstab() {
        List<String> lines = ProcFiles.readLines(snmpPath);
        if (lines == null) {
            return -1;
        }
        String[] header = null;
        for (String line : lines) {
            if (!line.startsWith("Tcp:")) {
                continue;
            }
            String[] parts = line.substring(4).trim().split("\\s+");
            if (header == null) {
                header = parts;
            } else {
                for (int i = 0; i < Math.min(header.length, parts.length); i++) {
                    if ("CurrEstab".equals(header[i])) {
                        return (int) Math.min(Integer.MAX_VALUE, parseLong(parts[i]));
                    }
                }
            }
        }
        return -1;
    }

    /** sockstat 的 TCP 行取 tw 计数（"TCP: inuse N orphan N tw N ..."）；不可得记 -1。 */
    private int readTcpTw() {
        List<String> lines = ProcFiles.readLines(sockstatPath);
        if (lines == null) {
            return -1;
        }
        for (String line : lines) {
            if (!line.startsWith("TCP:")) {
                continue;
            }
            String[] tokens = line.trim().split("\\s+");
            for (int i = 0; i < tokens.length - 1; i++) {
                if ("tw".equals(tokens[i])) {
                    return (int) Math.min(Integer.MAX_VALUE, parseLong(tokens[i + 1]));
                }
            }
        }
        return -1;
    }

    private static long parseLong(String raw) {
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }
}
