package com.ww.runtime.monitor;

import com.ww.runtime.common.NodeId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 基于 JDBC 的 {@link MonitorStore}（PostgreSQL，plain SQL，无 ORM）。
 *
 * <p>写路径：样本先进内存队列，由采样器 tick 触发 {@link #flushIfDue}——
 * 每节点每分钟一条多值 INSERT，摊薄往返。PG 瞬断不丢链路：失败批次回插队头
 * 下次重试，队列超上限（{@value #QUEUE_MAX_SAMPLES}）丢最旧并计数（可观测）。</p>
 *
 * <p>清理路径：每节点只删自己的过期行（{@code node_id=? AND ts<cutoff}，PK 索引
 * 范围扫描），5 万行/批循环，避免保留期骤降时一条大 DELETE 长事务。</p>
 */
public final class JdbcMonitorStore implements MonitorStore {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcMonitorStore.class);

    /** 刷盘失败回插队列的上限（样本=31 个数值，2000 个 ≈ 数百 KB，封顶内存占用）。 */
    static final int QUEUE_MAX_SAMPLES = 2000;

    /** 保留清理周期（毫秒）：一天一次足够（过期行多存几小时无碍）。 */
    static final long CLEANUP_INTERVAL_MS = 24 * 3600_000L;

    /** 单批删除行数上限：保留期骤降时防长事务。 */
    static final int DELETE_BATCH_ROWS = 50_000;

    private static final String INSERT_COLUMNS =
            "node_id, ts, cpu_percent, load1, load5, load15, mem_total_bytes, mem_used_bytes, "
                    + "mem_available_bytes, uptime_seconds, cpu_cores, disk_total_bytes, disk_used_bytes, "
                    + "io_read_bps, io_write_bps, io_read_iops, io_write_iops, io_util_percent, iowait_percent, "
                    + "net_rx_bps, net_tx_bps, tcp_estab, tcp_tw, "
                    + "jvm_heap_used_bytes, jvm_heap_max_bytes, gc_count_delta, gc_time_delta_ms, "
                    + "thread_count, fd_count, fd_max, detail_json";

    /** 每行绑定参数个数（与 INSERT_COLUMNS 一致）。 */
    private static final int ROW_PARAMS = 31;

    private static final String DELETE_BATCH_SQL =
            "DELETE FROM rt_node_metric WHERE node_id = ? AND ts IN ("
                    + "SELECT ts FROM rt_node_metric WHERE node_id = ? AND ts < ? ORDER BY ts LIMIT ?)";

    private final DataSource dataSource;
    private final NodeId self;

    private final Deque<NodeMetricSample> queue = new ConcurrentLinkedDeque<>();
    private final AtomicLong droppedSamples = new AtomicLong();
    private volatile long lastFlushAtMillis;
    private volatile long lastCleanupAtMillis;

    public JdbcMonitorStore(DataSource dataSource, NodeId self) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.self = Objects.requireNonNull(self, "self");
    }

    /** 刷盘失败被丢弃的样本计数（可观测红线：丢弃必须可见）。 */
    public long droppedSamples() {
        return droppedSamples.get();
    }

    @Override
    public void offer(NodeMetricSample sample, int batchSize) {
        queue.addLast(sample);
        while (queue.size() > QUEUE_MAX_SAMPLES) {
            if (queue.pollFirst() != null) {
                droppedSamples.incrementAndGet();
            }
        }
    }

    @Override
    public void flushIfDue(long nowMillis, int batchSize, long flushIntervalMs) {
        if (queue.isEmpty() || nowMillis - lastFlushAtMillis < flushIntervalMs && queue.size() < batchSize) {
            return;
        }
        drainAndInsert(batchSize);
    }

    /** 取走当前全部样本一次性落库（批大小只影响触发时机，不影响单事务行数上限的宽松语义）。 */
    private void drainAndInsert(int batchSize) {
        List<NodeMetricSample> batch = new ArrayList<>(Math.max(batchSize, 16));
        NodeMetricSample s;
        while ((s = queue.pollFirst()) != null) {
            batch.add(s);
        }
        if (batch.isEmpty()) {
            return;
        }
        try {
            insertBatch(batch);
            lastFlushAtMillis = System.currentTimeMillis();
        } catch (RuntimeException | SQLException e) {
            // 失败回插队头等下次 tick 重试；回插同样受队列上限约束（超限丢最旧）
            for (int i = batch.size() - 1; i >= 0; i--) {
                queue.addFirst(batch.get(i));
            }
            while (queue.size() > QUEUE_MAX_SAMPLES) {
                if (queue.pollLast() != null) {
                    droppedSamples.incrementAndGet();
                }
            }
            LOG.warn("monitor batch insert failed ({} rows, will retry): {}", batch.size(), e.toString());
        }
    }

    private void insertBatch(List<NodeMetricSample> batch) throws SQLException {
        String sql = buildInsertSql(batch.size());
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            int idx = 1;
            for (NodeMetricSample sample : batch) {
                idx = bindRow(ps, idx, sample);
            }
            ps.executeUpdate();
        }
    }

    static String buildInsertSql(int rows) {
        StringBuilder sb = new StringBuilder("INSERT INTO rt_node_metric (")
                .append(INSERT_COLUMNS)
                .append(") VALUES ");
        String row = "(" + "?, ".repeat(ROW_PARAMS - 1) + "?)";
        for (int i = 0; i < rows; i++) {
            sb.append(i == 0 ? row : ", " + row);
        }
        // 同 (node_id, ts) 重复写（重启后时钟回拨等边角）直接忽略，不覆盖先写者
        return sb.append(" ON CONFLICT (node_id, ts) DO NOTHING").toString();
    }

    /** 绑定一行 31 列；分节缺失（null）写 NULL，不以 0 冒充。 */
    private static int bindRow(PreparedStatement ps, int idx, NodeMetricSample sample) throws SQLException {
        ps.setString(idx++, sample.nodeId());
        ps.setLong(idx++, sample.tsMillis());

        NodeMetricSample.Os os = sample.os();
        setDouble(ps, idx++, os == null ? null : os.cpuPercent());
        setDouble(ps, idx++, os == null || os.load1() < 0 ? null : os.load1());
        setDouble(ps, idx++, os == null || os.load5() < 0 ? null : os.load5());
        setDouble(ps, idx++, os == null || os.load15() < 0 ? null : os.load15());
        setLong(ps, idx++, os == null ? null : os.memTotalBytes());
        setLong(ps, idx++, os == null ? null : os.memUsedBytes());
        setLong(ps, idx++, os == null ? null : os.memAvailableBytes());
        setLong(ps, idx++, os == null || os.uptimeSeconds() < 0 ? null : os.uptimeSeconds());
        setInt(ps, idx++, os == null ? null : os.cpuCores());

        boolean hasMounts = sample.mounts() != null && !sample.mounts().isEmpty();
        setLong(ps, idx++, hasMounts ? sample.diskTotalBytes() : null);
        setLong(ps, idx++, hasMounts ? sample.diskUsedBytes() : null);

        NodeMetricSample.Io io = sample.io();
        boolean ioOk = io != null && io.available();
        setDouble(ps, idx++, ioOk ? io.readBytesPerSecond() : null);
        setDouble(ps, idx++, ioOk ? io.writeBytesPerSecond() : null);
        setDouble(ps, idx++, ioOk ? io.readIops() : null);
        setDouble(ps, idx++, ioOk ? io.writeIops() : null);
        setDouble(ps, idx++, ioOk ? io.utilPercent() : null);
        setDouble(ps, idx++, ioOk ? io.iowaitPercent() : null);

        NodeMetricSample.Net net = sample.net();
        boolean netOk = net != null && net.available();
        setDouble(ps, idx++, netOk ? net.rxBytesPerSecond() : null);
        setDouble(ps, idx++, netOk ? net.txBytesPerSecond() : null);
        setInt(ps, idx++, netOk && net.tcpEstab() >= 0 ? net.tcpEstab() : null);
        setInt(ps, idx++, netOk && net.tcpTw() >= 0 ? net.tcpTw() : null);

        NodeMetricSample.Jvm jvm = sample.jvm();
        setLong(ps, idx++, jvm == null ? null : jvm.heapUsedBytes());
        setLong(ps, idx++, jvm == null ? null : jvm.heapMaxBytes());
        setLong(ps, idx++, jvm == null ? null : jvm.gcCountDelta());
        setLong(ps, idx++, jvm == null ? null : jvm.gcTimeDeltaMs());
        setInt(ps, idx++, jvm == null ? null : jvm.threadCount());
        setLong(ps, idx++, jvm == null || jvm.openFdCount() < 0 ? null : jvm.openFdCount());
        setLong(ps, idx++, jvm == null || jvm.maxFdCount() < 0 ? null : jvm.maxFdCount());

        ps.setString(idx++, buildDetailJson(sample));
        return idx;
    }

    @Override
    public void cleanupIfDue(long nowMillis, int retentionDays) {
        if (nowMillis - lastCleanupAtMillis < CLEANUP_INTERVAL_MS && lastCleanupAtMillis != 0) {
            return;
        }
        lastCleanupAtMillis = nowMillis;
        long cutoff = nowMillis - retentionDays * 86_400_000L;
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(DELETE_BATCH_SQL)) {
            int deleted;
            long total = 0;
            do {
                ps.setString(1, self.value());
                ps.setString(2, self.value());
                ps.setLong(3, cutoff);
                ps.setInt(4, DELETE_BATCH_ROWS);
                deleted = ps.executeUpdate();
                total += deleted;
            } while (deleted >= DELETE_BATCH_ROWS);
            if (total > 0) {
                LOG.info("monitor retention cleanup: deleted {} rows older than {} days", total, retentionDays);
            }
        } catch (SQLException e) {
            LOG.warn("monitor retention cleanup failed (retry next cycle): {}", e.toString());
        }
    }

    @Override
    public List<MetricBucket> queryHistory(Collection<String> nodeIds, long fromMillis, long toMillis,
                                           long stepMillis) {
        StringBuilder sql = new StringBuilder("""
                SELECT node_id, (ts / ?) * ? AS bucket,
                       avg(cpu_percent) cpu_percent, avg(load1) load1,
                       avg(mem_total_bytes) mem_total, avg(mem_used_bytes) mem_used,
                       max(disk_total_bytes) disk_total, max(disk_used_bytes) disk_used,
                       avg(io_read_bps) io_read, avg(io_write_bps) io_write,
                       avg(io_util_percent) io_util, avg(iowait_percent) iowait,
                       avg(net_rx_bps) net_rx, avg(net_tx_bps) net_tx,
                       avg(tcp_estab) tcp_estab, avg(tcp_tw) tcp_tw,
                       avg(jvm_heap_used_bytes) heap_used, max(jvm_heap_max_bytes) heap_max,
                       sum(gc_count_delta) gc_count, sum(gc_time_delta_ms) gc_time,
                       avg(thread_count) thread_count
                FROM rt_node_metric
                WHERE ts BETWEEN ? AND ?""");
        boolean filtered = nodeIds != null && !nodeIds.isEmpty();
        if (filtered) {
            sql.append(" AND node_id IN (").append("?, ".repeat(nodeIds.size() - 1)).append("?)");
        }
        sql.append(" GROUP BY node_id, bucket ORDER BY node_id, bucket");

        List<MetricBucket> result = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int idx = 1;
            ps.setLong(idx++, stepMillis);
            ps.setLong(idx++, stepMillis);
            ps.setLong(idx++, fromMillis);
            ps.setLong(idx++, toMillis);
            if (filtered) {
                for (String nodeId : nodeIds) {
                    ps.setString(idx++, nodeId);
                }
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    result.add(new MetricBucket(
                            rs.getString("node_id"),
                            rs.getLong("bucket"),
                            getDouble(rs, "cpu_percent"),
                            getDouble(rs, "load1"),
                            getLong(rs, "mem_total"),
                            getLong(rs, "mem_used"),
                            getLong(rs, "disk_total"),
                            getLong(rs, "disk_used"),
                            getDouble(rs, "io_read"),
                            getDouble(rs, "io_write"),
                            getDouble(rs, "io_util"),
                            getDouble(rs, "iowait"),
                            getDouble(rs, "net_rx"),
                            getDouble(rs, "net_tx"),
                            getInt(rs, "tcp_estab"),
                            getInt(rs, "tcp_tw"),
                            getLong(rs, "heap_used"),
                            getLong(rs, "heap_max"),
                            getLong(rs, "gc_count"),
                            getLong(rs, "gc_time"),
                            getInt(rs, "thread_count")));
                }
            }
        } catch (SQLException e) {
            throw new com.ww.runtime.common.RuntimeFrameworkException(
                    "monitor queryHistory failed: " + e.getMessage(), e);
        }
        return result;
    }

    // ------------------------------------------------------------------
    // 工具
    // ------------------------------------------------------------------

    /**
     * 挂载点/网卡/盘速率明细 JSON（TEXT 列，展示层直读）。
     * 手写序列化：核心模块零 JSON 依赖红线；值均为数字或受控路径字符串，转义兜底。
     */
    static String buildDetailJson(NodeMetricSample sample) {
        StringBuilder sb = new StringBuilder(256);
        sb.append('{');
        appendArray(sb, "mounts", sample.mounts(), m ->
                "[" + quote(m.device()) + "," + quote(m.fsType()) + "," + quote(m.mountPoint())
                        + "," + m.totalBytes() + "," + m.usedBytes() + "]");
        sb.append(',');
        appendArray(sb, "disks", sample.io() == null ? null : sample.io().disks(), d ->
                "[" + quote(d.name()) + "," + d.readBytesPerSecond() + "," + d.writeBytesPerSecond()
                        + "," + d.utilPercent() + "]");
        sb.append(',');
        appendArray(sb, "nics", sample.net() == null ? null : sample.net().nics(), n ->
                "[" + quote(n.name()) + "," + n.rxBytesPerSecond() + "," + n.txBytesPerSecond() + "]");
        sb.append('}');
        return sb.toString();
    }

    private static <T> void appendArray(StringBuilder sb, String key, List<T> items,
                                        java.util.function.Function<T, String> mapper) {
        sb.append(quote(key)).append(":[");
        if (items != null) {
            for (int i = 0; i < items.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append(mapper.apply(items.get(i)));
            }
        }
        sb.append(']');
    }

    private static String quote(String raw) {
        if (raw == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder(raw.length() + 8);
        sb.append('"');
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.append('"').toString();
    }

    private static void setDouble(PreparedStatement ps, int idx, Double value) throws SQLException {
        if (value == null) {
            ps.setNull(idx, java.sql.Types.DOUBLE);
        } else {
            ps.setDouble(idx, value);
        }
    }

    private static void setLong(PreparedStatement ps, int idx, Long value) throws SQLException {
        if (value == null) {
            ps.setNull(idx, java.sql.Types.BIGINT);
        } else {
            ps.setLong(idx, value);
        }
    }

    private static void setInt(PreparedStatement ps, int idx, Integer value) throws SQLException {
        if (value == null) {
            ps.setNull(idx, java.sql.Types.INTEGER);
        } else {
            ps.setInt(idx, value);
        }
    }

    private static Double getDouble(ResultSet rs, String column) throws SQLException {
        double v = rs.getDouble(column);
        return rs.wasNull() ? null : v;
    }

    private static Long getLong(ResultSet rs, String column) throws SQLException {
        long v = rs.getLong(column);
        return rs.wasNull() ? null : v;
    }

    private static Integer getInt(ResultSet rs, String column) throws SQLException {
        double v = rs.getDouble(column);
        return rs.wasNull() ? null : (int) Math.round(v);
    }
}
