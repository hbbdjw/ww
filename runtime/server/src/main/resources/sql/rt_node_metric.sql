-- runtime-monitor 模块 DDL（PostgreSQL）
-- 全部使用 CREATE TABLE IF NOT EXISTS，可由 MonitorSchema.bootstrap 幂等执行。

-- 节点指标时序表（宽表：每节点每采样一行；分节缺失写 NULL，不以 0 冒充）。
-- PK (node_id, ts)：天然去重（ON CONFLICT DO NOTHING）+ 历史查询/过期清理的
-- (node_id, ts) 索引范围扫描；容量红线由 retention-days 清理保证。
CREATE TABLE IF NOT EXISTS rt_node_metric (
    node_id             VARCHAR(64) NOT NULL,
    ts                  BIGINT      NOT NULL,
    cpu_percent         DOUBLE PRECISION,
    load1               DOUBLE PRECISION,
    load5               DOUBLE PRECISION,
    load15              DOUBLE PRECISION,
    mem_total_bytes     BIGINT,
    mem_used_bytes      BIGINT,
    mem_available_bytes BIGINT,
    uptime_seconds      BIGINT,
    cpu_cores           INT,
    disk_total_bytes    BIGINT,
    disk_used_bytes     BIGINT,
    io_read_bps         DOUBLE PRECISION,
    io_write_bps        DOUBLE PRECISION,
    io_read_iops        DOUBLE PRECISION,
    io_write_iops       DOUBLE PRECISION,
    io_util_percent     DOUBLE PRECISION,
    iowait_percent      DOUBLE PRECISION,
    net_rx_bps          DOUBLE PRECISION,
    net_tx_bps          DOUBLE PRECISION,
    tcp_estab           INT,
    tcp_tw              INT,
    jvm_heap_used_bytes BIGINT,
    jvm_heap_max_bytes  BIGINT,
    gc_count_delta      BIGINT,
    gc_time_delta_ms    BIGINT,
    thread_count        INT,
    fd_count            BIGINT,
    fd_max              BIGINT,
    detail_json         TEXT,
    PRIMARY KEY (node_id, ts)
);
