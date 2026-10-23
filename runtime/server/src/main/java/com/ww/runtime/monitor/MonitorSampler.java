package com.ww.runtime.monitor;

import com.ww.runtime.common.Clock;
import com.ww.runtime.common.NodeId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 节点指标采样器：单 daemon 线程、固定 1s tick，采样/配置轮询/落库刷盘/保留清理
 * 全部挂在同一 tick 上（每节点仅这一条线程）。
 *
 * <p>tick 内以"距上次采样是否超过 interval"判定而非固定速率——动态配置把
 * interval 改了，下一 tick 自然按新周期采样，无需重建调度。</p>
 *
 * <p>容错红线：tick 整体吞异常（采集器/存储抖动绝不杀循环）；动态配置加载失败
 * 保留旧配置；{@code enabled=false} 时只剩每秒一次的空判定。</p>
 */
public final class MonitorSampler {

    private static final Logger LOG = LoggerFactory.getLogger(MonitorSampler.class);

    /** 调度粒度：所有周期（采样/轮询/刷盘）都是它的整数倍语义。 */
    private static final long TICK_MS = 1000;

    private final NodeId self;
    private final MonitorConfigSource configSource; // null = 无动态配置（纯启动值）
    private final OsCollector osCollector;
    private final IoCollector ioCollector;
    private final NetCollector netCollector;
    private final JvmCollector jvmCollector;
    private final MonitorStore store;
    private final Clock clock;

    private volatile MonitorConfig config;
    private final AtomicReference<NodeMetricSample> latest = new AtomicReference<>();
    private volatile long lastSampleAtMillis;
    private volatile long lastConfigPollAtMillis;

    private ScheduledExecutorService executor;

    public MonitorSampler(NodeId self,
                          MonitorConfig initialConfig,
                          MonitorConfigSource configSource,
                          OsCollector osCollector,
                          IoCollector ioCollector,
                          NetCollector netCollector,
                          JvmCollector jvmCollector,
                          MonitorStore store,
                          Clock clock) {
        this.self = Objects.requireNonNull(self, "self");
        this.config = Objects.requireNonNull(initialConfig, "initialConfig");
        this.configSource = configSource;
        this.osCollector = Objects.requireNonNull(osCollector, "osCollector");
        this.ioCollector = Objects.requireNonNull(ioCollector, "ioCollector");
        this.netCollector = Objects.requireNonNull(netCollector, "netCollector");
        this.jvmCollector = Objects.requireNonNull(jvmCollector, "jvmCollector");
        this.store = Objects.requireNonNull(store, "store");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public synchronized void start() {
        if (executor != null) {
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "monitor-sampler");
            t.setDaemon(true);
            return t;
        });
        executor.scheduleWithFixedDelay(this::tick, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
        LOG.info("monitor sampler started: interval={}s retention={}d",
                config.intervalSeconds(), config.retentionDays());
    }

    public synchronized void stop() {
        if (executor == null) {
            return;
        }
        executor.shutdownNow();
        executor = null;
    }

    /** 最新一帧样本（SSE 聚合与 snapshot 端点的数据源）；未采过样返回 empty。 */
    public Optional<NodeMetricSample> latest() {
        return Optional.ofNullable(latest.get());
    }

    /** 当前生效配置（热更新后即为新值）。 */
    public MonitorConfig config() {
        return config;
    }

    private void tick() {
        try {
            long now = clock.nowMillis();
            pollConfigIfNeeded(now);
            MonitorConfig c = this.config;
            // 关闭时仍刷残留缓冲 + 跑保留清理：停采不欠账、不清库等于永久占库
            store.flushIfDue(now, c.batchSize(), c.flushIntervalMs());
            store.cleanupIfDue(now, c.retentionDays());
            if (!c.enabled()) {
                return;
            }
            if (now - lastSampleAtMillis < c.intervalSeconds() * 1000L) {
                return;
            }
            lastSampleAtMillis = now;
            NodeMetricSample sample = sampleOnce(c);
            latest.set(sample);
            store.offer(sample, c.batchSize());
        } catch (Throwable t) {
            LOG.warn("monitor sampler tick failed (loop survives): {}", t.toString());
        }
    }

    private void pollConfigIfNeeded(long now) {
        if (configSource == null) {
            return;
        }
        if (now - lastConfigPollAtMillis < config.configPollMs()) {
            return;
        }
        lastConfigPollAtMillis = now;
        try {
            MonitorConfig loaded = configSource.load();
            if (!loaded.equals(this.config)) {
                LOG.info("monitor config hot-updated from source: {} -> {}", this.config, loaded);
                this.config = loaded;
            }
        } catch (Exception e) {
            // 配置源抖动：保留当前配置继续跑，坏配置打不挂采集
            LOG.warn("monitor config poll failed, keeping current config: {}", e.getMessage());
        }
    }

    private NodeMetricSample sampleOnce(MonitorConfig c) {
        MonitorConfig.Collectors on = c.collectors();
        long ts = clock.nowMillis();

        NodeMetricSample.Os os = null;
        List<NodeMetricSample.Mount> mounts = null;
        if (on.os()) {
            try {
                os = osCollector.collect();
                mounts = osCollector.collectMounts(c.diskMounts());
            } catch (RuntimeException e) {
                LOG.warn("os collector failed: {}", e.toString());
            }
        }
        NodeMetricSample.Io io = on.io() ? guard(ioCollector::collect, "io collector") : null;
        NodeMetricSample.Net net = on.net() ? guard(netCollector::collect, "net collector") : null;
        NodeMetricSample.Jvm jvm = on.jvm() ? guard(jvmCollector::collect, "jvm collector") : null;

        return new NodeMetricSample(self.value(), ts, os, mounts, io, net, jvm);
    }

    /** 单采集器失败降级为该分节缺失（null），不拖垮整帧。 */
    private static <T> T guard(java.util.function.Supplier<T> supplier, String what) {
        try {
            return supplier.get();
        } catch (RuntimeException e) {
            LOG.warn("{} failed: {}", what, e.toString());
            return null;
        }
    }
}
