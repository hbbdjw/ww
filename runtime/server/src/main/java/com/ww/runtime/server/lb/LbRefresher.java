package com.ww.runtime.server.lb;

import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.ww.runtime.lb.LbConfig;
import com.ww.runtime.lb.LbConfigStore;

/**
 * LB 配置与节点视图的轻量定时刷新（纯本地缓存/共享库轮询，非网络探测）。
 *
 * <ul>
 *   <li>每 {@code nodeViewRefreshMs}（默认 1s）经 {@link NodeRegistryLbDirectory#refresh()}
 *       刷新 ACTIVE 节点快照；</li>
 *   <li>每 {@code configRefreshMs}（默认 3s）从 {@link LbConfigStore} 拉取最新配置，
 *       原子发布给选择器与过滤器（含 PathPattern 重建）；</li>
 *   <li>{@link #refreshNow()} 供管理端点 PUT 成功后立即刷新本机；</li>
 *   <li>刷新周期本身可热更：配置发布时若周期变化，取消旧任务并按新周期重新排定，
 *       避免「PUT 返回成功、GET 显示新值，但调度周期仍是启动时的旧值」。</li>
 * </ul>
 */
public final class LbRefresher {

    private static final Logger LOG = LoggerFactory.getLogger(LbRefresher.class);

    /** 周期下限：防止误配 0/负值把单线程调度器打成忙循环。 */
    private static final long MIN_CONFIG_PERIOD_MS = 500L;
    private static final long MIN_NODE_PERIOD_MS = 200L;

    private final LbConfigStore store;
    private final NodeRegistryLbDirectory directory;
    private final LbProxyFilter filter;

    private ScheduledExecutorService executor;
    private ScheduledFuture<?> configTask;
    private ScheduledFuture<?> nodeTask;
    private long currentConfigPeriod;
    private long currentNodePeriod;

    public LbRefresher(LbConfigStore store,
                       NodeRegistryLbDirectory directory,
                       LbProxyFilter filter) {
        this.store = Objects.requireNonNull(store, "store");
        this.directory = Objects.requireNonNull(directory, "directory");
        this.filter = Objects.requireNonNull(filter, "filter");
    }

    /** 启动：立即加载一次配置与节点视图，再排定两个守护周期任务。 */
    public synchronized void start() {
        if (executor != null) {
            return;
        }
        LbConfig initial = store.get();
        filter.acceptConfig(initial); // 单一配置通道：过滤器内部同步给选择器
        directory.refresh();

        ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "rt-lb-refresher");
            t.setDaemon(true);
            return t;
        });
        executor = exec;
        currentConfigPeriod = Math.max(MIN_CONFIG_PERIOD_MS, initial.configRefreshMs());
        currentNodePeriod = Math.max(MIN_NODE_PERIOD_MS, initial.nodeViewRefreshMs());
        configTask = exec.scheduleAtFixedRate(this::safeRefreshConfig,
                currentConfigPeriod, currentConfigPeriod, TimeUnit.MILLISECONDS);
        nodeTask = exec.scheduleAtFixedRate(this::safeRefreshNodes,
                currentNodePeriod, currentNodePeriod, TimeUnit.MILLISECONDS);
        LOG.info("lb refresher started: configRefreshMs={}, nodeViewRefreshMs={}",
                currentConfigPeriod, currentNodePeriod);
    }

    /** 停机：守护线程立即退出（start/stop 幂等）。 */
    public synchronized void stop() {
        if (executor == null) {
            return;
        }
        if (configTask != null) {
            configTask.cancel(false);
            configTask = null;
        }
        if (nodeTask != null) {
            nodeTask.cancel(false);
            nodeTask = null;
        }
        executor.shutdownNow();
        executor = null;
    }

    /** 立即从存储刷新一次配置（管理写后调用）；失败返回 false 由调用方决定提示。 */
    public boolean refreshNow() {
        try {
            publish(store.get());
            return true;
        } catch (RuntimeException e) {
            LOG.warn("lb config immediate refresh failed: {}", e.getMessage());
            return false;
        }
    }

    private void safeRefreshConfig() {
        try {
            publish(store.get());
        } catch (RuntimeException e) {
            LOG.warn("lb config refresh failed (keeping last good config): {}", e.getMessage());
        }
    }

    private void safeRefreshNodes() {
        try {
            directory.refresh();
        } catch (RuntimeException e) {
            LOG.warn("lb node view refresh failed (keeping last snapshot): {}", e.getMessage());
        }
    }

    private void publish(LbConfig config) {
        filter.acceptConfig(config); // 先让新配置生效，再调整调度周期
        rescheduleIfChanged(config);
    }

    /**
     * 周期热更：仅在配置中的周期值确实变化时替换调度任务。
     * <p>本方法可能由刷新任务自身调用——{@code cancel(false)} 不会中断当前正在执行的
     * 这一轮，只会取消后续排定，因此新旧任务不会重叠执行。</p>
     */
    private synchronized void rescheduleIfChanged(LbConfig config) {
        ScheduledExecutorService exec = executor;
        if (exec == null || exec.isShutdown()) {
            return; // start() 之前只发布配置，不排定任务
        }
        long configPeriod = Math.max(MIN_CONFIG_PERIOD_MS, config.configRefreshMs());
        long nodePeriod = Math.max(MIN_NODE_PERIOD_MS, config.nodeViewRefreshMs());
        if (configPeriod != currentConfigPeriod) {
            if (configTask != null) {
                configTask.cancel(false);
            }
            try {
                configTask = exec.scheduleAtFixedRate(this::safeRefreshConfig,
                        configPeriod, configPeriod, TimeUnit.MILLISECONDS);
                currentConfigPeriod = configPeriod;
                LOG.info("lb config refresh period updated to {}ms", configPeriod);
            } catch (RuntimeException e) {
                LOG.warn("lb config period update failed (keeping {}ms): {}", currentConfigPeriod, e.getMessage());
            }
        }
        if (nodePeriod != currentNodePeriod) {
            if (nodeTask != null) {
                nodeTask.cancel(false);
            }
            try {
                nodeTask = exec.scheduleAtFixedRate(this::safeRefreshNodes,
                        nodePeriod, nodePeriod, TimeUnit.MILLISECONDS);
                currentNodePeriod = nodePeriod;
                LOG.info("lb node view refresh period updated to {}ms", nodePeriod);
            } catch (RuntimeException e) {
                LOG.warn("lb node period update failed (keeping {}ms): {}", currentNodePeriod, e.getMessage());
            }
        }
    }
}
