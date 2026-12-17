package com.ww.runtime.server.log;

import com.ww.runtime.common.NodeId;
import com.ww.runtime.log.DbLogAppender;
import com.ww.runtime.log.LogBuffer;
import com.ww.runtime.log.LogBus;
import com.ww.runtime.log.LogRecord;
import com.ww.runtime.server.RuntimeProperties;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 日志批量落库 + 实时广播线程：从 {@link LogBuffer} 批量取出日志，
 * 落库到 {@code rt_log}（jdbc 模式）并广播给 {@link LogBus} 订阅者。
 *
 * <p>单守护线程循环：阻塞等待至多 {@code flush-interval-ms} 取第一批，随后尽量凑满
 * {@code batch-size} 条。落库完成后把本批日志提交给<b>独立广播线程</b>。</p>
 *
 * <p><b>落库与广播解耦</b>：{@link LogBus#publish} 会同步调用每个 SSE 订阅者的
 * {@code emitter.send()}，慢客户端（不读取但仍保持 TCP）可能长时间阻塞。旧实现在
 * batch-writer 线程内直接广播，导致该线程无法继续消费 LogBuffer，队列填满后新日志
 * 被丢弃——实时订阅反过来拖垮日志持久化。现改为有界队列 + 单广播线程，队列满时
 * 丢弃最旧的<b>实时帧</b>（日志已落库，不丢持久化数据），落库线程永不被订阅者阻塞。</p>
 *
 * <p>{@code runtime.log.enabled=false} 时线程仍消费队列但跳过落库，避免队列无限堆积；
 * memory 模式（无 DataSource）同样跳过落库仅广播。</p>
 *
 * <p><b>防死循环</b>：落库期间 {@link DbLogAppender#setSuppressed(boolean)} 抑制本线程采集，
 * 打断「写库 → SQL 日志 → 采集 → 再写库」循环；广播阶段不抑制（不做 SQL，
 * batch-writer 线程自身日志由线程名过滤兜底）。</p>
 */
@Service
public class RuntimeLogBatchWriter {

    private static final Logger log = LoggerFactory.getLogger(RuntimeLogBatchWriter.class);

    /** 待广播批次上限；超限丢弃最旧实时帧（日志本体已落库，不丢数据）。 */
    private static final int BROADCAST_QUEUE_CAPACITY = 64;

    private final ObjectProvider<DataSource> dataSource;
    private final LogBus logBus;
    private final NodeId self;
    private final RuntimeProperties props;

    private volatile JdbcLogStore logStore;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile Thread workerThread;

    /** 独立广播执行器：单线程保证同一批日志对所有订阅者的顺序一致。 */
    private final ThreadPoolExecutor broadcaster = new ThreadPoolExecutor(
            1, 1, 0L, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(BROADCAST_QUEUE_CAPACITY),
            r -> {
                Thread t = new Thread(r, "log-sse-broadcaster");
                t.setDaemon(true);
                return t;
            },
            new ThreadPoolExecutor.DiscardOldestPolicy());

    public RuntimeLogBatchWriter(ObjectProvider<DataSource> dataSource,
                                 LogBus logBus,
                                 NodeId self,
                                 RuntimeProperties props) {
        this.dataSource = dataSource;
        this.logBus = logBus;
        this.self = self;
        this.props = props;
    }

    @PostConstruct
    public void start() {
        RuntimeProperties.Log cfg = props.log();
        LogBuffer.configure(cfg.queueCapacity());
        DbLogAppender.setNodeKey(self.value());

        DataSource ds = dataSource.getIfAvailable();
        if (ds != null) {
            logStore = new JdbcLogStore(ds);
        }

        running.set(true);
        workerThread = Thread.ofPlatform().daemon(true)
                .name("log-batch-writer")
                .start(this::runLoop);
        log.info("runtime log batch writer started: enabled={}, persist={}, batchSize={}, flushIntervalMs={}, queueCapacity={}",
                cfg.enabled(), logStore != null, cfg.batchSize(), cfg.flushIntervalMs(), cfg.queueCapacity());
    }

    private void runLoop() {
        RuntimeProperties.Log cfg = props.log();
        while (running.get()) {
            List<LogRecord> batch = LogBuffer.pollBatch(cfg.batchSize(), cfg.flushIntervalMs());
            if (batch.isEmpty()) {
                continue;
            }
            if (cfg.enabled() && logStore != null) {
                try {
                    persist(batch);
                } catch (Exception e) {
                    log.warn("runtime log persist failed, dropping {} records: {}", batch.size(), e.getMessage());
                }
            }
            // 只入队、不等待：慢 SSE 订阅者不得阻塞落库线程的下一轮消费
            if (logBus.subscriberCount() > 0) {
                broadcaster.execute(() -> publishQuietly(batch));
            }
        }
        // 停机前尽量刷出剩余日志
        drainRemaining();
    }

    private void publishQuietly(List<LogRecord> batch) {
        try {
            logBus.publish(batch);
        } catch (Exception e) {
            log.debug("runtime log publish failed: {}", e.getMessage());
        }
    }

    /** 批量落库；期间抑制本线程日志采集，防写库自引用循环。 */
    private void persist(List<LogRecord> batch) {
        DbLogAppender.setSuppressed(true);
        try {
            logStore.batchInsert(batch);
        } finally {
            DbLogAppender.setSuppressed(false);
        }
    }

    /** 停机时非阻塞 drain 剩余日志并落库。 */
    private void drainRemaining() {
        RuntimeProperties.Log cfg = props.log();
        List<LogRecord> remaining = LogBuffer.pollBatch(Integer.MAX_VALUE, 0);
        while (!remaining.isEmpty()) {
            if (cfg.enabled() && logStore != null) {
                try {
                    persist(remaining);
                } catch (Exception e) {
                    log.warn("runtime log drain on stop failed, dropping {} records: {}", remaining.size(), e.getMessage());
                }
            }
            try {
                logBus.publish(remaining);
            } catch (Exception ignore) {
                // 停机阶段订阅者可能已关闭
            }
            remaining = LogBuffer.pollBatch(Integer.MAX_VALUE, 0);
        }
    }

    @PreDestroy
    public void stop() {
        running.set(false);
        Thread t = workerThread;
        if (t != null) {
            t.interrupt();
            try {
                t.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        broadcaster.shutdown(); // 已入队的实时帧继续播完，不再接收新批次
        log.info("runtime log batch writer stopped, total dropped {}", LogBuffer.droppedCount());
    }
}
