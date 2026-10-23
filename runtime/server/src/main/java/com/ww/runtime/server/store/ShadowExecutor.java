package com.ww.runtime.server.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 影子写执行器：单线程 + 有界队列，串行重放主写操作到 Raft 影子 store。
 *
 * <p>单线程保证影子侧命令顺序与主侧提交顺序一致（CAS/版本语义可比的前提）；
 * 队列满即丢弃并计数（影子链路绝不反压主链路）。</p>
 */
public final class ShadowExecutor implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ShadowExecutor.class);

    private final ThreadPoolExecutor executor;
    private final AtomicLong submitted = new AtomicLong();
    private final AtomicLong applied = new AtomicLong();
    private final AtomicLong discarded = new AtomicLong();
    private final AtomicLong mismatched = new AtomicLong();
    private final AtomicLong errored = new AtomicLong();

    public ShadowExecutor(int queueCapacity) {
        this.executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(Math.max(1, queueCapacity)),
                runnable -> {
                    Thread thread = new Thread(runnable, "rt-shadow-writer");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /** 提交一个影子任务；队列满则丢弃计数，不阻塞调用线程。 */
    public void submit(String operation, Runnable task) {
        submitted.incrementAndGet();
        try {
            executor.execute(() -> {
                try {
                    task.run();
                    applied.incrementAndGet();
                } catch (Throwable t) {
                    errored.incrementAndGet();
                    LOG.warn("shadow write failed: op={} err={}", operation, t.toString());
                }
            });
        } catch (RejectedExecutionException e) {
            long total = discarded.incrementAndGet();
            if (total == 1 || total % 1000 == 0) {
                LOG.warn("shadow queue full, discarded {} tasks so far (op={})", total, operation);
            }
        }
    }

    public void recordMismatch(String detail) {
        long total = mismatched.incrementAndGet();
        LOG.warn("shadow write result mismatch #{}: {}", total, detail);
    }

    public Map<String, Long> counters() {
        Map<String, Long> out = new LinkedHashMap<>();
        out.put("submitted", submitted.get());
        out.put("applied", applied.get());
        out.put("discarded", discarded.get());
        out.put("mismatched", mismatched.get());
        out.put("errored", errored.get());
        out.put("queueSize", (long) executor.getQueue().size());
        return out;
    }

    @Override
    public void close() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
