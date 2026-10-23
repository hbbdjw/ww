package com.ww.runtime.cluster;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * 进程内 {@link ClusterConfigStore}（memory 模式与单测）：语义与 JDBC 实现一致——
 * 乐观锁冲突返回 false，不重试。配置写是低频操作，直接整体加锁换实现清晰。
 */
public final class InMemoryClusterConfigStore implements ClusterConfigStore {

    private final Map<String, Entry> entries = new HashMap<>();

    @Override
    public synchronized Optional<Entry> get(String key) {
        return Optional.ofNullable(entries.get(key));
    }

    @Override
    public synchronized long versionOf(String key) {
        Entry entry = entries.get(key);
        return entry == null ? 0L : entry.version();
    }

    @Override
    public synchronized boolean putIfVersion(String key, String value, long expectedVersion) {
        Objects.requireNonNull(value, "value");
        Entry current = entries.get(key);
        if (expectedVersion == 0L) {
            if (current != null) {
                return false; // 期望不存在但已存在：版本冲突
            }
            entries.put(key, new Entry(value, 1L));
            return true;
        }
        if (current == null || current.version() != expectedVersion) {
            return false;
        }
        entries.put(key, new Entry(value, current.version() + 1));
        return true;
    }

    @Override
    public synchronized boolean deleteIfVersion(String key, long expectedVersion) {
        Entry current = entries.get(key);
        if (current == null || current.version() != expectedVersion) {
            return false;
        }
        entries.remove(key);
        return true;
    }

    /** 快照 dump 用：全部配置项副本。 */
    public synchronized Map<String, Entry> entries() {
        return Map.copyOf(entries);
    }

    /** 快照恢复专用：原样写入（保留 version，绕过乐观锁）。 */
    public synchronized void restoreEntry(String key, String value, long version) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        entries.put(key, new Entry(value, version));
    }
}
