package com.ww.runtime.consensus;

import com.ww.runtime.common.Clock;

/**
 * 命令时钟：apply 每条命令前由状态机设置为该命令携带的 propose 时刻墙钟，
 * 各 InMemory store 内部的取时（updatedAtMillis 等）一律经此，保证所有副本
 * apply 同一日志得到逐字节一致的状态（Raft 状态机确定性铁律）。
 *
 * <p>写路径仅在 Ratis 状态机 apply 线程内调用（applyTransaction 串行执行），
 * volatile 读供并发查询安全。</p>
 */
public final class CommandClock implements Clock {

    private volatile long nowMillis;

    public void setNowMillis(long nowMillis) {
        this.nowMillis = nowMillis;
    }

    @Override
    public long nowMillis() {
        return nowMillis;
    }
}
