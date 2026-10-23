package com.ww.runtime.consensus.impl;

import com.ww.runtime.common.Clock;
import com.ww.runtime.consensus.ControlPlaneStateMachine;

import java.util.Objects;

/**
 * Raft*Store 公共骨架：写经 {@link CommandSink} 走共识，读走本地状态机副本。
 *
 * <p>propose 时刻墙钟由调用侧 {@link Clock} 取值并随命令入日志——
 * 各副本 apply 使用命令内时间戳，确定性不受提交节点时钟影响。</p>
 */
abstract class AbstractRaftStore {

    protected final ControlPlaneStateMachine stateMachine;
    protected final CommandSink sink;
    protected final Clock clock;

    protected AbstractRaftStore(ControlPlaneStateMachine stateMachine, CommandSink sink, Clock clock) {
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.sink = Objects.requireNonNull(sink, "sink");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    protected long now() {
        return clock.nowMillis();
    }
}
