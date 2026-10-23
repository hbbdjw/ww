package com.ww.runtime.consensus.impl;

import com.ww.runtime.consensus.ConsensusException;
import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.ResultEnvelope;

/**
 * 命令提交抽象：生产为 RaftCommandGateway（经 Raft 组共识），
 * 测试可直连状态机 apply。Raft*Store 一律经此写入口。
 */
public interface CommandSink {

    ResultEnvelope send(CommandEnvelope command);

    /** 提交并要求成功：CAS/校验失败按语义还原为对应异常。 */
    default void submit(CommandEnvelope command) {
        ResultEnvelope result = send(command);
        if (!result.getOk()) {
            throw ConsensusFailures.decode(result);
        }
    }

    /** 提交并返回 CAS 布尔结果：ok=false 且 message 空 = 前置条件不满足；有 message = apply 异常，还原抛出。 */
    default boolean submitCas(CommandEnvelope command) {
        ResultEnvelope result = send(command);
        if (result.getOk()) {
            return true;
        }
        if (result.getMessage().isEmpty()) {
            return false;
        }
        throw ConsensusFailures.decode(result);
    }
}

/** CAS 失败与异常失败的判别、异常还原。 */
final class ConsensusFailures {

    private ConsensusFailures() {
    }

    static RuntimeException decode(ResultEnvelope result) {
        String message = result.getMessage();
        if (message.startsWith("IllegalStateTransitionException")) {
            // 原异常的 from/to 未随结果传输（调用方按类型捕获，detail 保留原文）
            return new com.ww.runtime.common.IllegalStateTransitionException("?", "?", strip(message));
        }
        if (message.startsWith("MigrationException")) {
            return new com.ww.runtime.common.MigrationException(strip(message));
        }
        if (message.startsWith("IllegalArgumentException")) {
            return new IllegalArgumentException(strip(message));
        }
        if (message.startsWith("RuntimeFrameworkException")) {
            return new com.ww.runtime.common.RuntimeFrameworkException(strip(message));
        }
        return new ConsensusException("state machine rejected command: " + message, null);
    }

    private static String strip(String message) {
        int colon = message.indexOf(':');
        return colon < 0 ? message : message.substring(colon + 1).trim();
    }
}
