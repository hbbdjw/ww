package com.ww.runtime.consensus;

/**
 * 共识层传输级失败（无 leader、超时、RPC 异常等）：命令是否已提交未知。
 * 与 CAS 级失败（ResultEnvelope.ok=false，确定性未生效）严格区分。
 */
public class ConsensusException extends RuntimeException {

    public ConsensusException(String message, Throwable cause) {
        super(message, cause);
    }
}
