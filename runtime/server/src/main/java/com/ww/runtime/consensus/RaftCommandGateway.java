package com.ww.runtime.consensus;

import com.ww.runtime.proto.consensus.CommandEnvelope;
import com.ww.runtime.proto.consensus.ResultEnvelope;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;

import java.io.IOException;
import java.util.Objects;

/**
 * 命令网关：把 {@link CommandEnvelope} 同步提交到 Raft 组并解出 {@link ResultEnvelope}。
 *
 * <p>幂等性：共享单一长生命周期 {@link RaftClient}，Ratis 客户端重试沿用同一
 * callId，leader 侧 RetryCache 去重——传输级重试不会导致命令重复 apply。</p>
 *
 * <p>失败语义分两层：状态机 CAS 失败 = ResultEnvelope(ok=false)（已提交、确定性）；
 * 传输/协议失败 = 抛 {@link ConsensusException}（提交与否未知，重试由调用方决策，
 * 幂等性由 RetryCache 保证）。</p>
 */
public final class RaftCommandGateway {

    private final RaftClient client;

    public RaftCommandGateway(RaftClient client) {
        this.client = Objects.requireNonNull(client, "client");
    }

    public ResultEnvelope send(CommandEnvelope command) {
        Objects.requireNonNull(command, "command");
        RaftClientReply reply;
        try {
            reply = client.io().send(Message.valueOf(ByteString.copyFrom(command.toByteArray())));
        } catch (IOException e) {
            throw new ConsensusException("raft send failed: " + e, e);
        }
        return decode(reply);
    }

    /** 线性一致读（ReadIndex 语义）；当前读路径走本地副本，此通道保留给强读需求。 */
    public ResultEnvelope sendReadOnly(CommandEnvelope command) {
        Objects.requireNonNull(command, "command");
        RaftClientReply reply;
        try {
            reply = client.io().sendReadOnly(Message.valueOf(ByteString.copyFrom(command.toByteArray())));
        } catch (IOException e) {
            throw new ConsensusException("raft read-only send failed: " + e, e);
        }
        return decode(reply);
    }

    private static ResultEnvelope decode(RaftClientReply reply) {
        if (!reply.isSuccess()) {
            throw new ConsensusException("raft command not applied: "
                    + (reply.getException() != null ? reply.getException() : "unknown"),
                    reply.getException());
        }
        Message message = reply.getMessage();
        if (message == null || message.getContent() == null || message.getContent().isEmpty()) {
            throw new ConsensusException("raft reply without state machine result", null);
        }
        try {
            return ResultEnvelope.parseFrom(message.getContent().toByteArray());
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            throw new ConsensusException("cannot decode ResultEnvelope", e);
        }
    }
}
