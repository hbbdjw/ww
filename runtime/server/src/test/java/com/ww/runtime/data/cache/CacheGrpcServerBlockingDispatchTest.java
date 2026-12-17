package com.ww.runtime.data.cache;

import com.ww.runtime.data.cache.engine.Codec;
import com.ww.runtime.proto.CacheCommandReqP;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * BUG-013 阶段二：阻塞命令识别（决定是否转交专用阻塞池）。
 *
 * <p>只有 XREAD / XREADGROUP 且 BLOCK > 0 才异步派发；BLOCK 0、负数、缺失 BLOCK
 * 以及其它命令一律就地执行，避免把快速命令挪到额外线程池而引入调度开销。</p>
 */
class CacheGrpcServerBlockingDispatchTest {

    private static CacheCommandReqP req(String command, List<Object> args) {
        return CacheCommandReqP.newBuilder()
                .setCommand(command)
                .setPayload(ByteString.copyFrom(Codec.encodeValue(args)))
                .build();
    }

    @Test
    void xreadWithBlockIsBlocking() {
        assertThat(CacheGrpcServer.isBlockingCommand(
                req("XREAD", List.of("BLOCK", "500", "STREAMS", "k", "0")))).isTrue();
        assertThat(CacheGrpcServer.isBlockingCommand(
                req("xread", List.of("COUNT", "10", "BLOCK", 1000, "STREAMS", "k", "$")))).isTrue();
    }

    @Test
    void xreadgroupWithBlockIsBlocking() {
        assertThat(CacheGrpcServer.isBlockingCommand(
                req("XREADGROUP", List.of("GROUP", "g", "c", "BLOCK", "5000", "STREAMS", "k", ">"))))
                .isTrue();
    }

    @Test
    void nonBlockingOrOtherCommandsAreInline() {
        // 无 BLOCK
        assertThat(CacheGrpcServer.isBlockingCommand(
                req("XREAD", List.of("STREAMS", "k", "0")))).isFalse();
        // BLOCK 0 / 负数 → 非阻塞语义
        assertThat(CacheGrpcServer.isBlockingCommand(
                req("XREAD", List.of("BLOCK", "0", "STREAMS", "k", "0")))).isFalse();
        assertThat(CacheGrpcServer.isBlockingCommand(
                req("XREAD", List.of("BLOCK", "-1", "STREAMS", "k", "0")))).isFalse();
        // 其它命令即使参数里出现 BLOCK 字样也不转交
        assertThat(CacheGrpcServer.isBlockingCommand(
                req("GET", List.of("BLOCK", "500")))).isFalse();
        assertThat(CacheGrpcServer.isBlockingCommand(req("XADD", List.of("k", "*", "f", "v")))).isFalse();
        // 空 payload / null 命令
        assertThat(CacheGrpcServer.isBlockingCommand(
                CacheCommandReqP.newBuilder().setCommand("XREAD").build())).isFalse();
        assertThat(CacheGrpcServer.isBlockingCommand(
                CacheCommandReqP.newBuilder().build())).isFalse();
    }
}
