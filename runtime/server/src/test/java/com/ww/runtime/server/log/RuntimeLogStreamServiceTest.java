package com.ww.runtime.server.log;

import com.ww.runtime.log.LogBus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 日志 SSE 连接治理回归：订阅数有界、连接不再无限超时。
 *
 * <p>无界 SseEmitter(0L) + 无上限 emitters 会让异常客户端永久占用内存，
 * 并在广播线程内阻塞其它订阅者；配额与有限超时为此设立下限防线。</p>
 */
@DisplayName("日志 SSE 订阅配额与超时")
class RuntimeLogStreamServiceTest {

    @Test
    void subscriberCountIsBounded() {
        LogBus bus = new LogBus();
        RuntimeLogStreamService service = new RuntimeLogStreamService(bus, new ObjectMapper());
        try {
            for (int i = 0; i < 64; i++) {
                service.subscribe(null, null, null, null);
            }
            assertThat(service.subscriberCount()).isEqualTo(64);
            assertThat(bus.subscriberCount()).isEqualTo(64);

            assertThatThrownBy(() -> service.subscribe(null, null, null, null))
                    .isInstanceOf(ResponseStatusException.class)
                    .hasMessageContaining("too many log SSE subscribers");
        } finally {
            service.stop();
        }
        assertThat(bus.subscriberCount()).isZero();
    }

    @Test
    void emitterHasFiniteTimeout() {
        LogBus bus = new LogBus();
        RuntimeLogStreamService service = new RuntimeLogStreamService(bus, new ObjectMapper());
        try {
            var emitter = service.subscribe(null, null, null, null);
            assertThat(emitter.getTimeout()).isGreaterThan(0L);
        } finally {
            service.stop();
        }
    }
}
