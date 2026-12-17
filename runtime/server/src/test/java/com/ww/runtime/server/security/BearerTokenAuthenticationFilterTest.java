package com.ww.runtime.server.security;

import com.ww.runtime.common.RuntimeFrameworkException;
import com.ww.runtime.server.RuntimeProperties;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 鉴权过滤器错误语义：传输层失败 → 503（可重试），会话缺失 → 继续链路（最终 401）。
 *
 * <p>回归点：会话滑动续期的 gRPC PUT 被取消时，旧实现让整个请求 fail-closed 成 401，
 * 客户端会误判登录失效；现在续期失败被吞掉，只有真正读不到会话才影响鉴权。</p>
 */
class BearerTokenAuthenticationFilterTest {

    private static AuthSessionService serviceWith(FailingCache cache) {
        RuntimeProperties props = new RuntimeProperties(
                new RuntimeProperties.Node("node-1", "localhost", 0, 1.0, ""),
                "memory", 1000, 3, 6, 3.0, 8.0, 2, 200, 3, 100L, 0L,
                null, 4096, 1, 0.1, 30000, 30000, 12000L, 1, false, true,
                null, null, null, null,
                new RuntimeProperties.Security(30, 10), null, null, null, null, null);
        return new AuthSessionService(cache, new InMemoryRbacStore(), props);
    }

    private static MockHttpServletRequest requestWithToken(String token) {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/cache/k1");
        req.addHeader(HttpHeaders.AUTHORIZATION, "Bearer " + token);
        return req;
    }

    @Test
    void transportFailureMapsTo503WithRetryAfter() throws Exception {
        FailingCache cache = new FailingCache();
        AuthSessionService sessions = serviceWith(cache);
        String token = sessions.createSession(new AuthSessionService.SessionInfo(
                1, "alice", "爱丽丝", 0, 100L));
        cache.failSession = true;   // 后续 resolve 读取失败

        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();
        new BearerTokenAuthenticationFilter(sessions)
                .doFilter(requestWithToken(token), response, chain);

        assertThat(response.getStatus()).isEqualTo(503);
        assertThat(response.getHeader(HttpHeaders.RETRY_AFTER)).isEqualTo("2");
        assertThat(response.getContentAsString()).contains("认证服务暂时不可用");
        assertThat(chain.getRequest()).as("503 短路，不应继续链路").isNull();
    }

    @Test
    void touchFailureDoesNotRejectValidRequest() throws Exception {
        FailingCache cache = new FailingCache();
        AuthSessionService sessions = serviceWith(cache);
        String token = sessions.createSession(new AuthSessionService.SessionInfo(
                1, "alice", "爱丽丝", 0, 100L));
        cache.failPutOnly = true;   // 只让续期写入失败（模拟 gRPC 取消）

        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();
        new BearerTokenAuthenticationFilter(sessions)
                .doFilter(requestWithToken(token), response, chain);

        assertThat(chain.getRequest()).as("续期失败不影响本次请求放行").isNotNull();
        assertThat(response.getStatus()).isEqualTo(200);
    }

    @Test
    void unknownTokenContinuesChainWithoutAuthentication() throws Exception {
        AuthSessionService sessions = serviceWith(new FailingCache());
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();
        new BearerTokenAuthenticationFilter(sessions)
                .doFilter(requestWithToken("no-such-token"), response, chain);

        assertThat(chain.getRequest()).isNotNull();
        assertThat(response.getStatus()).isEqualTo(200);
    }

    /** 可注入故障的内存缓存端口。 */
    private static final class FailingCache implements AuthCachePort {
        private final Map<String, Object> stored = new HashMap<>();
        private boolean failSession;
        private boolean failPutOnly;

        @Override
        public void put(String key, Object value, long ttlMillis) {
            if (key.startsWith("auth:session:") && (failSession || failPutOnly)) {
                throw new RuntimeFrameworkException("gateway put failed: CANCELLED");
            }
            stored.put(key, value);
        }

        @Override
        public Object get(String key) {
            if (failSession && key.startsWith("auth:session:")) {
                throw new RuntimeFrameworkException("gateway get failed: CANCELLED");
            }
            return stored.get(key);
        }

        @Override
        public void remove(String key) {
            stored.remove(key);
        }
    }
}
