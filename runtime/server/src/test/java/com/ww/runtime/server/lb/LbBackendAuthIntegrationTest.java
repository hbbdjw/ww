package com.ww.runtime.server.lb;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.web.servlet.FilterRegistrationBean;

import com.ww.runtime.cluster.NodeRegistry;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.common.NodeState;
import com.ww.runtime.common.ResourceSnapshot;
import com.ww.runtime.lb.LbConfig;
import com.ww.runtime.lb.LbConfigStore;
import com.ww.runtime.lb.LbStrategy;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 方案 A 的端到端验证：LB 在 Spring Security 之前运行，入口只代理、不做鉴权；
 * 匿名请求会到达后端并由后端返回 401，带 token 的请求原样转发给后端。
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "runtime.store=memory",
        "runtime.node.id=node-it",
        "runtime.node.grpc-port=0",
        "runtime.capabilities.mock-desired=false",
        "runtime.capabilities.cache-desired=false",
        "runtime.capabilities.storage-desired=false",
        "runtime.log.enabled=false"
})
class LbBackendAuthIntegrationTest {

    private static final String ENTRY = "node-it";

    @Value("${local.server.port}")
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @Autowired
    private NodeRegistry registry;

    @Autowired
    private LbConfigStore configStore;

    @Autowired
    private LbRefresher refresher;

    @Autowired
    private NodeRegistryLbDirectory directory;

    @Autowired
    @Qualifier("lbProxyFilterRegistration")
    private FilterRegistrationBean<LbProxyFilter> lbFilterRegistration;

    private HttpServer backend;
    private final AtomicInteger backendHits = new AtomicInteger();

    @BeforeEach
    void setUp() throws IOException {
        backend = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        backend.createContext("/", exchange -> {
            backendHits.incrementAndGet();
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            byte[] body = ("auth=" + auth).getBytes(StandardCharsets.UTF_8);
            int code = auth == null ? 401 : 200;
            exchange.sendResponseHeaders(code, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        backend.start();

        NodeId backendId = NodeId.of("node-backend");
        registry.register(NodeInfo.of(backendId, "127.0.0.1", 0, backend.getAddress().getPort(),
                NodeState.JOINING, 0L, 1.0,
                ResourceSnapshot.of(0, 1, 0, 1, 0, System.currentTimeMillis())));
        registry.markState(backendId, NodeState.ACTIVE);

        LbConfig current = configStore.get();
        LbConfig enabled = new LbConfig(true, ENTRY, LbStrategy.ROUND_ROBIN, false,
                List.of("/cache/**"), Map.of(), 1000, 200, 1000, 30_000, current.version());
        configStore.update(enabled, current.version());
        refresher.refreshNow();
        directory.refresh();
    }

    @AfterEach
    void tearDown() {
        if (backend != null) {
            backend.stop(0);
        }
    }

    @Test
    void entryProxiesAnonymousRequestAndBackendAuthenticates() throws Exception {
        HttpResponse<String> response = get("/cache/test", null);

        assertThat(response.statusCode()).isEqualTo(401);
        assertThat(response.body()).contains("auth=null");
        assertThat(backendHits).hasValue(1);
    }

    @Test
    void entryForwardsTokenWithoutAuthenticatingIt() throws Exception {
        HttpResponse<String> response = get("/cache/test", "opaque-test-token");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("auth=Bearer opaque-test-token");
        assertThat(backendHits).hasValue(1);
    }

    @Test
    void controlPlanePathStaysLocalAndIsNotProxied() throws Exception {
        HttpResponse<String> response = get("/rt/status", null);

        assertThat(response.statusCode()).isEqualTo(401);
        assertThat(backendHits).hasValue(0);
    }

    private HttpResponse<String> get(String path, String bearer) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(
                URI.create("http://127.0.0.1:" + port + path)).GET();
        if (bearer != null) {
            builder.header("Authorization", "Bearer " + bearer);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void registrationOrderIsBeforeSpringSecurity() {
        assertThat(lbFilterRegistration.getOrder()).isLessThan(-100);
    }
}
