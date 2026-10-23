package com.ww.runtime.server.monitor;

import com.ww.runtime.cluster.NodeRegistry;
import com.ww.runtime.common.NodeId;
import com.ww.runtime.common.NodeInfo;
import com.ww.runtime.monitor.MonitorSampler;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 节点监控 SSE 实时推送：{@code GET /rt/monitor/stream} 每 push-interval 一帧
 * 全集群指标快照，前端"运维监控 > 节点监控"总览表/趋势图直读。
 *
 * <p>聚合模型与 {@code MetricsStreamController} 同口径：本节点样本直读
 * {@link MonitorSampler#latest()}；对端样本经 HTTP 虚拟线程 fan-out 拉
 * {@code /rt/monitor/snapshot}（复用订阅者 Bearer 令牌，会话存集群 CACHE 全节点可解析）。
 * 对端不可达/超时 → 该节点 {@code stale=true, sample=null}，前端呈现红块缺口，不拖垮整帧。</p>
 *
 * <p>低占用红线：无订阅者时 tick 直接 return（不拉对端、不序列化）；推送周期跟随
 * 动态配置热更新（tick 粒度 1s，按"距上次推送是否超过 push-interval"判定）。</p>
 */
@RestController
@RequestMapping("/rt/monitor")
public class MonitorStreamService {

    private static final Logger log = LoggerFactory.getLogger(MonitorStreamService.class);

    private static final long TICK_MS = 1000;
    private static final long HEARTBEAT_SECONDS = 30;
    private static final long CONNECT_TIMEOUT_MS = 300;

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(CONNECT_TIMEOUT_MS))
            .build();

    private final MonitorSampler sampler;
    private final NodeRegistry registry;
    private final NodeId self;
    private final ObjectMapper objectMapper;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "monitor-sse-push");
        t.setDaemon(true);
        return t;
    });

    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final AtomicReference<String> upstreamToken = new AtomicReference<>();
    private volatile long lastPushAtMillis;

    public MonitorStreamService(MonitorSampler sampler, NodeRegistry registry,
                                NodeId self, ObjectMapper objectMapper) {
        this.sampler = sampler;
        this.registry = registry;
        this.self = self;
        this.objectMapper = objectMapper;
    }

    @PostConstruct
    void start() {
        scheduler.scheduleWithFixedDelay(this::publishIfDue, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(this::sendHeartbeat, HEARTBEAT_SECONDS, HEARTBEAT_SECONDS, TimeUnit.SECONDS);
    }

    @PreDestroy
    void stop() {
        scheduler.shutdownNow();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.complete();
            } catch (Exception ignore) {
                // 停机清理，忽略已关闭的 emitter
            }
        }
        emitters.clear();
    }

    /**
     * 全集群指标 SSE 流。帧体：
     * {@code {timestamp, intervalMs, nodes:[{nodeId, host, state, stale, sample}]}}}。
     */
    @GetMapping(value = "/stream", produces = "text/event-stream")
    public SseEmitter stream(HttpServletRequest request, HttpServletResponse response) {
        response.setHeader("X-Accel-Buffering", "no");
        response.setHeader(HttpHeaders.CACHE_CONTROL, "no-cache");

        String token = resolveBearer(request);
        if (token != null) {
            upstreamToken.set(token);
        }

        SseEmitter emitter = new SseEmitter(0L);
        emitters.add(emitter);
        Runnable cleanup = () -> emitters.remove(emitter);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(cleanup);
        emitter.onError(e -> cleanup.run());
        try {
            emitter.send(SseEmitter.event().name("monitor").data(buildSnapshot()));
        } catch (IOException e) {
            log.debug("initial monitor push failed for new subscriber: {}", e.getMessage());
        }
        return emitter;
    }

    /** 订阅者数量（可观测/测试用）。 */
    public int subscriberCount() {
        return emitters.size();
    }

    private void publishIfDue() {
        if (emitters.isEmpty()) {
            return;
        }
        long interval = Math.max(TICK_MS, sampler.config().pushIntervalMs());
        long now = System.currentTimeMillis();
        if (now - lastPushAtMillis < interval) {
            return;
        }
        lastPushAtMillis = now;
        Map<String, Object> snapshot;
        try {
            snapshot = buildSnapshot();
        } catch (RuntimeException e) {
            log.warn("build monitor snapshot failed: {}", e.getMessage());
            return;
        }
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("monitor").data(snapshot));
            } catch (Exception e) {
                emitters.remove(emitter);
                try {
                    emitter.complete();
                } catch (Exception ignore) {
                    // 对端已关闭，忽略
                }
            }
        }
    }

    private void sendHeartbeat() {
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().comment("keep-alive"));
            } catch (Exception e) {
                emitters.remove(emitter);
            }
        }
    }

    /** 构建一帧全集群快照：本地样本 + 对端并行拉取；对端失败降级为 stale 缺口。 */
    Map<String, Object> buildSnapshot() {
        List<NodeInfo> peers = registry.listAlive().stream()
                .filter(n -> !n.id().equals(self))
                .sorted(Comparator.comparing(n -> n.id().value()))
                .toList();
        String token = upstreamToken.get();

        List<Map<String, Object>> nodes = new ArrayList<>(peers.size() + 1);
        // 本节点始终在场（即使注册表尚未出现 ACTIVE 自注册行）
        nodes.add(localNodeEntry());

        long fetchBudget = Math.max(500L,
                Math.min(800L, Math.max(TICK_MS, sampler.config().pushIntervalMs()) - 200L));
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Map<String, Object>>> futures = new ArrayList<>(peers.size());
            for (NodeInfo peer : peers) {
                futures.add(pool.submit(() -> fetchPeerSnapshot(peer, token, fetchBudget)));
            }
            for (int i = 0; i < futures.size(); i++) {
                Map<String, Object> entry;
                try {
                    entry = futures.get(i).get(fetchBudget + 200L, TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    entry = staleEntry(peers.get(i));
                }
                nodes.add(entry);
            }
        }
        nodes.sort(Comparator.comparing(n -> String.valueOf(n.get("nodeId"))));

        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("timestamp", System.currentTimeMillis());
        snapshot.put("intervalMs", sampler.config().pushIntervalMs());
        snapshot.put("nodes", nodes);
        return snapshot;
    }

    private Map<String, Object> localNodeEntry() {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("nodeId", self.value());
        entry.put("host", registry.get(self).map(n -> n.host()).orElse(""));
        entry.put("state", registry.get(self).map(n -> n.state().name()).orElse("JOINING"));
        var latest = sampler.latest();
        entry.put("stale", latest.isEmpty() || !sampler.config().enabled());
        entry.put("sample", latest.orElse(null));
        return entry;
    }

    /** 拉取单个对端最新样本；任何失败降级为 stale 条目（对端瞬断是集群常态，不刷告警）。 */
    private Map<String, Object> fetchPeerSnapshot(NodeInfo peer, String token, long timeoutMs) {
        if (token == null || token.isBlank() || peer.httpPort() <= 0) {
            return staleEntry(peer);
        }
        try {
            URI uri = URI.create("http://" + peer.host() + ":" + peer.httpPort() + "/rt/monitor/snapshot");
            HttpRequest request = HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofMillis(timeoutMs))
                    .header(HttpHeaders.ACCEPT, "application/json")
                    .header(HttpHeaders.AUTHORIZATION, token)
                    .GET()
                    .build();
            HttpResponse<String> response = HTTP.send(request,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200) {
                return staleEntry(peer);
            }
            JsonNode json = objectMapper.readTree(response.body());
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("nodeId", peer.id().value());
            entry.put("host", peer.host());
            entry.put("state", peer.state().name());
            JsonNode sample = json.get("sample");
            boolean stale = sample == null || sample.isNull() || !json.path("enabled").asBoolean(false);
            entry.put("stale", stale);
            entry.put("sample", stale ? null : sample);
            return entry;
        } catch (Exception e) {
            log.debug("fetch monitor snapshot from {} failed: {}", peer.id(), e.toString());
            return staleEntry(peer);
        }
    }

    private static Map<String, Object> staleEntry(NodeInfo peer) {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("nodeId", peer.id().value());
        entry.put("host", peer.host());
        entry.put("state", peer.state().name());
        entry.put("stale", true);
        entry.put("sample", null);
        return entry;
    }

    /** 从 SSE 初始请求解析 Bearer 令牌：优先 Authorization 头，回退 access_token 查询参数。 */
    private static String resolveBearer(HttpServletRequest request) {
        String header = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (header != null && !header.isBlank()) {
            return header.trim();
        }
        String queryToken = request.getParameter("access_token");
        if (queryToken != null && !queryToken.isBlank()) {
            return "Bearer " + queryToken.trim();
        }
        return null;
    }
}
