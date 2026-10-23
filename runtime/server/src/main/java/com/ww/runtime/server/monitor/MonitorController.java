package com.ww.runtime.server.monitor;

import com.ww.runtime.monitor.MonitorSampler;
import com.ww.runtime.monitor.MonitorStore;
import com.ww.runtime.common.NodeId;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 节点监控数据端点：本节点最新样本（供对端 hub 拉取与前端直查）+ 降采样历史查询。
 *
 * <p>鉴权口径与 {@code /rt/**} 其余端点一致：仅要求登录（Bearer），不挂页面权限——
 * 对端 hub 聚合拉取复用订阅者令牌，权限过滤在展示层（总览表）已由 SSE 帧承载。</p>
 */
@RestController
@RequestMapping("/rt/monitor")
public class MonitorController {

    /** 单次历史查询点数硬上限（防恶意 maxPoints 拖垮聚合查询）。 */
    private static final int MAX_POINTS_CAP = 2000;

    private final MonitorSampler sampler;
    private final MonitorStore store;
    private final NodeId self;

    public MonitorController(MonitorSampler sampler, MonitorStore store, NodeId self) {
        this.sampler = sampler;
        this.store = store;
        this.self = self;
    }

    /**
     * 本节点最新一帧样本。
     * 帧体：{@code {nodeId, enabled, ts, sample|null}}；未采样/已停用 → sample=null。
     */
    @GetMapping("/snapshot")
    public Map<String, Object> snapshot() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("nodeId", self.value());
        body.put("enabled", sampler.config().enabled());
        body.put("ts", sampler.latest().map(s -> s.tsMillis()).orElse(0L));
        body.put("sample", sampler.latest().orElse(null));
        return body;
    }

    /**
     * 降采样历史查询（Grafana auto-step 语义）。
     *
     * @param from      起始 epoch 毫秒（闭区间）
     * @param to        结束 epoch 毫秒（闭区间）
     * @param nodeId    逗号分隔节点过滤；缺省 = 全部节点
     * @param maxPoints 点数上限；缺省取配置 history-max-points，硬顶 {@value #MAX_POINTS_CAP}
     */
    @GetMapping("/history")
    public Map<String, Object> history(@RequestParam long from,
                                       @RequestParam long to,
                                       @RequestParam(required = false) String nodeId,
                                       @RequestParam(required = false) Integer maxPoints) {
        if (to <= from) {
            throw new IllegalArgumentException("history 'to' must be greater than 'from'");
        }
        int points = clampPoints(maxPoints == null ? sampler.config().historyMaxPoints() : maxPoints);
        long stepMs = Math.max(1000L, ceilDiv(to - from, points));
        List<String> nodeIds = new ArrayList<>();
        if (nodeId != null && !nodeId.isBlank()) {
            for (String id : nodeId.split(",")) {
                if (!id.isBlank()) {
                    nodeIds.add(id.trim());
                }
            }
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("from", from);
        body.put("to", to);
        body.put("stepMs", stepMs);
        body.put("buckets", store.queryHistory(nodeIds, from, to, stepMs));
        return body;
    }

    private static int clampPoints(int requested) {
        return Math.min(MAX_POINTS_CAP, Math.max(10, requested));
    }

    private static long ceilDiv(long a, long b) {
        return (a + b - 1) / b;
    }
}
