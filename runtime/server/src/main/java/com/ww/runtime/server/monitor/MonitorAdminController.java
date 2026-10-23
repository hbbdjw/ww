package com.ww.runtime.server.monitor;

import com.ww.runtime.cluster.ClusterConfigStore;
import com.ww.runtime.monitor.MonitorConfig;
import com.ww.runtime.server.RuntimeProperties;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 监控动态配置管理端点（页面"监控设置"抽屉的数据源）。
 *
 * <p>写路径三红线：</p>
 * <ol>
 *   <li>部分覆盖 + 默认值合并后整体校验，非法值 400 拒写，坏配置不落库；</li>
 *   <li>乐观锁：请求必须携带读到的 version，冲突 409（附当前 version 供前端重读），
 *       两个管理员并发保存不静默互相覆盖；</li>
 *   <li>DELETE 重置 = 删除覆盖行，生效值回落启动配置（yml/env）。</li>
 * </ol>
 */
@RestController
@RequestMapping("/api/monitor")
public class MonitorAdminController {

    private final ClusterConfigStore store;
    private final RuntimeProperties props;
    private final ObjectMapper mapper;

    public MonitorAdminController(ClusterConfigStore store, RuntimeProperties props, ObjectMapper mapper) {
        this.store = store;
        this.props = props;
        this.mapper = mapper;
    }

    /** 配置全景：启动默认 / DB 覆盖（原始 JSON）/ 当前生效值 / 覆盖行版本（无覆盖=0）。 */
    @GetMapping("/config")
    @PreAuthorize("hasAuthority('system:monitor:list')")
    public Map<String, Object> config() {
        MonitorConfig defaults = props.toMonitorConfig();
        ClusterConfigStore.Entry entry =
                store.get(ClusterMonitorConfigSource.CONFIG_KEY).orElse(null);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("defaults", defaults);
        body.put("override", entry == null || entry.value() == null ? null : mapper.readTree(entry.value()));
        body.put("effective", effectiveConfig(defaults, entry));
        body.put("version", entry == null ? 0L : entry.version());
        return body;
    }

    /**
     * 保存动态覆盖。
     *
     * @param body {@code {version: 读取到的版本, config: 部分字段 JSON}}
     */
    @PutMapping("/config")
    @PreAuthorize("hasAuthority('system:monitor:edit')")
    public ResponseEntity<Map<String, Object>> update(@RequestBody Map<String, Object> body) {
        Object versionRaw = body.get("version");
        if (!(versionRaw instanceof Number number)) {
            return badRequest("version 必填（来自 GET /api/monitor/config）");
        }
        long expectedVersion = number.longValue();
        MonitorConfig defaults = props.toMonitorConfig();
        MonitorConfig merged;
        String canonical;
        try {
            JsonNode configNode = mapper.valueToTree(body.get("config"));
            merged = MonitorConfigJson.merge(defaults, configNode);
            canonical = mapper.writeValueAsString(merged);
        } catch (IllegalArgumentException e) {
            return badRequest("配置非法: " + e.getMessage());
        } catch (RuntimeException e) {
            return badRequest("config 不是合法 JSON: " + e.getMessage());
        }
        boolean written = store.putIfVersion(ClusterMonitorConfigSource.CONFIG_KEY,
                canonical, expectedVersion);
        if (!written) {
            Map<String, Object> conflict = new LinkedHashMap<>();
            conflict.put("message", "配置已被他人修改，请刷新后重试");
            conflict.put("version", store.versionOf(ClusterMonitorConfigSource.CONFIG_KEY));
            return ResponseEntity.status(HttpStatus.CONFLICT).body(conflict);
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("version", expectedVersion == 0L ? 1L : expectedVersion + 1);
        result.put("effective", merged);
        result.put("note", "已下发集群，各节点最迟 config-poll-ms 内生效");
        return ResponseEntity.ok(result);
    }

    /** 重置：删除覆盖行，生效值回落启动配置。 */
    @DeleteMapping("/config")
    @PreAuthorize("hasAuthority('system:monitor:edit')")
    public ResponseEntity<Map<String, Object>> reset(@RequestParam long version) {
        boolean deleted = store.deleteIfVersion(ClusterMonitorConfigSource.CONFIG_KEY, version);
        if (!deleted) {
            Map<String, Object> conflict = new LinkedHashMap<>();
            conflict.put("message", "配置已被他人修改，请刷新后重试");
            conflict.put("version", store.versionOf(ClusterMonitorConfigSource.CONFIG_KEY));
            return ResponseEntity.status(HttpStatus.CONFLICT).body(conflict);
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("version", 0L);
        result.put("effective", props.toMonitorConfig());
        return ResponseEntity.ok(result);
    }

    private MonitorConfig effectiveConfig(MonitorConfig defaults, ClusterConfigStore.Entry entry) {
        if (entry == null || entry.value() == null || entry.value().isBlank()) {
            return defaults;
        }
        try {
            return MonitorConfigJson.merge(defaults, mapper.readTree(entry.value()));
        } catch (RuntimeException e) {
            // 覆盖行损坏（人工改库等）：生效值按默认展示，采集端同样保留旧配置
            return defaults;
        }
    }

    private static ResponseEntity<Map<String, Object>> badRequest(String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("message", message);
        return ResponseEntity.badRequest().body(body);
    }
}
