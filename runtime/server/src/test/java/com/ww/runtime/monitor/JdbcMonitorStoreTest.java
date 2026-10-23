package com.ww.runtime.monitor;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** 落库辅助逻辑单测（无 PG 环境）：detail JSON 序列化与多值 INSERT 形状。 */
class JdbcMonitorStoreTest {

    @Test
    void buildInsertSqlHasOnePlaceholderGroupPerRow() {
        String one = JdbcMonitorStore.buildInsertSql(1);
        String three = JdbcMonitorStore.buildInsertSql(3);
        assertThat(one.chars().filter(c -> c == '?').count()).isEqualTo(31);
        assertThat(three.chars().filter(c -> c == '?').count()).isEqualTo(93);
        assertThat(three).endsWith("ON CONFLICT (node_id, ts) DO NOTHING");
    }

    @Test
    void detailJsonEscapesSpecialCharacters() {
        NodeMetricSample sample = new NodeMetricSample("node-1", 1000L, null,
                List.of(new NodeMetricSample.Mount("/dev/sda1", "ext4", "/mnt/a b\"c", 100L, 50L)),
                null, null, null);
        String json = JdbcMonitorStore.buildDetailJson(sample);
        assertThat(json).contains("\"mounts\":[[\"/dev/sda1\",\"ext4\",\"/mnt/a b\\\"c\",100,50]]");
        assertThat(json).contains("\"disks\":[]");
        assertThat(json).contains("\"nics\":[]");
    }

    @Test
    void detailJsonHandlesNullSections() {
        NodeMetricSample sample = new NodeMetricSample("node-1", 1000L, null, null, null, null, null);
        assertThat(JdbcMonitorStore.buildDetailJson(sample))
                .isEqualTo("{\"mounts\":[],\"disks\":[],\"nics\":[]}");
    }

    @Test
    void diskTotalsDedupeByDevice() {
        List<NodeMetricSample.Mount> mounts = List.of(
                new NodeMetricSample.Mount("/dev/sda1", "ext4", "/", 100L, 40L),
                new NodeMetricSample.Mount("/dev/sda1", "ext4", "/bind", 100L, 40L),
                new NodeMetricSample.Mount("/dev/sdb1", "xfs", "/data", 200L, 60L));
        NodeMetricSample sample = new NodeMetricSample("n", 1L, null, mounts, null, null, null);
        assertThat(sample.diskTotalBytes()).isEqualTo(300L);
        assertThat(sample.diskUsedBytes()).isEqualTo(100L);
    }
}
