package com.ww.runtime.monitor;

import com.ww.runtime.common.TestClock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * IoCollector 差值计算单测：fixture 喂 /proc/diskstats 与 /proc/stat，
 * 断言速率/整盘过滤/iowait 占比（Windows 开发机无 /proc，必须走路径注入）。
 */
class IoCollectorTest {

    @TempDir
    Path dir;

    private String write(String name, String content) throws IOException {
        Path file = dir.resolve(name);
        Files.writeString(file, content);
        return file.toString();
    }

    @Test
    void firstSampleHasNoBaseline() throws IOException {
        String disks = write("diskstats", disk("sda", 100, 2000, 300, 6000, 40));
        String stat = write("stat", "cpu  1000 200 300 5000 50 10 20 5 0 0\n");
        TestClock clock = new TestClock(1000);
        IoCollector collector = new IoCollector(clock, disks, stat);

        assertThat(collector.collect().available()).isFalse();
    }

    @Test
    void computesRatesFromWholeDiskDeltasOnly() throws IOException {
        String disks = write("diskstats", """
                8 0 sda 100 0 2000 50 300 0 6000 90 0 40 40
                8 1 sda1 90 0 1800 45 280 0 5600 85 0 38 38
                  7   0 loop0 50 0 1000 10 60 0 1200 12 0 5 5
                """);
        String stat = write("stat", "cpu  1000 200 300 5000 50 10 20 5 0 0\n");
        TestClock clock = new TestClock(1000);
        IoCollector collector = new IoCollector(clock, disks, stat);
        assertThat(collector.collect().available()).isFalse();

        write("diskstats", """
                8 0 sda 200 0 4000 80 400 0 8000 150 0 140 90
                8 1 sda1 150 0 3000 60 350 0 7000 100 0 50 50
                  7   0 loop0 80 0 1600 15 90 0 1800 18 0 8 8
                """);
        write("stat", "cpu  1100 200 300 5500 100 10 20 5 0 0\n");
        clock.setMillis(3000); // dt = 2s

        NodeMetricSample.Io io = collector.collect();
        assertThat(io.available()).isTrue();
        // sda 增量：读扇区 +2000 → 2000*512/2 = 512000 B/s；写扇区 +2000 同理
        assertThat(io.readBytesPerSecond()).isEqualTo(512_000.0);
        assertThat(io.writeBytesPerSecond()).isEqualTo(512_000.0);
        // 读完成 +100 / 写完成 +100 → 各 50 iops（分区/loop 不计入）
        assertThat(io.readIops()).isEqualTo(50.0);
        assertThat(io.writeIops()).isEqualTo(50.0);
        // util = 忙碌 +100ms / 2000ms = 5%
        assertThat(io.utilPercent()).isEqualTo(5.0);
        // iowait = +50 ticks / 总 +650 ticks
        assertThat(io.iowaitPercent()).isCloseTo(50.0 / 650.0 * 100.0, org.assertj.core.data.Offset.offset(0.001));
        assertThat(io.disks()).hasSize(1);
        assertThat(io.disks().get(0).name()).isEqualTo("sda");
    }

    @Test
    void missingProcFilesDegradesToUnavailable() {
        TestClock clock = new TestClock(1000);
        IoCollector collector = new IoCollector(clock, dir.resolve("nope").toString(),
                dir.resolve("nope2").toString());
        assertThat(collector.collect().available()).isFalse();
        clock.advance(5000);
        assertThat(collector.collect().available()).isFalse();
    }

    private static String disk(String name, long reads, long readSectors, long writes,
                               long writeSectors, long ioMillis) {
        return "8 0 %s %d 0 %d 50 %d 0 %d 90 0 %d 40\n".formatted(name, reads, readSectors,
                writes, writeSectors, ioMillis);
    }
}
