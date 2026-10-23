package com.ww.runtime.monitor;

import com.ww.runtime.common.TestClock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * NetCollector 单测：fixture 喂 net/dev / snmp / sockstat，
 * 断言网卡速率差值、lo 排除与 TCP 瞬时计数。
 */
class NetCollectorTest {

    @TempDir
    Path dir;

    private String write(String name, String content) throws IOException {
        Path file = dir.resolve(name);
        Files.writeString(file, content);
        return file.toString();
    }

    @Test
    void computesNicRatesAndTcpCounters() throws IOException {
        String netDev = write("net_dev", """
                Inter-|   Receive                                                |  Transmit
                 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
                    lo:  100000     500    0    0    0     0          0         0   100000     500    0    0    0     0          0
                  eth0:  200000     600    0    0    0     0          0         0   300000     700    0    0    0     0          0
                """);
        String snmp = write("snmp", """
                Ip: Forwarding DefaultTTL
                Tcp: RtoAlgorithm RtoMin RtoMax MaxConn ActiveOpens PassiveOpens AttemptFails EstabResets CurrEstab InSegs OutSegs
                Tcp: 1 200 10000 -1 5 3 1 2 7 100 200
                """);
        String sockstat = write("sockstat", "TCP: inuse 5 orphan 0 tw 12 alloc 20 mem 3\n");

        TestClock clock = new TestClock(1000);
        NetCollector collector = new NetCollector(clock, netDev, snmp, sockstat);
        assertThat(collector.collect().available()).isFalse(); // 首采无基线，但 TCP 计数已在场

        write("net_dev", """
                Inter-|   Receive                                                |  Transmit
                 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
                    lo:  150000     550    0    0    0     0          0         0   150000     550    0    0    0     0          0
                  eth0:  400000     700    0    0    0     0          0         0   600000     850    0    0    0     0          0
                """);
        clock.setMillis(3000); // dt = 2s

        NodeMetricSample.Net net = collector.collect();
        assertThat(net.available()).isTrue();
        assertThat(net.rxBytesPerSecond()).isEqualTo(100_000.0); // eth0 +200000/2s，lo 排除
        assertThat(net.txBytesPerSecond()).isEqualTo(150_000.0);
        assertThat(net.tcpEstab()).isEqualTo(7);
        assertThat(net.tcpTw()).isEqualTo(12);
        assertThat(net.nics()).hasSize(1);
        assertThat(net.nics().get(0).name()).isEqualTo("eth0");
    }

    @Test
    void missingProcFilesDegradeToUnavailable() {
        TestClock clock = new TestClock(1000);
        NetCollector collector = new NetCollector(clock,
                dir.resolve("nope").toString(), dir.resolve("nope").toString(),
                dir.resolve("nope").toString());
        NodeMetricSample.Net net = collector.collect();
        assertThat(net.available()).isFalse();
        assertThat(net.tcpEstab()).isZero(); // -1 归零：前端呈现 "—"
        assertThat(net.tcpTw()).isZero();
    }
}
