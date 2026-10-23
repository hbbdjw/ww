package com.ww.runtime.monitor;

/**
 * 监控动态配置源：由宿主实现（读集群配置表 + JSON 解析 + 与启动默认值合并）。
 *
 * <p>契约：{@link #load()} 每次轮询都会调用（低频、可带内部缓存）；抛异常视为
 * "配置不可用"，采样器保留当前配置继续运行——坏配置/库抖动绝不弄挂采集链路。</p>
 */
public interface MonitorConfigSource {

    /** 返回当前应生效的完整配置（覆盖值与默认值合并后的结果）。 */
    MonitorConfig load() throws Exception;
}
