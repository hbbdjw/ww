package com.ww.runtime.cluster;

import java.util.Optional;

/**
 * 集群动态配置存储（{@code rt_cluster_config} 表的首个读写端口）。
 *
 * <p>value 对存储层不透明（宿主自行 JSON/properties 编码），version 为乐观锁凭据：
 * 写方必须携带读到的 version，冲突返回 false——两个管理员同时改配置时
 * 后写者收到 409 重读，杜绝静默互相覆盖。</p>
 */
public interface ClusterConfigStore {

    /** 配置项：值 + 当前版本。 */
    record Entry(String value, long version) {
    }

    /** 读取配置项；不存在返回 empty。 */
    Optional<Entry> get(String key);

    /** 仅查版本号（轮询路径的轻量查询）；不存在返回 0。 */
    long versionOf(String key);

    /**
     * 乐观锁写入。
     *
     * @param expectedVersion 读到的当前版本；0 表示"期望不存在"（首建）。
     *                        版本不匹配/已被他人写入时返回 false，不重试。
     */
    boolean putIfVersion(String key, String value, long expectedVersion);

    /** 乐观锁删除（重置为启动默认值语义）；版本不匹配返回 false。 */
    boolean deleteIfVersion(String key, long expectedVersion);
}
