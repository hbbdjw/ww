package com.ww.runtime.cluster;

import com.ww.runtime.common.RuntimeFrameworkException;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;

/**
 * 基于 JDBC 的 {@link ClusterConfigStore}（PostgreSQL 方言，plain SQL）。
 *
 * <p>表 {@code rt_cluster_config} 由 {@link ClusterSchema#bootstrap(DataSource)} 建好，
 * 本类不重复 DDL。upsert 的"首建"分支用 {@code INSERT ... ON CONFLICT DO NOTHING}
 * 判定：0 行命中即版本冲突（行已存在），语义与 UPDATE 分支统一为"失败不重试"。</p>
 */
public final class JdbcClusterConfigStore implements ClusterConfigStore {

    private static final String SELECT_SQL =
            "SELECT cfg_value, version FROM rt_cluster_config WHERE cfg_key = ?";

    private static final String SELECT_VERSION_SQL =
            "SELECT version FROM rt_cluster_config WHERE cfg_key = ?";

    private static final String INSERT_IF_ABSENT_SQL =
            "INSERT INTO rt_cluster_config (cfg_key, cfg_value, version) VALUES (?, ?, 1) "
                    + "ON CONFLICT (cfg_key) DO NOTHING";

    private static final String UPDATE_SQL =
            "UPDATE rt_cluster_config SET cfg_value = ?, version = version + 1 "
                    + "WHERE cfg_key = ? AND version = ?";

    private static final String DELETE_SQL =
            "DELETE FROM rt_cluster_config WHERE cfg_key = ? AND version = ?";

    private final DataSource dataSource;

    public JdbcClusterConfigStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public Optional<Entry> get(String key) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SELECT_SQL)) {
            ps.setString(1, key);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(new Entry(rs.getString("cfg_value"), rs.getLong("version")));
            }
        } catch (SQLException e) {
            throw new RuntimeFrameworkException("ClusterConfigStore.get failed for " + key, e);
        }
    }

    @Override
    public long versionOf(String key) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(SELECT_VERSION_SQL)) {
            ps.setString(1, key);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        } catch (SQLException e) {
            throw new RuntimeFrameworkException("ClusterConfigStore.versionOf failed for " + key, e);
        }
    }

    @Override
    public boolean putIfVersion(String key, String value, long expectedVersion) {
        if (expectedVersion == 0L) {
            try (Connection conn = dataSource.getConnection();
                 PreparedStatement ps = conn.prepareStatement(INSERT_IF_ABSENT_SQL)) {
                ps.setString(1, key);
                ps.setString(2, value);
                return ps.executeUpdate() == 1;
            } catch (SQLException e) {
                throw new RuntimeFrameworkException("ClusterConfigStore.putIfVersion(create) failed for " + key, e);
            }
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(UPDATE_SQL)) {
            ps.setString(1, value);
            ps.setString(2, key);
            ps.setLong(3, expectedVersion);
            return ps.executeUpdate() == 1;
        } catch (SQLException e) {
            throw new RuntimeFrameworkException("ClusterConfigStore.putIfVersion(update) failed for " + key, e);
        }
    }

    @Override
    public boolean deleteIfVersion(String key, long expectedVersion) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(DELETE_SQL)) {
            ps.setString(1, key);
            ps.setLong(2, expectedVersion);
            return ps.executeUpdate() == 1;
        } catch (SQLException e) {
            throw new RuntimeFrameworkException("ClusterConfigStore.deleteIfVersion failed for " + key, e);
        }
    }
}
