package com.ww.runtime.server.store;

import com.ww.runtime.capability.CapabilityStateStore;
import com.ww.runtime.cluster.ClusterConfigStore;
import com.ww.runtime.cluster.NodeRegistry;
import com.ww.runtime.cluster.NodeSuspicionStore;
import com.ww.runtime.cluster.decommission.DecommissionStore;
import com.ww.runtime.migration.MigrationTaskStore;
import com.ww.runtime.placement.DegradedPartitionStore;
import com.ww.runtime.placement.PlacementStore;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Set;

/**
 * 影子双写装饰：JDBC 主写（同步、语义权威）+ Raft 影子异步重放。
 *
 * <p>动态代理只拦截各端口的写方法（下方白名单，读全部直落主 store）；
 * heartbeat/renewLeases/dbNowMillis 等本地或高频语义按设计不进影子。
 * boolean 返回值做尽力比对（异步窗口内可能假阳性，只计数告警不阻断）；
 * create 的返回 id 两侧序列可能分叉，不比对。</p>
 */
public final class ShadowStores {

    /** 各端口的影子写方法白名单（不在名单内的一律只走主 store）。 */
    private static final Map<Class<?>, Set<String>> WRITE_METHODS = Map.of(
            NodeRegistry.class, Set.of("register", "markState", "tombstone"),
            PlacementStore.class, Set.of("replaceAll", "cutover", "promoteReplica",
                    "reassignReplicas", "reassignReplicasBatch"),
            CapabilityStateStore.class, Set.of("setDesired", "setActual", "delete"),
            MigrationTaskStore.class, Set.of("create", "transition", "saveProgress"),
            DecommissionStore.class, Set.of("upsert", "setState"),
            ClusterConfigStore.class, Set.of("putIfVersion", "deleteIfVersion"),
            NodeSuspicionStore.class, Set.of("vote", "recall", "clear", "pruneExpired"),
            DegradedPartitionStore.class, Set.of("mark", "clear"));

    /** 返回值参与比对的写方法（boolean CAS 族；void 无从比对，long id 会分叉）。 */
    private static final Set<String> COMPARE_RESULT_METHODS = Set.of(
            "cutover", "promoteReplica", "transition", "putIfVersion", "deleteIfVersion");

    private ShadowStores() {
    }

    public static boolean supports(Class<?> iface) {
        return WRITE_METHODS.containsKey(iface);
    }

    @SuppressWarnings("unchecked")
    public static <T> T wrap(Class<T> iface, T primary, T shadow, ShadowExecutor executor) {
        Set<String> writes = WRITE_METHODS.get(iface);
        if (writes == null) {
            throw new IllegalArgumentException("not a shadowable store interface: " + iface);
        }
        return (T) Proxy.newProxyInstance(iface.getClassLoader(), new Class<?>[]{iface},
                (proxy, method, args) -> {
                    Object result;
                    try {
                        result = method.invoke(primary, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause(); // 主 store 异常原样上抛，影子不提交
                    }
                    if (writes.contains(method.getName())) {
                        String op = iface.getSimpleName() + "." + method.getName();
                        executor.submit(op, () -> {
                            Object shadowResult;
                            try {
                                shadowResult = method.invoke(shadow, args);
                            } catch (InvocationTargetException e) {
                                throw asRuntime(e.getCause());
                            } catch (IllegalAccessException e) {
                                throw new IllegalStateException(e);
                            }
                            if (COMPARE_RESULT_METHODS.contains(method.getName())
                                    && result instanceof Boolean expected
                                    && shadowResult instanceof Boolean actual
                                    && expected != actual) {
                                executor.recordMismatch(op + " primary=" + expected
                                        + " shadow=" + actual + " args=" + describe(args));
                            }
                        });
                    }
                    return result;
                });
    }

    /** 参数摘要：只输出类型与规模，避免大对象（replaceAll 列表）刷爆日志。 */
    private static String describe(Object[] args) {
        if (args == null || args.length == 0) {
            return "[]";
        }
        StringBuilder out = new StringBuilder("[");
        for (int i = 0; i < args.length; i++) {
            if (i > 0) {
                out.append(", ");
            }
            Object arg = args[i];
            if (arg instanceof java.util.Collection<?> collection) {
                out.append("Collection(size=").append(collection.size()).append(')');
            } else if (arg instanceof Map<?, ?> map) {
                out.append("Map(size=").append(map.size()).append(')');
            } else {
                out.append(arg);
            }
        }
        return out.append(']').toString();
    }

    private static RuntimeException asRuntime(Throwable cause) {
        if (cause instanceof RuntimeException runtime) {
            return runtime;
        }
        return new IllegalStateException(cause);
    }
}
