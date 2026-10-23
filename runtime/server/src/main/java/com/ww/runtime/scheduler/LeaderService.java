package com.ww.runtime.scheduler;

/**
 * 调谐领导权端口：ReconcileLoop 对「我是不是 leader、还是不是当时那届 leader」
 * 的唯一判定入口。
 *
 * <p>两种实现语义：
 * <ul>
 *   <li>{@link LeaseStoreLeaderService}（jdbc/memory 模式）——PG 单行租约 CAS，
 *       epoch = leader_epoch，acquireLeadership 兼续约；</li>
 *   <li>consensus 模块的 RaftLeaderService（raft 模式）——epoch = Raft term，
 *       acquireLeadership 只读判定（无需续约，心跳由 Raft 协议维持）。</li>
 * </ul>
 *
 * <p>契约：epoch 单调且换届必变——{@link #isLeaderAt(long)} 对旧 epoch 必须返回
 * false（fencing 语义，防僵尸 leader 迟到副作用）。</p>
 */
public interface LeaderService {

    /**
     * 获取（或续约）领导权。
     *
     * @return 当前领导权 epoch（≥0）；非 leader 或判定失败返回 -1（fail-closed）
     */
    long acquireLeadership();

    /** 复核指定 epoch 的领导权是否仍由本节点持有。 */
    boolean isLeaderAt(long epoch);

    /** 无 epoch 时的兜底判定：本节点当前是否为 leader。 */
    boolean isSelfLeader();

    /** 状态报告用：当前 leader 标识（未知返回 null）。 */
    default String currentLeader() {
        return null;
    }
}
