import java.sql.*;
import java.util.ArrayList;
import java.util.List;

/**
 * rt_capability_state 幽灵记录检查/清理（BUG-014 遗留数据）。
 *
 * <p>BUG-014 修复后不再新增幽灵记录，但历史记录仍在。幽灵记录定义：能力状态表里的 node_id
 * 在节点注册表中不存在（节点已被删除或从未注册，例如测试留下的 node-9、node-does-not-exist）。</p>
 *
 * <p>用法（无 psql 环境下借助 fat jar 内的 pg 驱动）：</p>
 * <pre>
 *   java -cp scripts/lib/postgresql-42.7.11.jar scripts/DbGhostCleanup.java &lt;jdbcUrl&gt; &lt;user&gt; &lt;password&gt; [--apply]
 * </pre>
 * 不带 --apply 只打印候选记录（dry-run）；带 --apply 才执行 DELETE。
 */
public class DbGhostCleanup {

    private static String url;
    private static String user;
    private static String pass;

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.out.println("usage: DbGhostCleanup <jdbcUrl> <user> <password> [--apply]");
            System.exit(2);
        }
        url = args[0];
        user = args[1];
        pass = args[2];
        boolean apply = args.length > 3 && "--apply".equals(args[3]);

        List<String> tables = listTables();
        String nodeTable = pick(tables, "rt_node", "runtime_node", "rt_nodes");
        String capTable = pick(tables, "rt_capability_state", "runtime_capability_state");
        if (nodeTable == null || capTable == null) {
            System.out.println("FAIL: 未找到节点表或能力状态表。现有表：" + tables);
            System.exit(1);
        }
        String nodeIdCol = hasColumn(capTable, "node_id") ? "node_id" : "node";
        boolean hasType = hasColumn(capTable, "capability");
        String nodeKeyCol = primaryKey(nodeTable);
        System.out.println("节点表=" + nodeTable + "（主键 " + nodeKeyCol + "），能力表=" + capTable
                + "（node 列 " + nodeIdCol + "）");

        String where = " WHERE " + nodeIdCol + " NOT IN (SELECT " + nodeKeyCol + " FROM " + nodeTable + ")";
        try (Connection c = DriverManager.getConnection(url, user, pass)) {
            List<String> ghosts = new ArrayList<>();
            String select = "SELECT " + nodeIdCol
                    + (hasType ? ", capability, desired, actual" : "")
                    + " FROM " + capTable + where + " ORDER BY " + nodeIdCol;
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(select)) {
                int n = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    StringBuilder sb = new StringBuilder();
                    for (int i = 1; i <= n; i++) {
                        sb.append(i > 1 ? "  " : "").append(rs.getString(i));
                    }
                    ghosts.add(sb.toString());
                }
            }
            System.out.println("幽灵记录 " + ghosts.size() + " 条：");
            ghosts.forEach(g -> System.out.println("  - " + g));

            if (ghosts.isEmpty()) {
                System.out.println("无需清理。");
                return;
            }
            if (!apply) {
                System.out.println("（dry-run，未删除；确认后加 --apply 执行）");
                return;
            }
            try (Statement st = c.createStatement()) {
                int removed = st.executeUpdate("DELETE FROM " + capTable + where);
                System.out.println("已删除 " + removed + " 条幽灵能力记录。");
            }
        }
    }

    private static String pick(List<String> tables, String... names) {
        for (String n : names) {
            for (String t : tables) {
                if (t.equalsIgnoreCase(n)) {
                    return t;
                }
            }
        }
        return null;
    }

    private static List<String> listTables() throws SQLException {
        List<String> out = new ArrayList<>();
        try (Connection c = DriverManager.getConnection(url, user, pass);
             ResultSet rs = c.getMetaData().getTables(null, "public", "%", new String[]{"TABLE"})) {
            while (rs.next()) {
                out.add(rs.getString("TABLE_NAME"));
            }
        }
        return out;
    }

    private static boolean hasColumn(String table, String col) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             ResultSet rs = c.getMetaData().getColumns(null, "public", table, col)) {
            return rs.next();
        }
    }

    /** 取表主键首列（rt_node → node_id），用于 NOT IN 子查询。 */
    private static String primaryKey(String table) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, user, pass);
             ResultSet rs = c.getMetaData().getPrimaryKeys(null, "public", table)) {
            return rs.next() ? rs.getString("COLUMN_NAME") : "node_id";
        }
    }
}
