import java.sql.*;

/** 打印指定表的列定义（排查 schema 用）。用法：DbInspect <url> <user> <pass> <table...> */
public class DbInspect {
    public static void main(String[] args) throws Exception {
        try (Connection c = DriverManager.getConnection(args[0], args[1], args[2])) {
            for (int t = 3; t < args.length; t++) {
                System.out.println("== " + args[t] + " ==");
                try (ResultSet rs = c.getMetaData().getColumns(null, "public", args[t], "%")) {
                    while (rs.next()) {
                        System.out.printf("  %-24s %-14s nullable=%s%n",
                                rs.getString("COLUMN_NAME"), rs.getString("TYPE_NAME"),
                                rs.getString("IS_NULLABLE"));
                    }
                }
                try (ResultSet rs = c.getMetaData().getPrimaryKeys(null, "public", args[t])) {
                    while (rs.next()) {
                        System.out.println("  PK = " + rs.getString("COLUMN_NAME"));
                    }
                }
            }
        }
    }
}
