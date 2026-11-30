package com.db.course.analytics.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link SparkQueryService#guard} 的单元测试。
 *
 * <p>为什么这一层值得单独测：它是把一条字符串送进"能读整个数仓的引擎"的唯一入口，
 * 而它的失败模式是静默的 —— 少拦一条 {@code DELETE} 不会报错，只会让数据没了。所以
 * 正面用例（合法查询得能过）和反面用例（写操作必须被拒）都要有，而且反面用例要覆盖
 * "换个写法绕过关键字"的几种常见变体。
 *
 * <p>不需要 Spring 上下文，也不需要 STS：只构造一个 jdbc-url 为空的实例调 guard。
 */
class SparkQueryServiceGuardTest {

    private final SparkQueryService service = new SparkQueryService(
            "", "", "", 60, 1000, 4);

    private String guard(String sql) {
        return service.guard(sql);
    }

    // ---------------- 合法查询应当通过 ----------------

    @Test
    @DisplayName("库白名单内的普通 SELECT 原样通过")
    void allowsQualifiedSelect() {
        String sql = "SELECT user_id, active_days FROM dws.dws_user_retention WHERE active_days > 10";
        String out = guard(sql);
        assertTrue(out.startsWith("SELECT"), out);
        assertTrue(out.endsWith("LIMIT 1000"), "没写 LIMIT 就该补上: " + out);
    }

    @Test
    @DisplayName("子查询里的表名同样受白名单约束（不是只看最外层）")
    void allowsSubquery() {
        String sql = "SELECT x.n FROM (SELECT COUNT(*) AS n FROM dwd.dwd_order) x";
        assertTrue(guard(sql).contains("dwd.dwd_order"));
    }

    @Test
    @DisplayName("已有 LIMIT 时不重复追加")
    void keepsExistingLimit() {
        String out = guard("SELECT dt FROM ads.ads_overview_daily LIMIT 5");
        assertEquals("SELECT dt FROM ads.ads_overview_daily LIMIT 5", out);
    }

    @Test
    @DisplayName("结尾多余的分号被吞掉，不算多语句")
    void stripsTrailingSemicolon() {
        String out = guard("SELECT 1 AS one FROM ads.ads_board_meta ;");
        assertTrue(out.endsWith("LIMIT 1000"), out);
    }

    @Test
    @DisplayName("JOIN 的右表也要过白名单")
    void checksJoinTarget() {
        String sql = "SELECT a.user_id FROM dws.dws_user_profile a JOIN ads.ads_event_daily b "
                + "ON a.user_id = b.event_name";
        assertTrue(guard(sql).contains("JOIN ads.ads_event_daily"));
    }

    @Test
    @DisplayName("列名里含关键字不算命中（create_time / set_id 这类）")
    void doesNotMatchKeywordInsideIdentifier() {
        String sql = "SELECT create_time, update_time FROM dwd.dwd_order "
                + "WHERE status = 'created'";
        assertTrue(guard(sql).contains("create_time"));
    }

    // ---------------- 写操作必须被拒 ----------------

    @Test
    @DisplayName("多语句被拒")
    void rejectsMultipleStatements() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> guard("SELECT 1 FROM ads.ads_board_meta; DROP TABLE ads.ads_board_meta"));
        assertTrue(e.getMessage().contains("分号"), e.getMessage());
    }

    @Test
    @DisplayName("注释符被拒 —— 它是把写操作藏进一条 SELECT 的最省事办法")
    void rejectsComments() {
        assertThrows(IllegalArgumentException.class,
                () -> guard("SELECT 1 FROM ads.ads_board_meta -- \nWHERE 1=1"));
        assertThrows(IllegalArgumentException.class,
                () -> guard("SELECT /* x */ 1 FROM ads.ads_board_meta"));
    }

    @Test
    @DisplayName("非 SELECT 开头被拒（含 WITH —— CTE 名会绕过库白名单）")
    void rejectsNonSelect() {
        for (String sql : new String[]{
                "DELETE FROM dws.dws_user_daily",
                "INSERT INTO ads.ads_board_meta VALUES (1)",
                "WITH t AS (SELECT 1) SELECT * FROM t",
                "SHOW TABLES"}) {
            assertThrows(IllegalArgumentException.class, () -> guard(sql), sql);
        }
    }

    @Test
    @DisplayName("关键词藏在 SELECT 里也被拒（DROP / ALTER / MSCK …）")
    void rejectsForbiddenKeywordAnywhere() {
        assertThrows(IllegalArgumentException.class,
                () -> guard("SELECT 1 AS x FROM ads.ads_board_meta UNION SELECT 2 FROM (SELECT 1) y "
                        + "WHERE EXISTS (SELECT drop FROM dws.dws_user_daily)"));
    }

    @Test
    @DisplayName("没有库名前缀的表被拒 —— 白名单靠前缀，裸表名就无从判断")
    void rejectsUnqualifiedTable() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> guard("SELECT * FROM dws_user_daily"));
        assertTrue(e.getMessage().contains("库名"), e.getMessage());
    }

    @Test
    @DisplayName("白名单外的库被拒（ods 不在可达范围内）")
    void rejectsOtherDatabases() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> guard("SELECT * FROM ods.events"));
        assertTrue(e.getMessage().contains("ods"), e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> guard("SELECT * FROM analytics.t_job_run_stats"));
    }

    @Test
    @DisplayName("一条表名都没有的语句被拒（避免 SELECT 1 这种把引擎当计算器）")
    void rejectsTablelessQuery() {
        assertThrows(IllegalArgumentException.class, () -> guard("SELECT 1"));
    }

    @Test
    @DisplayName("空 SQL 被拒")
    void rejectsBlank() {
        assertThrows(IllegalArgumentException.class, () -> guard("   "));
        assertThrows(IllegalArgumentException.class, () -> guard(null));
    }
}
