package com.db.course.analytics.mapper;

import org.apache.ibatis.builder.xml.XMLMapperBuilder;
import org.apache.ibatis.io.Resources;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.List;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 每一条 ADS 查询都真的能被数据库接受。
 *
 * <p>为什么需要这个：{@code AdsMapper.xml} 里的 SQL 是<b>手写</b>的，而列名来自
 * {@code files/schema/analytics.sql}。这两份东西谁都不知道对方改了 —— MyBatis 在
 * 解析 XML 时不校验列名，只在执行时把 SQL 交给 MySQL；列名写错的表现是运行时
 * "Unknown column"，或者更糟：写到 {@code SELECT} 里的别名与 DTO 字段对不上，
 * 于是那个字段安静地永远是 null。
 *
 * <p>做法是把**权威 DDL 本身**灌进 H2（MySQL 兼容模式），再让每条 mapper 语句真的
 * 执行一遍。空表返回 0 行，但 SQL 的语法、表名、列名、保留字（{@code rank} 的反引号）
 * 全部被真实解析器验过一遍。断言"结果非 null"是次要的，真正的价值在于<b>能跑完</b>。
 *
 * <p>DDL 从仓库里读，不复制一份到 test/resources：复制的那一刻就产生了两份会漂移的
 * 事实，而这份测试的全部意义就是"以权威 DDL 为准"。
 */
class AdsMapperSqlTest {

    /** ADS/DWS 的权威 DDL —— SQL 里出现的每一个列名都必须在这里。 */
    private static final Path ANALYTICS_SQL =
            Path.of("..", "deploy", "helm", "db-course", "files", "schema", "analytics.sql");

    /** 与 application.yml 的 mybatis.mapper-locations 保持一致。 */
    private static final String MAPPER_XML = "mapper/AdsMapper.xml";

    private static SqlSessionFactory factory;

    @BeforeAll
    static void setUp() throws Exception {
        assertTrue(Files.exists(ANALYTICS_SQL),
                "找不到权威 DDL: " + ANALYTICS_SQL.toAbsolutePath()
                        + " —— 这份测试必须拿真 DDL 去验，不能内置一份副本");

        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:ads;MODE=MySQL;DB_CLOSE_DELAY=-1;DATABASE_TO_LOWER=TRUE");
        List<String> ddl = statements(Files.readString(ANALYTICS_SQL, StandardCharsets.UTF_8));
        // 建表数量兜底：DDL 解析（去注释、按 `;` 切、剥 MySQL 专有子句）一旦失灵，
        // 症状是"表不存在"，而真正的原因在解析器里，不在 SQL 里 —— 这里先把话说明白。
        assertTrue(ddl.size() >= 16,
                "只从 analytics.sql 解析出 " + ddl.size() + " 条建表语句（至少应有 16 张表）");
        try (Connection conn = ds.getConnection(); Statement st = conn.createStatement()) {
            for (String s : ddl) {
                st.execute(s);
            }
        }

        Environment env = new Environment("test", new JdbcTransactionFactory(), ds);
        Configuration cfg = new Configuration(env);
        // 与 application.yml 的 mybatis.configuration 对齐：不一致的话这里验过的
        // 映射关系在生产上不成立。
        cfg.setMapUnderscoreToCamelCase(true);

        // 语句来源：application.yml 的 mybatis.mapper-locations = classpath:mapper/*.xml。
        // 必须显式按这个路径加载，**不能**只靠 addMapper(cls) 的约定 —— 后者找的是
        // 与接口同路径的 com/db/course/analytics/mapper/AdsMapper.xml，而生产布局是
        // classpath:mapper/*.xml。靠约定找的话找不到也不报错，只是每条语句都"不存在"，
        // 症状是所有方法在运行时报 Invalid bound statement。
        try (InputStream in = Resources.getResourceAsStream(MAPPER_XML)) {
            new XMLMapperBuilder(in, cfg, MAPPER_XML, cfg.getSqlFragments()).parse();
        }
        // 不需要再 addMapper(AdsMapper.class)：XML 的 namespace 就是接口全名，
        // 解析时会自动把接口注册进 MapperRegistry（再调一次反而报 already known）。
        // 这也顺带证明了"接口方法 ↔ 语句 id"确实能对上 —— 对不上时取 Mapper 会抛
        // Invalid bound statement，也就是下面每个用例在做的事。
        factory = new SqlSessionFactoryBuilder().build(cfg);
    }

    private <T> T withMapper(java.util.function.Function<AdsMapper, T> call) {
        try (SqlSession session = factory.openSession()) {
            return call.apply(session.getMapper(AdsMapper.class));
        }
    }

    @Test
    @DisplayName("每个接口方法都有对应的映射语句（漏写一条 = 启动后 500）")
    void everyMethodIsMapped() {
        Configuration cfg = factory.getConfiguration();
        for (var m : AdsMapper.class.getDeclaredMethods()) {
            String id = AdsMapper.class.getName() + "." + m.getName();
            assertTrue(cfg.hasStatement(id), "AdsMapper.xml 里没有 " + id);
        }
    }

    @Test
    @DisplayName("总览 / 事件 / 漏斗 / 分布 / 榜单 / 留存 / 热力 / 实时：每条语句都能执行")
    void everyStatementRuns() {
        LocalDate from = LocalDate.parse("2026-11-01");
        LocalDate to = LocalDate.parse("2026-11-30");

        withMapper(m -> {
            // --- 总览 ---
            assertNotNull(m.selectOverview(from, to));
            m.selectLatestOverview();

            // --- 事件（两个分支：带 eventName / 不带）---
            assertNotNull(m.selectEventDaily(from, to, "page_view"));
            assertNotNull(m.selectEventDaily(from, to, null));
            assertNotNull(m.selectEventNames(from, to));

            // --- 漏斗 ---
            assertNotNull(m.selectFunnel(from, to, 7));
            assertNotNull(m.selectFunnelWindows());

            // --- 分布（两个分支：带 subject / 不带）---
            assertNotNull(m.selectDimensions("user"));
            assertNotNull(m.selectDimensions(null));
            assertNotNull(m.selectDistribution(from, to, 30, "user", "active_days"));
            assertNotNull(m.selectDistributionWindows());

            // --- 排行榜：`rank` 是 MySQL 8 保留字，这条语句专门验反引号有没有漏 ---
            assertNotNull(m.selectBoards());
            assertNotNull(m.selectLeaderboard(to, "week", "user_amount", 20));
            m.selectLatestLeaderboardDt("week", "user_amount");
            assertNotNull(m.selectLeaderboardDates("week", "user_amount", 12));

            // --- 留存 ---
            assertNotNull(m.selectRetentionCohort(from, to, 30));
            assertNotNull(m.selectRetentionDays());

            // --- 热力（两个分支：带 placement / 不带）---
            assertNotNull(m.selectClickGrid(from, to, "home_banner"));
            assertNotNull(m.selectClickGrid(from, to, null));
            assertNotNull(m.selectPlacements(from, to));

            // --- 实时层 ---
            m.selectLatestRealtimeDt();
            assertNotNull(m.selectRealtimeDaily(to));
            assertNotNull(m.selectRealtimeHourly(to));
            assertNotNull(m.selectOnlineDevices(to));
            return null;
        });
    }

    @Test
    @DisplayName("空表返回空列表而不是 null —— 前端不该为'还没有数据'处理 NPE")
    void emptyTablesYieldEmptyLists() {
        LocalDate from = LocalDate.parse("2026-11-01");
        LocalDate to = LocalDate.parse("2026-11-30");
        assertTrue(withMapper(m -> m.selectOverview(from, to)).isEmpty());
        assertTrue(withMapper(m -> m.selectBoards()).isEmpty());
        assertTrue(withMapper(m -> m.selectRealtimeDaily(to)).isEmpty());
    }

    // =====================================================================
    // 把权威 DDL 变成 H2 能吃的形状
    // =====================================================================

    /** 行内 {@code COMMENT '…'}；DDL 注释里没有转义单引号，非贪婪即可。 */
    private static final Pattern INLINE_COMMENT = Pattern.compile("COMMENT\\s+'[^']*'");

    /** MySQL 专有的二级索引简写：{@code KEY idx_x (col)} —— H2 不认。 */
    private static final Pattern MYSQL_KEY_LINE = Pattern.compile("(?m)^\\s*KEY\\s+\\w+\\s*\\([^)]*\\)\\s*,?\\s*$");

    /** 表尾的 {@code ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='…'}。 */
    private static final Pattern TABLE_TAIL = Pattern.compile(
            "\\)\\s*ENGINE\\s*=\\s*\\w+[^;]*$", Pattern.CASE_INSENSITIVE);

    private static List<String> statements(String ddlText) {
        // 必须**先**去掉 `--` 注释行、再按 `;` 切。反过来的话，第一个 `;` 之前的那一大段
        // （文件头注释 + 表头注释 + 第一个 CREATE）会成为一个以 `--` 开头的片段，
        // 被下面的 "以 CREATE TABLE 开头" 过滤掉 —— 表现是"表全都不存在"，
        // 而失败信息完全指不到这里。
        String stripped = ddlText.lines()
                .filter(l -> !l.stripLeading().startsWith("--"))
                .reduce("", (a, b) -> a + "\n" + b);
        return java.util.Arrays.stream(stripped.split(";"))
                .map(String::trim)
                .filter(s -> s.regionMatches(true, 0, "CREATE TABLE", 0, 12))
                .map(AdsMapperSqlTest::toH2)
                .toList();
    }

    private static String toH2(String createTable) {
        String s = createTable;
        s = MYSQL_KEY_LINE.matcher(s).replaceAll("");
        s = INLINE_COMMENT.matcher(s).replaceAll("");
        // 末尾的 `,` 是被删掉的 KEY 行留下的，H2 会在 `, )` 上报语法错。
        s = s.replaceAll(",\\s*\\)", ")");
        s = TABLE_TAIL.matcher(s).replaceAll(")");
        return s;
    }
}
