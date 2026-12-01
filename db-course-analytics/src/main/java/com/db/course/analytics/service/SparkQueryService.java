package com.db.course.analytics.service;

import com.db.course.analytics.model.SqlQueryResult;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 现算点查：与单个用户相关的问题，交给 Spark Thrift Server 用 Spark SQL 现算。
 *
 * <p>用户无关的统计都已提前算好（{@link AdsQueryService} → MySQL + Redis），而
 * "这个用户这一年到底干了什么"没法预先对 100 万个用户各算一份 —— 所以这类问题
 * 直接交给 Spark SQL 对 Hive 现算。
 *
 * <h2>护栏</h2>
 * 这个接口把一条 SQL 送到一个能读整个数仓的引擎上，所以四道闸门缺一不可 —— 都写在
 * {@link #guard} 里，任何一条不满足就拒绝执行，而不是"尽力而为地修一修"：
 * <ol>
 *   <li><b>只读</b>：只接受单条 {@code SELECT}，不接受 {@code WITH}（见 guard 的注释）、
 *       不接受分号、不接受注释符（{@code --} / {@code /*}）—— 后者是用来把
 *       "SELECT …; DROP …" 伪装成一条语句的经典手法。</li>
 *   <li><b>库白名单</b>：每个 FROM/JOIN 的表都必须是 {@code dws.} / {@code ads.} /
 *       {@code dwd.} 前缀。这样 {@code ods} 和 {@code t_job_run_stats} 这类表根本
 *       不在可达范围内，也不需要维护一张表名黑名单。</li>
 *   <li><b>强制 LIMIT</b>：没写就补上，写了也不信任 —— 同时用
 *       {@code Statement.setMaxRows} 做硬截断，因为 Spark 的 LIMIT 是在计划里生效的，
 *       而 {@code setMaxRows} 在客户端生效，两道一起才拦得住"SELECT 全表"。</li>
 *   <li><b>查询超时</b>：{@code setQueryTimeout}，防止一条没加分区谓词的查询占着
 *       Spark 会话不放。</li>
 * </ol>
 *
 * <h2>为什么不用连接池</h2>
 * 用 HikariCP 就得给一条 {@code connectionTestQuery}，而在 Hive/Spark 驱动上
 * {@code SELECT 1} <b>是一次真正的 Spark 作业</b>（要起 job、分配 executor、返回结果），
 * 不是 MySQL 上那种零成本的探活。于是"借一条连接"变成了几百毫秒起步。STS 自己已经
 * 维护着会话与 executor，驱动侧的开销只在建 TCP + openSession，所以这里直接
 * {@link DriverManager}，用 {@link Semaphore} 限制并发 —— 拦住的是"一个页面同时打开
 * 50 个 Spark 作业"这种更现实的风险。
 */
@Slf4j
@Service
public class SparkQueryService {

    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final int queryTimeoutSeconds;
    private final int maxRows;

    /** 同时最多几个 Spark 查询。超出就排队 —— 排队是可见的，把 STS 打挂是不可见的。 */
    private final Semaphore permits;

    /** 可达的库。写成白名单而不是黑名单：新加一张表默认不可达，而不是默认可达。 */
    private static final Set<String> ALLOWED_DBS = Set.of("dws", "ads", "dwd");

    /** 取 FROM / JOIN 后面的表引用。子查询（下一个非空字符是 `(`）不会匹配。 */
    private static final Pattern TABLE_REF =
            Pattern.compile("(?i)\\b(?:from|join)\\s+([a-zA-Z_][\\w$]*(?:\\.[a-zA-Z_][\\w$]*)?)");

    /**
     * 出现在 SELECT 里就说明不对劲的关键字。
     *
     * <p>{@code \b} 是按词边界匹配的，所以 {@code create_time} / {@code set_id} 这类
     * 列名不会误伤（{@code create} 后面是 {@code _}，仍是词内字符）。宁可偶尔误拒一条
     * 合法查询（用户会立刻看到原因），也不要漏过一条写操作。
     */
    private static final Pattern FORBIDDEN_KEYWORDS = Pattern.compile(
            "(?i)\\b(insert|update|delete|merge|upsert|drop|alter|create|truncate|rename|"
            + "grant|revoke|use|call|uncache|load|overwrite|msck|repair|refresh|invalidate|"
            + "analyze|export|import|dfs|add\\s+(jar|file|archive))\\b");

    /** user_id 的形状：数据集里是 {@code u_} + 12 位数字，但这里只做"安全字符"校验。 */
    private static final Pattern SAFE_ID = Pattern.compile("[A-Za-z0-9_.:-]{1,64}");

    /** 从 JDBC URL 里取 host:port，用于可达性探测。 */
    private static final Pattern JDBC_HOST_PORT =
            Pattern.compile("^jdbc:(?:hive2|spark)://([^/:;]+)(?::(\\d+))?");

    /** 探测结果的缓存时间：30 秒内不重复建 TCP —— meta 会被每个页面刷新时调用。 */
    private static final long PROBE_TTL_MS = 30_000L;

    private volatile boolean probeResult;
    private volatile long probeAtMs = -PROBE_TTL_MS;

    public SparkQueryService(@Value("${analytics.spark.jdbc-url:}") String jdbcUrl,
                             @Value("${analytics.spark.user:}") String user,
                             @Value("${analytics.spark.password:}") String password,
                             @Value("${analytics.spark.query-timeout-seconds:60}") int queryTimeoutSeconds,
                             @Value("${analytics.spark.max-rows:1000}") int maxRows,
                             @Value("${analytics.spark.max-concurrent:4}") int maxConcurrent) {
        this.jdbcUrl = jdbcUrl == null ? "" : jdbcUrl.trim();
        this.user = user == null ? "" : user;
        this.password = password == null ? "" : password;
        this.queryTimeoutSeconds = queryTimeoutSeconds;
        this.maxRows = maxRows;
        this.permits = new Semaphore(Math.max(1, maxConcurrent), true);

        if (isConfigured()) {
            // JDBC 4 的自动发现（META-INF/services）在 fat jar 里偶尔失灵，显式加载一次，
            // 失败了也只记一行 —— 真连不上时 getConnection 会给出更准确的错误。
            try {
                Class.forName("org.apache.hive.jdbc.HiveDriver");
            } catch (ClassNotFoundException e) {
                log.warn("Hive JDBC 驱动不在 classpath 上，Spark 点查路径将不可用: {}", e.getMessage());
            }
        }
    }

    /**
     * Spark 路径是否可用。为 false 时所有预聚合接口照常工作，
     * 只有点查返回 503 —— {@code analytics.spark.jdbc-url} 为空是默认状态（见
     * application-prod.yml），本地起一个只跑 MySQL 的 API 不需要 STS。
     */
    public boolean isConfigured() {
        return !jdbcUrl.isBlank();
    }

    /**
     * Spark 路径<b>现在</b>是否可用：配置了 URL，并且 JDBC 目标端口真的能连上。
     *
     * <p>为什么不能只看 {@link #isConfigured()}：默认的 {@code application-prod.yml}
     * 带着 {@code analytics.spark.jdbc-url}（指向 {@code spark-thrift-svc:10000}），
     * 但 profile 里 sparkThrift 是关闭的 —— 只看配置会给出 "sparkConfigured=true"，
     * 前端于是渲染点查面板，用户点下去等 60 秒超时。这里做一次短超时的 TCP 探测，
     * 结果缓存 30 秒（meta 是页面级调用，不缓存等于每次开页面都建一次连接）。
     *
     * <p>只探测端口不建 JDBC 会话：在 Hive/Spark 驱动上 openSession 是真正的作业，
     * 比 TCP connect 贵三个数量级。端口通 = 服务起来了；端口不通 = 一定不可用。
     */
    public boolean isAvailable() {
        if (!isConfigured()) {
            return false;
        }
        long now = System.currentTimeMillis();
        if (now - probeAtMs < PROBE_TTL_MS) {
            return probeResult;
        }
        probeResult = probeTcp();
        probeAtMs = now;
        return probeResult;
    }

    private boolean probeTcp() {
        Matcher m = JDBC_HOST_PORT.matcher(jdbcUrl);
        if (!m.find()) {
            log.warn("无法从 Spark JDBC URL 解析 host:port，按不可用处理");
            return false;
        }
        String host = m.group(1);
        int port;
        try {
            port = m.group(2) == null ? 10000 : Integer.parseInt(m.group(2));
        } catch (NumberFormatException e) {
            return false;
        }
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 1500);
            return true;
        } catch (Exception e) {
            log.debug("Spark Thrift {}:{} 不可达: {}", host, port, e.getMessage());
            return false;
        }
    }

    // =====================================================================
    // 对外的两个入口
    // =====================================================================

    /**
     * 执行一条调用方给的 SQL（已经过 {@link #guard}）。
     *
     * @throws IllegalStateException    STS 未配置
     * @throws IllegalArgumentException SQL 没过护栏
     */
    public SqlQueryResult query(String sql) {
        String guarded = guard(sql);
        return execute(guarded, new Object[0], "free");
    }

    /**
     * 单用户点查：把一个 user_id 在这一年里的全貌拼出来。
     *
     * <p>四段查询分别来自四张不同粒度的表，<b>刻意不合并成一条大 JOIN</b>：
     * <ul>
     *   <li>{@code dws.dws_user_profile} —— 一用户一行的快照（RFM、生命周期、首末活跃）</li>
     *   <li>{@code dws.dws_user_retention} —— d1/d3/d7/d14/d30 的 0-1 标记</li>
     *   <li>{@code dws.dws_user_daily} —— 最近 {@code days} 天的逐日明细</li>
     *   <li>{@code dwd.dwd_order} —— 最近若干笔订单</li>
     * </ul>
     * 分开查的目的不只是简单：前两张是<b>全量快照</b>（没有 dt 分区，只能全扫，
     * 100 万行），后两张是<b>按 dt 分区</b>的明细 —— 只要加上 {@code dt >= ?} 谓词就能
     * 做分区裁剪 —— 加不加时间谓词，扫描量差一个数量级。
     *
     * <p>{@code days} 由调用方给（默认 90），谓词里的日期由 API 侧按 UTC 算出来。
     * 数据集固定结束在 2026-11-25，如果集群时钟与数据集时间差得远，把 {@code days} 调大
     * 即可 —— 这也顺便说明了"点查不是随便点哪天都行"。
     */
    public Map<String, Object> userOverview(String userId, int days, int recentOrders) {
        validateId("userId", userId);

        LocalDate asOf = LocalDate.now(ZoneOffset.UTC);
        LocalDate from = asOf.minusDays(Math.max(1, days) - 1L);

        long start = System.nanoTime();
        SqlQueryResult profile = execute(
                "SELECT user_id, register_time, register_dt, register_channel, gender, age_band, "
                + "city, province, district, device_type, os_type, price_level, cuisine_pref_top, "
                + "activity_tier, is_anonymous, order_cnt, paid_order_cnt, total_amount, "
                + "avg_order_amount, refund_cnt, review_cnt, avg_rating, active_days, "
                + "first_active_date, last_active_date, event_cnt, session_cnt, recency_days, "
                + "freq_orders, monetary, rfm_segment, life_stage "
                + "FROM dws.dws_user_profile WHERE user_id = ?",
                new Object[]{userId}, "user_profile");

        SqlQueryResult retention = execute(
                "SELECT user_id, first_active_date, active_days, d1, d3, d7, d14, d30 "
                + "FROM dws.dws_user_retention WHERE user_id = ?",
                new Object[]{userId}, "user_retention");

        // 逐日明细：dt 谓词是这条查询能不能在几秒内返回的全部原因（分区裁剪）。
        SqlQueryResult daily = execute(
                "SELECT dt, pv, click_cnt, scroll_cnt, search_cnt, filter_change_cnt, add_cart_cnt, "
                + "form_submit_cnt, pay_event_cnt, refund_event_cnt, js_error_cnt, "
                + "order_cnt, pay_cnt, refund_cnt, total_amount, "
                + "session_cnt, total_duration_ms, active_hour, active_meal, device_type, city "
                + "FROM dws.dws_user_daily WHERE user_id = ? AND dt >= ? ORDER BY dt DESC",
                new Object[]{userId, from}, "user_daily");

        SqlQueryResult orders = execute(
                "SELECT order_id, restaurant_id, city, status, item_count, actual_amount, "
                + "payment_method, create_time, pay_time "
                + "FROM dwd.dwd_order WHERE user_id = ? AND dt >= ? AND is_paid = true "
                + "ORDER BY create_time DESC LIMIT " + Math.max(1, Math.min(recentOrders, maxRows)),
                new Object[]{userId, from}, "user_orders");

        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("userId", userId);
        out.put("windowFrom", from);
        out.put("profile", profile.getRows());
        out.put("retention", retention.getRows());
        out.put("daily", daily.getRows());
        out.put("recentOrders", orders.getRows());
        out.put("elapsedMs", elapsedMs);
        out.put("source", "spark");
        out.put("note", "这条路径没有预聚合，Spark 对 Hive 里的 dws/dwd 现算；"
                + "耗时随扫描量增长");
        return out;
    }

    // =====================================================================
    // 护栏
    // =====================================================================

    /**
     * 校验并规整一条 SQL。返回的是<b>实际要执行的</b>语句（可能补了 LIMIT），
     * 不是原样回给调用方的那一条。
     */
    String guard(String rawSql) {
        if (rawSql == null || rawSql.isBlank()) {
            throw new IllegalArgumentException("SQL 不能为空");
        }
        String sql = rawSql.trim();
        if (sql.endsWith(";")) {
            sql = sql.substring(0, sql.length() - 1).trim();
        }
        if (sql.indexOf(';') >= 0) {
            throw new IllegalArgumentException("只允许单条语句（发现分号）");
        }
        // 注释符一律拒绝。不是为了好看：`SELECT ... --` 之后换行的内容在某些解析器里
        // 会被忽略，是绕过关键字检查最省事的办法。合法查询不需要注释。
        if (sql.contains("--") || sql.contains("/*") || sql.contains("*/")) {
            throw new IllegalArgumentException("SQL 里不允许出现注释");
        }

        String lower = sql.toLowerCase(Locale.ROOT);
        // 不接受 WITH：CTE 的名字（`WITH t AS (...) SELECT ... FROM t`）在 FROM 后面
        // 不是 `库.表` 的形状，库白名单就形同虚设 —— 与其为它写一套 CTE 名解析，
        // 不如直接不允许，用子查询表达同样的意思。
        if (!lower.startsWith("select")) {
            throw new IllegalArgumentException("只允许 SELECT 查询（不支持 WITH，请改成子查询）");
        }

        Matcher forbidden = FORBIDDEN_KEYWORDS.matcher(sql);
        if (forbidden.find()) {
            throw new IllegalArgumentException("SQL 里不允许出现 " + forbidden.group().toUpperCase(Locale.ROOT));
        }

        Matcher refs = TABLE_REF.matcher(sql);
        List<String> tables = new ArrayList<>();
        while (refs.find()) {
            tables.add(refs.group(1));
        }
        if (tables.isEmpty()) {
            throw new IllegalArgumentException(
                    "没解析出任何表名 —— 查询必须至少引用一个 库.表（库名限定为 " + ALLOWED_DBS + "）");
        }
        for (String t : tables) {
            int dot = t.indexOf('.');
            if (dot <= 0) {
                throw new IllegalArgumentException(
                        "表 " + t + " 没写库名，必须是 库.表 的形式，且库名限定为 " + ALLOWED_DBS);
            }
            String db = t.substring(0, dot).toLowerCase(Locale.ROOT);
            if (!ALLOWED_DBS.contains(db)) {
                throw new IllegalArgumentException("库 " + db + " 不在白名单内（只允许 " + ALLOWED_DBS + "）");
            }
        }

        if (!lower.matches("(?s).*\\blimit\\b.*")) {
            sql = sql + " LIMIT " + maxRows;
        }
        return sql;
    }

    /** 只允许安全字符：user_id 会被拼进 SQL 之外的日志/缓存 key，顺手挡住奇怪输入。 */
    private static void validateId(String name, String value) {
        if (value == null || !SAFE_ID.matcher(value).matches()) {
            throw new IllegalArgumentException(name + " 不合法（只允许字母数字与 _ . : -，长度 1-64）");
        }
    }

    // =====================================================================
    // 执行
    // =====================================================================

    private SqlQueryResult execute(String sql, Object[] params, String operation) {
        if (!isConfigured()) {
            throw new IllegalStateException(
                    "Spark Thrift Server 未配置（analytics.spark.jdbc-url 为空）："
                    + "点查路径不可用，其它预聚合接口不受影响");
        }
        boolean acquired;
        try {
            acquired = permits.tryAcquire(queryTimeoutSeconds + 5L, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("等待 Spark 查询名额时被中断");
        }
        if (!acquired) {
            throw new IllegalStateException("Spark 查询并发已满，请稍后再试");
        }

        long start = System.nanoTime();
        try (Connection conn = openConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            if (params != null) {
                for (int i = 0; i < params.length; i++) {
                    bind(ps, i + 1, params[i]);
                }
            }
            // 两道截断一起用：setMaxRows 在客户端生效，拦住"结果集本身就有千万行"
            // 把 API 的堆撑爆；SQL 里补的 LIMIT 在 Spark 侧生效，让引擎少算一些。
            ps.setMaxRows(maxRows);
            ps.setQueryTimeout(queryTimeoutSeconds);

            try (ResultSet rs = ps.executeQuery()) {
                SqlQueryResult result = readResult(rs, sql);
                result.setElapsedMs((System.nanoTime() - start) / 1_000_000L);
                result.setSource("spark");
                log.info("spark[{}] {} 行 / {} ms", operation, result.getRows().size(), result.getElapsedMs());
                return result;
            }
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException("Spark 查询失败: " + e.getMessage(), e);
        } finally {
            permits.release();
        }
    }

    /**
     * 绑定一个查询参数。
     *
     * <p>不能拿 {@code setObject} 一把梭。Hive 驱动的
     * {@code HivePreparedStatement.setObject}（hive-jdbc 3.1.3）只认 String、六个数字
     * 包装类、Boolean、Character、Timestamp、BigDecimal —— <b>没有
     * {@code java.sql.Date} 这一支</b>，传进去不会退化成字符串，而是直接抛
     * "Can't infer the SQL type to use for an instance of java.sql.Date"。
     *
     * <p>这个异常特别容易查错方向：它读起来像服务端的类型推断问题，实际是
     * <b>客户端驱动在发请求之前</b>抛的 —— 所以 STS 日志里干干净净，Spark 版本也没
     * 问题，症状只是"点查 503、而 SQL 控制台同一条 SQL 正常"（控制台的 SQL 没有
     * 占位符，压根不走这条绑定路径）。
     *
     * <p>日期一律按 ISO 字符串传。理由不是"绕过限制"而是语义本来就相等：上面那些
     * 分支里，凡非数字的最终都调 {@code setString}，即参数到服务端时**永远是字符串**，
     * 传 {@code "2026-09-03"} 与"驱动支持的 Date"在线路上是同一串字节。而与
     * {@code dt} 这类分区列比较时，Spark 自己按列的类型（STRING 或 DATE）去转型，
     * 效果和手写 {@code dt >= '2026-09-03'} 完全一样 —— SQL 控制台里能直接写日期
     * 字面量，走的就是同一条路。
     */
    private static void bind(PreparedStatement ps, int index, Object value) throws SQLException {
        if (value instanceof LocalDate d) {
            ps.setString(index, d.toString());
        } else if (value instanceof LocalDateTime dt) {
            // ISO 的 'T' 分隔符不是 Hive 认识的时间字面量形状，换成空格。
            ps.setString(index, dt.toString().replace('T', ' '));
        } else if (value instanceof Date d) {
            ps.setString(index, d.toLocalDate().toString());
        } else {
            ps.setObject(index, value);
        }
    }

    private Connection openConnection() throws java.sql.SQLException {
        if (user.isEmpty()) {
            return DriverManager.getConnection(jdbcUrl);
        }
        return DriverManager.getConnection(jdbcUrl, user, password);
    }

    private SqlQueryResult readResult(ResultSet rs, String sql) throws java.sql.SQLException {
        ResultSetMetaData md = rs.getMetaData();
        int n = md.getColumnCount();
        List<String> columns = new ArrayList<>(n);
        for (int i = 1; i <= n; i++) {
            // 用 label 不用 name：label 认 `AS` 别名，写 SQL 的人期望看到的就是别名。
            columns.add(md.getColumnLabel(i));
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        boolean truncated = false;
        while (rs.next()) {
            if (rows.size() >= maxRows) {
                truncated = true;
                break;
            }
            Map<String, Object> row = new LinkedHashMap<>();
            for (int i = 1; i <= n; i++) {
                row.put(columns.get(i - 1), normalize(rs.getObject(i)));
            }
            rows.add(row);
        }
        SqlQueryResult result = new SqlQueryResult();
        result.setColumns(columns);
        result.setRows(rows);
        result.setSql(sql);
        result.setTruncated(truncated);
        return result;
    }

    /**
     * 把 JDBC 的时间类型换成 java.time。
     *
     * <p>不换的话 Jackson 走 {@code java.sql.Timestamp} 的默认序列化，输出里会带上
     * 驱动的时区解释 —— 数据集全程 UTC，而容器默认时区是 Asia/Shanghai，同一条
     * 事件时间在两个接口里会差 8 小时。换成 {@code LocalDateTime} 就没有时区可漂。
     */
    private static Object normalize(Object v) {
        if (v instanceof Timestamp ts) {
            return ts.toLocalDateTime();
        }
        if (v instanceof java.sql.Date d) {
            return d.toLocalDate();
        }
        if (v instanceof java.sql.Time t) {
            return t.toLocalTime();
        }
        if (v instanceof LocalDateTime || v instanceof LocalDate || v instanceof BigDecimal) {
            return v;
        }
        return v;
    }
}
