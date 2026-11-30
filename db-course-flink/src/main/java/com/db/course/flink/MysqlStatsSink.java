package com.db.course.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * 实时统计落 MySQL —— t_rt_event_stats_daily / t_rt_event_stats_hourly。
 *
 * 这两张表是"实时"这一侧的落点：Flink 每 5 分钟把窗口计数 upsert 进来，
 * 前端看板查它们就能看到"今天各类事件正在长"。
 * 与之对照的 ads_event_daily 是 Spark 次日算出来的 T+1 口径，
 * 两者**故意并存**：一个快而粗，一个慢而准，课上的对比点就在这里。
 *
 * ON DUPLICATE KEY UPDATE 是累加（cnt = cnt + VALUES(cnt)），不是覆盖：
 * 每个窗口的结果是"这一窗新增了多少条"，多窗累加才是当日总数；
 * 覆盖写的话后一窗会把前一窗抹掉。
 *
 * **它不吃作业那侧的 EXACTLY_ONCE。** TrackEventEtlJob 开的是
 * `CheckpointingMode.EXACTLY_ONCE`，但那是 checkpoint 的语义；普通 JDBC sink 不是
 * 两阶段提交 sink（没有事务性 Kafka/文件 sink 那样的 pre-commit），checkpoint 完成前
 * 数据已经落库了，所以这里拿不到精确一次。偏差有两个方向，都在注释里说死：
 *   - 作业重启重放窗口 ⇒ 同一个窗口被累加两次 ⇒ **偏多**
 *   - flush 失败后整批丢弃（见 invoke() 的 catch）⇒ **偏少**
 * 实时看板接受这两者（它回答的是"今天各类事件正在长"），准数由批处理那侧给。
 */
public class MysqlStatsSink extends RichSinkFunction<StatsWindowResult> {

    private static final long serialVersionUID = 1L;
    private static final int BATCH_SIZE = 100;
    private static final int MAX_RETRIES = 3;
    private static final long RETRY_DELAY_MS = 500;
    private static final Logger LOG = LoggerFactory.getLogger(MysqlStatsSink.class);

    /** 统计粒度：daily 写 t_rt_event_stats_daily，hourly 写 t_rt_event_stats_hourly。 */
    public enum Granularity { DAILY, HOURLY }

    private static final String SQL_DAILY =
            "INSERT INTO t_rt_event_stats_daily (dt, event_name, cnt) VALUES (?, ?, ?) "
          + "ON DUPLICATE KEY UPDATE cnt = cnt + VALUES(cnt)";

    private static final String SQL_HOURLY =
            "INSERT INTO t_rt_event_stats_hourly (dt, hour_of_day, event_name, cnt) VALUES (?, ?, ?, ?) "
          + "ON DUPLICATE KEY UPDATE cnt = cnt + VALUES(cnt)";

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final Granularity granularity;

    private transient Connection connection;
    private transient PreparedStatement stmt;
    private transient List<StatsWindowResult> batch;

    public MysqlStatsSink(String jdbcUrl, String username, String password) {
        this(jdbcUrl, username, password, Granularity.DAILY);
    }

    public MysqlStatsSink(String jdbcUrl, String username, String password, Granularity granularity) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.granularity = granularity;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        Class.forName("com.mysql.cj.jdbc.Driver");
        reconnect();
    }

    private void reconnect() throws Exception {
        if (connection != null) {
            try { connection.close(); } catch (SQLException ignored) {}
        }
        connection = DriverManager.getConnection(jdbcUrl, username, password);
        connection.setAutoCommit(false);
        stmt = connection.prepareStatement(granularity == Granularity.HOURLY ? SQL_HOURLY : SQL_DAILY);
        if (batch == null) {
            batch = new ArrayList<>();
        }
    }

    @Override
    public void invoke(StatsWindowResult result, Context context) throws Exception {
        if (result == null || result.getEventName() == null || result.getEventName().isEmpty()) {
            return;
        }
        batch.add(result);
        if (batch.size() >= BATCH_SIZE) {
            try {
                flushWithRetry();
            } catch (Exception e) {
                // Best-effort sink: a MySQL failure (deadlock under high parallelism, connection drop)
                // must NOT fail the whole ETL job. Drop this batch, try to reconnect, keep streaming.
                // A sink exception otherwise triggers a full-pipeline failover restart — see tutorial 03.
                LOG.error("MySQL stats sink flush failed after retries; dropping batch of {} rows to avoid job failover: {}",
                        batch.size(), e.toString());
                try { connection.rollback(); } catch (SQLException ignored) {}
                batch.clear();
                try { reconnect(); } catch (Exception rc) {
                    LOG.warn("stats sink reconnect after failure also failed", rc);
                }
            }
        }
    }

    private void flushWithRetry() throws Exception {
        if (batch.isEmpty()) {
            return;
        }
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                flush();
                return;
            } catch (SQLException e) {
                String state = e.getSQLState();
                // 40001 = serialization failure (deadlock), 40XL1 = Derby deadlock, 1213 = MySQL deadlock
                boolean isDeadlock = "40001".equals(state) || e.getMessage().contains("Deadlock") || e.getErrorCode() == 1213;
                if (isDeadlock && attempt < MAX_RETRIES) {
                    LOG.warn("MySQL deadlock on stats flush (attempt {}/{}), retrying...", attempt, MAX_RETRIES);
                    try { connection.rollback(); } catch (SQLException ignored) {}
                    try { Thread.sleep(RETRY_DELAY_MS * attempt); } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw ie;
                    }
                } else {
                    throw e;
                }
            }
        }
    }

    private void flush() throws SQLException {
        if (batch.isEmpty()) {
            return;
        }
        for (StatsWindowResult result : batch) {
            if (granularity == Granularity.HOURLY) {
                stmt.setString(1, result.getDt());
                stmt.setInt(2, Math.max(0, Math.min(23, result.getHour())));
                stmt.setString(3, result.getEventName());
                stmt.setLong(4, result.getCnt());
            } else {
                stmt.setString(1, result.getDt());
                stmt.setString(2, result.getEventName());
                stmt.setLong(3, result.getCnt());
            }
            stmt.addBatch();
        }
        stmt.executeBatch();
        connection.commit();
        batch.clear();
    }

    @Override
    public void close() throws Exception {
        try {
            flushWithRetry();
        } catch (Exception e) {
            LOG.warn("Failed to flush stats on close", e);
        }
        if (stmt != null) stmt.close();
        if (connection != null) connection.close();
    }
}
