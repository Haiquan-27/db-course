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
import java.util.Timer;
import java.util.TimerTask;

/**
 * 实时统计落 MySQL —— t_rt_event_stats_daily / t_rt_event_stats_hourly。
 *
 * 这两张表是"实时"这一侧的落点：Flink 每 5 分钟把窗口计数 upsert 进来，
 * 前端看板查它们就能看到"今天各类事件正在长"。
 * ads_event_daily 则是 Spark 次日算出来的 T+1 口径 —— 两者口径不同，
 * 同一个页面上对不齐是正常的。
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
    /**
     * 定时兜底 flush 的间隔。
     *
     * <p>只靠 BATCH_SIZE 攒批在这里是错的：统计窗口的 key 是 {@code dt|event_name}，
     * 回放固定一天时一个 5 分钟窗口只产出十几个结果行，攒满 100 行要 ~40 分钟 ——
     * 实时面板会有 40 分钟"一动不动"，看起来像链路断了。定时器把"多久可见"
     * 从批大小里解耦出来，最多延迟这么久就落库一次。
     */
    private static final long MAX_FLUSH_DELAY_MS = 30_000L;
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
    private transient Timer flushTimer;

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
        // 守护线程定时器：invoke 只会在窗口关闭时成批到来，间隔可达 5 分钟，
        // 光靠 invoke 里的判断无法做到"30 秒内可见"，所以把 flush 挪到一个定时线程。
        flushTimer = new Timer("mysql-stats-flush", true);
        flushTimer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                synchronized (MysqlStatsSink.this) {
                    if (batch != null && !batch.isEmpty()) {
                        flushBestEffort();
                    }
                }
            }
        }, MAX_FLUSH_DELAY_MS, MAX_FLUSH_DELAY_MS);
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
        // 与定时 flush 互斥：batch/connection 两个线程共用，不加锁会并发 addBatch。
        synchronized (this) {
            batch.add(result);
            if (batch.size() >= BATCH_SIZE) {
                flushBestEffort();
            }
        }
    }

    /**
     * Best-effort sink：一次 MySQL 失败（死锁、断连）**不能**让整个 ETL 作业 failover。
     * 丢掉这一批、重连、继续消费；丢的数是"偏少"的那一半偏差，见类注释。
     */
    private void flushBestEffort() {
        try {
            flushWithRetry();
        } catch (Exception e) {
            LOG.error("MySQL stats sink flush failed after retries; dropping batch of {} rows to avoid job failover: {}",
                    batch.size(), e.toString());
            try { connection.rollback(); } catch (SQLException ignored) {}
            batch.clear();
            try { reconnect(); } catch (Exception rc) {
                LOG.warn("stats sink reconnect after failure also failed", rc);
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
        synchronized (this) {
            if (flushTimer != null) {
                flushTimer.cancel();
            }
            try {
                flushWithRetry();
            } catch (Exception e) {
                LOG.warn("Failed to flush stats on close", e);
            }
            if (stmt != null) stmt.close();
            if (connection != null) connection.close();
        }
    }
}
