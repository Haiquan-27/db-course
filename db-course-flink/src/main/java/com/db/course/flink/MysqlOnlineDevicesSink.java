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
 * 分钟级在线设备数落 MySQL —— t_rt_online_devices。
 *
 * 与 MysqlStatsSink 的区别在 ON DUPLICATE KEY UPDATE：
 * 统计表是**累加**（cnt = cnt + VALUES(cnt)），因为它每个窗口只给了"新增多少"；
 * 这里是**取较大值**（online_uv = GREATEST(online_uv, VALUES(online_uv))），
 * 因为每一窗给的是"这一分钟有多少设备"，是快照而不是增量。
 *
 * 为什么不是直接覆盖：
 *   1. 一个模拟分钟的记录可能跨两个墙钟分钟到达（回放器是 60x，模拟 1 分钟
 *      约等于墙钟 1 秒，边界上会被切到两个窗），两个窗各自只看到一部分设备；
 *      取大者至少不会把已经看到的整分钟数改小。
 *   2. 回放器每个循环会重放同一天，同一个 (dt, minute) 会再来一遍；
 *      覆盖写会让曲线在重放期间来回抖。
 *
 * 仍然是 best-effort：MySQL 失败只丢这一批并重连，不让整个 ETL 作业 failover
 * —— 理由与 MysqlStatsSink 相同，见那个类的注释。
 */
public class MysqlOnlineDevicesSink extends RichSinkFunction<MinuteOnlineResult> {

    private static final long serialVersionUID = 1L;
    private static final int BATCH_SIZE = 100;
    private static final int MAX_RETRIES = 3;
    private static final long RETRY_DELAY_MS = 500;
    /**
     * 定时兜底 flush 的间隔，理由与 {@link MysqlStatsSink} 相同：invoke 只在窗口关闭时
     * 成批到来，低峰期（事件少、key 少）攒不满 100 行，曲线会停在上一批。
     */
    private static final long MAX_FLUSH_DELAY_MS = 30_000L;
    private static final Logger LOG = LoggerFactory.getLogger(MysqlOnlineDevicesSink.class);

    private static final String SQL_UPSERT =
            "INSERT INTO t_rt_online_devices (dt, minute_of_day, online_uv) VALUES (?, ?, ?) "
          + "ON DUPLICATE KEY UPDATE online_uv = GREATEST(online_uv, VALUES(online_uv))";

    private final String jdbcUrl;
    private final String username;
    private final String password;

    private transient Connection connection;
    private transient PreparedStatement stmt;
    private transient List<MinuteOnlineResult> batch;
    private transient Timer flushTimer;

    public MysqlOnlineDevicesSink(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        Class.forName("com.mysql.cj.jdbc.Driver");
        reconnect();
        flushTimer = new Timer("mysql-online-flush", true);
        flushTimer.scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                synchronized (MysqlOnlineDevicesSink.this) {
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
        stmt = connection.prepareStatement(SQL_UPSERT);
        if (batch == null) {
            batch = new ArrayList<>();
        }
    }

    @Override
    public void invoke(MinuteOnlineResult result, Context context) throws Exception {
        if (result == null || result.getDt() == null || result.getMinuteOfDay() < 0) {
            return;
        }
        synchronized (this) {
            batch.add(result);
            if (batch.size() >= BATCH_SIZE) {
                flushBestEffort();
            }
        }
    }

    private void flushBestEffort() {
        try {
            flushWithRetry();
        } catch (Exception e) {
            LOG.error("MySQL online-devices sink flush failed after retries; "
                            + "dropping batch of {} rows to avoid job failover: {}",
                    batch.size(), e.toString());
            try { connection.rollback(); } catch (SQLException ignored) {}
            batch.clear();
            try { reconnect(); } catch (Exception rc) {
                LOG.warn("online-devices sink reconnect after failure also failed", rc);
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
                boolean isDeadlock = "40001".equals(state)
                        || e.getMessage().contains("Deadlock")
                        || e.getErrorCode() == 1213;
                if (isDeadlock && attempt < MAX_RETRIES) {
                    LOG.warn("MySQL deadlock on online-devices flush (attempt {}/{}), retrying...",
                            attempt, MAX_RETRIES);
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
        for (MinuteOnlineResult result : batch) {
            stmt.setString(1, result.getDt());
            stmt.setInt(2, result.getMinuteOfDay());
            stmt.setLong(3, result.getOnlineUv());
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
                LOG.warn("Failed to flush online devices on close", e);
            }
            if (stmt != null) stmt.close();
            if (connection != null) connection.close();
        }
    }
}
