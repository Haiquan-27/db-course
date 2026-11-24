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

public class MysqlStatsSink extends RichSinkFunction<StatsWindowResult> {

    private static final long serialVersionUID = 1L;
    private static final int BATCH_SIZE = 100;
    private static final int MAX_RETRIES = 3;
    private static final long RETRY_DELAY_MS = 500;
    private static final Logger LOG = LoggerFactory.getLogger(MysqlStatsSink.class);

    /** 统计粒度：daily 写 t_track_stats_daily，hourly 写 t_track_stats_hourly。 */
    public enum Granularity { DAILY, HOURLY }

    private static final String SQL_DAILY =
            "INSERT INTO t_track_stats_daily (dt, page_url, event_type, event_count, unique_devices, avg_duration_ms) " +
            "VALUES (?, ?, ?, ?, ?, ?) " +
            "ON DUPLICATE KEY UPDATE " +
            "  event_count = event_count + VALUES(event_count), " +
            "  unique_devices = unique_devices + VALUES(unique_devices), " +
            "  avg_duration_ms = (avg_duration_ms + VALUES(avg_duration_ms)) / 2";

    private static final String SQL_HOURLY =
            "INSERT INTO t_track_stats_hourly (dt, stat_hour, page_url, event_type, event_count, unique_devices, avg_duration_ms) " +
            "VALUES (?, ?, ?, ?, ?, ?, ?) " +
            "ON DUPLICATE KEY UPDATE " +
            "  event_count = event_count + VALUES(event_count), " +
            "  unique_devices = unique_devices + VALUES(unique_devices), " +
            "  avg_duration_ms = (avg_duration_ms + VALUES(avg_duration_ms)) / 2";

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
        if (batch == null) batch = new ArrayList<>();
    }

    @Override
    public void invoke(StatsWindowResult result, Context context) throws Exception {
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
        if (batch.isEmpty()) return;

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
        if (batch.isEmpty()) return;

        for (StatsWindowResult result : batch) {
            if (granularity == Granularity.HOURLY) {
                stmt.setString(1, result.getDt());
                stmt.setInt(2, Math.max(0, Math.min(23, result.getHour())));
                stmt.setString(3, result.getPageUrl());
                stmt.setString(4, result.getEventType());
                stmt.setLong(5, result.getEventCount());
                stmt.setInt(6, result.getUniqueDevices());
                stmt.setInt(7, result.getAvgDurationMs());
            } else {
                stmt.setString(1, result.getDt());
                stmt.setString(2, result.getPageUrl());
                stmt.setString(3, result.getEventType());
                stmt.setLong(4, result.getEventCount());
                stmt.setInt(5, result.getUniqueDevices());
                stmt.setInt(6, result.getAvgDurationMs());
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
