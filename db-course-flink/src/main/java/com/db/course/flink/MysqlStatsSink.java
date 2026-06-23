package com.db.course.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;

/**
 * MySQL sink for daily track stats aggregation.
 *
 * Writes to t_track_stats_daily using INSERT ... ON DUPLICATE KEY UPDATE
 * for idempotent writes. Batches records and flushes every BATCH_SIZE records.
 */
public class MysqlStatsSink extends RichSinkFunction<StatsWindowResult> {

    private static final long serialVersionUID = 1L;
    private static final int BATCH_SIZE = 100;

    private final String jdbcUrl;
    private final String username;
    private final String password;

    private transient Connection connection;
    private transient PreparedStatement stmt;
    private transient List<StatsWindowResult> batch;

    public MysqlStatsSink(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        Class.forName("com.mysql.cj.jdbc.Driver");
        connection = DriverManager.getConnection(jdbcUrl, username, password);
        connection.setAutoCommit(false);

        stmt = connection.prepareStatement(
                "INSERT INTO t_track_stats_daily (dt, page_url, event_type, event_count, unique_devices, avg_duration_ms) " +
                "VALUES (?, ?, ?, ?, ?, ?) " +
                "ON DUPLICATE KEY UPDATE " +
                "  event_count = event_count + VALUES(event_count), " +
                "  unique_devices = unique_devices + VALUES(unique_devices), " +
                "  avg_duration_ms = (avg_duration_ms + VALUES(avg_duration_ms)) / 2");

        batch = new ArrayList<>();
    }

    @Override
    public void invoke(StatsWindowResult result, Context context) throws Exception {
        batch.add(result);
        if (batch.size() >= BATCH_SIZE) {
            flush();
        }
    }

    private void flush() throws Exception {
        if (batch.isEmpty()) return;

        for (StatsWindowResult result : batch) {
            stmt.setString(1, result.getDt());
            stmt.setString(2, result.getPageUrl());
            stmt.setString(3, result.getEventType());
            stmt.setLong(4, result.getEventCount());
            stmt.setInt(5, result.getUniqueDevices());
            stmt.setInt(6, result.getAvgDurationMs());
            stmt.addBatch();
        }
        stmt.executeBatch();
        connection.commit();
        batch.clear();
    }

    @Override
    public void close() throws Exception {
        try {
            flush();
        } catch (Exception e) {
            // Best-effort flush on close
        }
        if (stmt != null) stmt.close();
        if (connection != null) connection.close();
    }
}
