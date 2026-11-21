package com.db.course.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

public class MysqlHeatmapSink extends RichSinkFunction<HeatmapGridPoint> {

    private static final long serialVersionUID = 1L;
    // Windowed heatmap output is one row per (dt,page,gridx,gridy) key per 5-min
    // window, so a batch may never reach 100 while the job is running. Flush each
    // windowed result immediately instead of waiting for a large batch that
    // otherwise only drains on close/cancel (when the connection is torn down).
    private static final int BATCH_SIZE = 1;
    private static final int MAX_RETRIES = 3;
    private static final long RETRY_DELAY_MS = 500;
    private static final Logger LOG = LoggerFactory.getLogger(MysqlHeatmapSink.class);

    private final String jdbcUrl;
    private final String username;
    private final String password;

    private transient Connection connection;
    private transient PreparedStatement gridStmt;
    private transient PreparedStatement elementStmt;
    private transient Map<String, HeatmapGridPoint> gridBatch;
    private transient Map<String, HeatmapElementAccumulator> elementBatch;

    public MysqlHeatmapSink(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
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

        gridStmt = connection.prepareStatement(
                "INSERT INTO t_heatmap_grid (dt, page_url, grid_x, grid_y, click_count) " +
                "VALUES (?, ?, ?, ?, ?) " +
                "ON DUPLICATE KEY UPDATE click_count = click_count + VALUES(click_count)");

        elementStmt = connection.prepareStatement(
                "INSERT INTO t_heatmap_element (dt, page_url, element_id, element_xpath, click_count) " +
                "VALUES (?, ?, ?, ?, ?) " +
                "ON DUPLICATE KEY UPDATE click_count = click_count + VALUES(click_count)");

        gridBatch = new HashMap<>();
        elementBatch = new HashMap<>();
    }

    @Override
    public void invoke(HeatmapGridPoint point, Context context) throws Exception {
        String gridKey = point.getDt() + "|" + point.getPageUrl() + "|" + point.getGridX() + "|" + point.getGridY();
        gridBatch.merge(gridKey, point, (existing, incoming) -> {
            existing.setClickCount(existing.getClickCount() + incoming.getClickCount());
            return existing;
        });

        String elemId = point.getElementId() != null ? point.getElementId() : "";
        String elemXpath = point.getElementXpath() != null ? point.getElementXpath() : "";
        if (!elemId.isEmpty() || !elemXpath.isEmpty()) {
            String elemKey = point.getDt() + "|" + point.getPageUrl() + "|" + elemId + "|" + elemXpath;
            elementBatch.merge(elemKey,
                    new HeatmapElementAccumulator(point.getDt(), point.getPageUrl(), elemId, elemXpath, point.getClickCount()),
                    (existing, incoming) -> {
                        existing.clickCount += incoming.clickCount;
                        return existing;
                    });
        }

        int totalSize = gridBatch.size() + elementBatch.size();
        if (totalSize >= BATCH_SIZE) {
            try {
                flushWithRetry();
            } catch (Exception e) {
                // Best-effort sink: a MySQL failure (deadlock under high parallelism, connection drop)
                // must NOT fail the whole ETL job. Drop this batch, try to reconnect, keep streaming.
                // A sink exception otherwise triggers a full-pipeline failover restart — which clears
                // event-time window state (windows never fire) and strands HDFS in-progress files.
                LOG.error("MySQL heatmap sink flush failed after retries; dropping batch of {} rows to avoid job failover: {}",
                        totalSize, e.toString());
                try { connection.rollback(); } catch (SQLException ignored) {}
                gridBatch.clear();
                elementBatch.clear();
                try { reconnect(); } catch (Exception rc) {
                    LOG.warn("heatmap sink reconnect after failure also failed", rc);
                }
            }
        }
    }

    private void flushWithRetry() throws Exception {
        if (gridBatch.isEmpty() && elementBatch.isEmpty()) return;

        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                flush();
                return;
            } catch (SQLException e) {
                String state = e.getSQLState();
                boolean isDeadlock = "40001".equals(state) || e.getMessage().contains("Deadlock") || e.getErrorCode() == 1213;
                if (isDeadlock && attempt < MAX_RETRIES) {
                    LOG.warn("MySQL deadlock on heatmap flush (attempt {}/{}), retrying...", attempt, MAX_RETRIES);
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
        if (gridBatch.isEmpty() && elementBatch.isEmpty()) return;

        for (HeatmapGridPoint point : gridBatch.values()) {
            gridStmt.setString(1, point.getDt());
            gridStmt.setString(2, point.getPageUrl());
            gridStmt.setInt(3, point.getGridX());
            gridStmt.setInt(4, point.getGridY());
            gridStmt.setInt(5, point.getClickCount());
            gridStmt.addBatch();
        }
        gridStmt.executeBatch();

        for (HeatmapElementAccumulator elem : elementBatch.values()) {
            elementStmt.setString(1, elem.dt);
            elementStmt.setString(2, elem.pageUrl);
            elementStmt.setString(3, elem.elementId);
            elementStmt.setString(4, elem.elementXpath);
            elementStmt.setInt(5, elem.clickCount);
            elementStmt.addBatch();
        }
        elementStmt.executeBatch();

        connection.commit();
        gridBatch.clear();
        elementBatch.clear();
    }

    @Override
    public void close() throws Exception {
        try {
            flushWithRetry();
        } catch (Exception e) {
            LOG.warn("Failed to flush heatmap on close", e);
        }
        if (gridStmt != null) gridStmt.close();
        if (elementStmt != null) elementStmt.close();
        if (connection != null) connection.close();
    }

    private static class HeatmapElementAccumulator {
        final String dt;
        final String pageUrl;
        final String elementId;
        final String elementXpath;
        int clickCount;

        HeatmapElementAccumulator(String dt, String pageUrl, String elementId, String elementXpath, int clickCount) {
            this.dt = dt;
            this.pageUrl = pageUrl;
            this.elementId = elementId;
            this.elementXpath = elementXpath;
            this.clickCount = clickCount;
        }
    }
}
