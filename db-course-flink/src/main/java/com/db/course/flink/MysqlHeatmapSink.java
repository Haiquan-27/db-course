package com.db.course.flink;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * MySQL sink for aggregated heatmap grid and element ranking data.
 *
 * Uses INSERT ... ON DUPLICATE KEY UPDATE for idempotent writes.
 * Batches records and flushes every BATCH_SIZE records.
 *
 * Expects the following MySQL tables:
 * - t_heatmap_grid (dt, page_url, grid_x, grid_y, click_count)
 * - t_heatmap_element (dt, page_url, element_id, element_xpath, click_count)
 */
public class MysqlHeatmapSink extends RichSinkFunction<HeatmapGridPoint> {

    private static final long serialVersionUID = 1L;
    private static final int BATCH_SIZE = 100;

    private final String jdbcUrl;
    private final String username;
    private final String password;

    private transient Connection connection;
    private transient PreparedStatement gridStmt;
    private transient PreparedStatement elementStmt;

    // Batch accumulation for grid: key = "dt|pageUrl|gridX|gridY" -> click_count
    private transient Map<String, HeatmapGridPoint> gridBatch;
    // Batch accumulation for element: key = "dt|pageUrl|elementId|elementXpath" -> click_count
    private transient Map<String, HeatmapElementAccumulator> elementBatch;

    /**
     * Create sink with explicit JDBC connection parameters.
     */
    public MysqlHeatmapSink(String jdbcUrl, String username, String password) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        Class.forName("com.mysql.cj.jdbc.Driver");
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
        // Accumulate grid point
        String gridKey = point.getDt() + "|" + point.getPageUrl() + "|" + point.getGridX() + "|" + point.getGridY();
        gridBatch.merge(gridKey, point, (existing, incoming) -> {
            existing.setClickCount(existing.getClickCount() + incoming.getClickCount());
            return existing;
        });

        // Accumulate element (only if element info is present)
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

        // Flush when batch is full
        int totalSize = gridBatch.size() + elementBatch.size();
        if (totalSize >= BATCH_SIZE) {
            flush();
        }
    }

    private void flush() throws Exception {
        if (gridBatch.isEmpty() && elementBatch.isEmpty()) return;

        // Flush grid batch
        for (HeatmapGridPoint point : gridBatch.values()) {
            gridStmt.setString(1, point.getDt());
            gridStmt.setString(2, point.getPageUrl());
            gridStmt.setInt(3, point.getGridX());
            gridStmt.setInt(4, point.getGridY());
            gridStmt.setInt(5, point.getClickCount());
            gridStmt.addBatch();
        }
        gridStmt.executeBatch();

        // Flush element batch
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
            flush();
        } catch (Exception e) {
            // Best-effort flush on close
        }
        if (gridStmt != null) gridStmt.close();
        if (elementStmt != null) elementStmt.close();
        if (connection != null) connection.close();
    }

    /** Simple accumulator for element click counts. */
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
