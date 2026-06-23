package com.db.course.flink;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * POJO representing an aggregated heatmap grid point.
 * Emitted by HeatmapAggregator for each click event with valid coordinates.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class HeatmapGridPoint {
    private String dt;          // yyyyMMdd
    private String pageUrl;
    private int gridX;          // 0-19
    private int gridY;          // 0-19
    private String elementId;
    private String elementXpath;
    private int clickCount;     // always 1 from aggregator, summed in window
}
