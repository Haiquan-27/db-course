package com.db.course.flink;

import com.db.course.common.entity.TrackEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Flink FlatMapFunction that extracts click coordinate data from TrackEvents
 * and normalizes to a 20x20 grid for heatmap visualization.
 *
 * Only processes events with event_type="click" and valid click_x/click_y in extra_data.
 */
public class HeatmapAggregator implements FlatMapFunction<TrackEvent, HeatmapGridPoint> {

    private static final long serialVersionUID = 1L;
    private static final int GRID_SIZE = 20;
    // MySQL 目标列 t_heatmap_grid.dt / t_heatmap_element.dt 是 DATE 类型。
    // 必须输出 ISO 的 yyyy-MM-dd，sink 的 setString() 才会被 MySQL 接受；
    // yyyyMMdd 会被判为非法 DATE 字面量并静默丢弃，热力图因此永远为空。
    private static final DateTimeFormatter DT_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();

    @Override
    public void flatMap(TrackEvent event, Collector<HeatmapGridPoint> out) {
        if (event == null || !"click".equals(event.getEventType())) {
            return;
        }
        if (event.getExtraData() == null || event.getExtraData().isEmpty()) {
            return;
        }

        try {
            JsonNode extra = JSON_MAPPER.readTree(event.getExtraData());

            JsonNode clickXNode = extra.get("click_x");
            JsonNode clickYNode = extra.get("click_y");
            JsonNode vpWidthNode = extra.get("viewport_width");
            JsonNode vpHeightNode = extra.get("viewport_height");

            if (clickXNode == null || clickYNode == null || vpWidthNode == null || vpHeightNode == null) {
                return;
            }

            double clickX = clickXNode.asDouble();
            double clickY = clickYNode.asDouble();
            double vpWidth = vpWidthNode.asDouble();
            double vpHeight = vpHeightNode.asDouble();

            if (vpWidth <= 0 || vpHeight <= 0) return;

            // Normalize to percentage and map to grid cell
            double pctX = Math.min(Math.max((clickX / vpWidth) * 100.0, 0), 99.9);
            double pctY = Math.min(Math.max((clickY / vpHeight) * 100.0, 0), 99.9);

            int gridX = Math.min((int) (pctX / (100.0 / GRID_SIZE)), GRID_SIZE - 1);
            int gridY = Math.min((int) (pctY / (100.0 / GRID_SIZE)), GRID_SIZE - 1);

            String dt = event.getEventTime() != null ? event.getEventTime().format(DT_FORMATTER) : "unknown";
            String pageUrl = event.getPageUrl() != null ? event.getPageUrl() : "unknown";

            String elementId = event.getElementId() != null ? event.getElementId() : "";
            String elementXpath = "";
            JsonNode xpathNode = extra.get("element_xpath");
            if (xpathNode != null && !xpathNode.isNull()) {
                elementXpath = xpathNode.asText("");
            }

            out.collect(HeatmapGridPoint.builder()
                    .dt(dt)
                    .pageUrl(pageUrl)
                    .gridX(gridX)
                    .gridY(gridY)
                    .elementId(elementId)
                    .elementXpath(elementXpath)
                    .clickCount(1)
                    .build());

        } catch (Exception e) {
            // Skip events with invalid extra_data JSON
        }
    }
}
