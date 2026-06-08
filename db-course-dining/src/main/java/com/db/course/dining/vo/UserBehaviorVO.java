package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/**
 * User behavior summary VO.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class UserBehaviorVO {

    @JsonProperty("recent_views")
    private List<ViewRecord> recentViews;

    @JsonProperty("recent_searches")
    private List<String> recentSearches;

    @JsonProperty("order_stats")
    private OrderStats orderStats;

    /**
     * View record.
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ViewRecord {
        @JsonProperty("restaurant_id")
        private String restaurantId;

        @JsonProperty("restaurant_name")
        private String restaurantName;

        @JsonProperty("view_time")
        private String viewTime;
    }

    /**
     * Order statistics.
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderStats {
        @JsonProperty("total_orders")
        private Integer totalOrders;

        @JsonProperty("total_spend")
        private String totalSpend;

        @JsonProperty("status_distribution")
        private Map<String, Integer> statusDistribution;
    }
}
