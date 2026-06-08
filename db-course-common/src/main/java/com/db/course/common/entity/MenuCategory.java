package com.db.course.common.entity;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import lombok.Data;

/**
 * Menu category entity mapping to t_menu_category table.
 */
@Data
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public class MenuCategory {

    @JsonProperty("category_id")
    private String categoryId;

    @JsonProperty("restaurant_id")
    private String restaurantId;

    private String name;

    @JsonProperty("sort_order")
    private Integer sortOrder;
}
