package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Cuisine type VO for homepage navigation and search filters.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CuisineVO {

    private String key;

    private String label;

    @JsonProperty("restaurant_count")
    private Integer restaurantCount;
}
