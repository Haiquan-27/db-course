package com.db.course.dining.vo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * Menu grouped by categories VO.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class MenuVO {

    @JsonProperty("categories")
    private List<CategoryVO> categories;

    @JsonProperty("items")
    private List<MenuItemVO> items;

    /**
     * Category with items.
     */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class CategoryVO {
        @JsonProperty("category_id")
        private String categoryId;

        private String name;

        @JsonProperty("sort_order")
        private Integer sortOrder;

        @JsonProperty("dishes")
        private List<MenuItemVO> dishes;
    }
}
