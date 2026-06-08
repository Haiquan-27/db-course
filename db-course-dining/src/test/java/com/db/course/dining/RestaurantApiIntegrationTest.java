package com.db.course.dining;

import com.db.course.common.dto.PageResult;
import com.db.course.dining.vo.MenuVO;
import com.db.course.dining.vo.RestaurantDetailVO;
import com.db.course.dining.vo.RestaurantVO;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for Restaurant API endpoints.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@ActiveProfiles("test")
class RestaurantApiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private RedisConnectionFactory redisConnectionFactory;

    @MockBean
    private StringRedisTemplate stringRedisTemplate;

    @Test
    void listRestaurants_withDefaultParams_returns200AndValidJson() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data").isMap())
                .andExpect(jsonPath("$.data.total").isNumber())
                .andExpect(jsonPath("$.data.list").isArray())
                .andExpect(jsonPath("$.data.list.length()").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.data.list[0].restaurant_id").isString())
                .andExpect(jsonPath("$.data.list[0].name").isString())
                .andExpect(jsonPath("$.data.list[0].cuisine_type").isString());
    }

    @Test
    void listRestaurants_withCuisineFilter_returnsFilteredResults() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants")
                        .param("cuisine", "zhongcan")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.list[*].cuisine_type", everyItem(is("zhongcan"))));
    }

    @Test
    void listRestaurants_withCityFilter_returnsFilteredResults() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants")
                        .param("city", "北京")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.list[*].city", everyItem(is("北京"))));
    }

    @Test
    void listRestaurants_withKeyword_returnsMatchingResults() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants")
                        .param("keyword", "火锅")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.total").value(greaterThanOrEqualTo(1)));
    }

    @Test
    void getRestaurantDetail_withValidId_returnsDetail() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants/{id}", "r_001")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.restaurant_id").value("r_001"))
                .andExpect(jsonPath("$.data.name").value("老北京炸酱面馆"))
                .andExpect(jsonPath("$.data.cuisine_type").value("zhongcan"))
                .andExpect(jsonPath("$.data.menu_categories").isArray());
    }

    @Test
    void getRestaurantDetail_withInvalidId_returnsFail() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants/{id}", "r_nonexistent")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(-1))
                .andExpect(jsonPath("$.message").value("Restaurant not found"));
    }

    @Test
    void getMenu_withRestaurantId_returnsCategoriesAndItems() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants/{id}/menu", "r_001")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.categories").isArray())
                .andExpect(jsonPath("$.data.categories.length()").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.data.categories[0].category_id").isString())
                .andExpect(jsonPath("$.data.categories[0].name").isString())
                .andExpect(jsonPath("$.data.categories[0].dishes").isArray())
                .andExpect(jsonPath("$.data.items").isArray())
                .andExpect(jsonPath("$.data.items[0].dish_id").isString())
                .andExpect(jsonPath("$.data.items[0].name").isString())
                .andExpect(jsonPath("$.data.items[0].price").isNumber());
    }

    @Test
    void getMenu_withCategoryFilter_returnsFilteredItems() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants/{id}/menu", "r_001")
                        .param("categoryId", "cat_001")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data.items").isArray())
                .andExpect(jsonPath("$.data.items.length()").value(greaterThanOrEqualTo(1)));
    }

    @Test
    void searchSuggestions_returnsArray() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants/search/suggestions")
                        .param("keyword", "老北京")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data").isArray())
                .andExpect(jsonPath("$.data[0]").isString());
    }

    @Test
    void searchSuggestions_withEmptyKeyword_returnsEmptyArray() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants/search/suggestions")
                        .param("keyword", "")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data").isArray())
                .andExpect(jsonPath("$.data.length()").value(0));
    }

    @Test
    void recommendations_withCity_returnsList() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants/recommendations")
                        .param("city", "北京")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data").isArray())
                .andExpect(jsonPath("$.data.length()").value(greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.data[0].city").value("北京"));
    }

    @Test
    void recommendations_withoutCity_returnsEmptyOrAll() throws Exception {
        mockMvc.perform(get("/api/v1/restaurants/recommendations")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(0))
                .andExpect(jsonPath("$.data").isArray());
    }
}
