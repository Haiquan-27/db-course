package com.db.course.common.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EventTrendVO {

    private String hour;

    @JsonProperty("page_view")
    private long pageView;

    private long click;
    private long search;
    private long order;
}
