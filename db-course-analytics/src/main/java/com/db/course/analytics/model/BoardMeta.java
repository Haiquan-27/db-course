package com.db.course.analytics.model;

import lombok.Data;

/**
 * 排行榜可选榜单（对应 MySQL {@code ads_board_meta}）。同 {@link DimensionMeta}，
 * 存在的意义是让前端不要硬编码榜单清单。
 */
@Data
public class BoardMeta {

    private String board;
    private String boardCn;
    /** 指标单位：元 / 单 / 份。 */
    private String metricUnit;
    /** 1 = 指标越大名次越前（绝大多数榜单）；0 = 越小越前。 */
    private Integer sortDesc;
}
