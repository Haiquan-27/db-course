package com.db.course.analytics.model;

import lombok.Data;

/**
 * 分布分析可选维度（对应 MySQL {@code ads_dimension_meta}）。
 *
 * <p>存在的意义是<b>让前端不要硬编码维度清单</b>：加一个维度要同时改 Spark、DDL、
 * 前端三处，必然会漂移（前端下拉里有一个后端永远算不出来的维度，点下去就是空图）。
 * 前端启动时拉这个接口把下拉填上。
 */
@Data
public class DimensionMeta {

    private String subject;
    private String dimension;
    private String dimensionCn;
    /** 区间单位：天 / 元 / 次 / 时。 */
    private String bucketUnit;
    private String remark;
}
