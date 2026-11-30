package com.db.course.analytics.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * 趋势图的一个点：{@code dt → value}（外加一个可选的维度）。
 *
 * <p>趋势接口（总览/事件/漏斗）返回的都是这个形状，前端一套折线组件就能画完。
 * 之所以不给每个趋势单独造一个 DTO：它们的差别只在 {@code value} 是 PV、用户数还是
 * 转化率，形状完全一样；分开定义的结果是三个几乎相同的类和一个只会抄来抄去的转换层。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class TrendPoint {

    @JsonFormat(pattern = "yyyy-MM-dd")
    private LocalDate dt;

    /** 可选的系列名（事件分析按 event_name 分组时用它）。 */
    private String series;

    private BigDecimal value;
}
