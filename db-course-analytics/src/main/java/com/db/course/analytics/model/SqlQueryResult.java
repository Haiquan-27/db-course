package com.db.course.analytics.model;

import lombok.Data;

import java.util.List;
import java.util.Map;

/**
 * 单用户点查的返回：动态列 + 动态行。
 *
 * <p>为什么不给它一个强类型 DTO：{@code dws_user_profile} 有 32 列、
 * {@code dws_user_daily} 有 22 列，而且"看一个用户的所有信息"这个需求本身就意味着
 * 结果形状会随分析需要变。为它写 DTO 等于每加一列就要改三处（Spark 的 COLS、
 * Hive DDL、这里的 DTO），而这条路径的价值恰恰是"不用预先聚合、想查什么查什么"。
 *
 * <p>{@code elapsedMs} 和 {@code source} 是<b>刻意</b>放进响应体的：这条路径比其它
 * 端点慢两三个数量级，是这门课要对照的东西。让前端把耗时直接显示在页面上，
 * 比写在文档里更有说服力。
 */
@Data
public class SqlQueryResult {

    /** 列名，顺序与每行的 Map 无关（Map 无序，前端按这个列表取值）。 */
    private List<String> columns;

    private List<Map<String, Object>> rows;

    /** 服务端执行耗时（毫秒）。 */
    private long elapsedMs;

    /** 数据来源：{@code spark} = Spark Thrift Server 现算；{@code mysql} = ADS 预聚合。 */
    private String source;

    /** 实际执行的 SQL。回显给使用者，让"这条查询为什么慢"可以自己看清楚。 */
    private String sql;

    /** 是否因为超过 maxRows 被截断。 */
    private boolean truncated;
}
