package com.db.course.analytics.controller;

import com.db.course.analytics.model.RetentionCohort;
import com.db.course.analytics.model.SqlQueryResult;
import com.db.course.analytics.service.AdsQueryService;
import com.db.course.analytics.service.SparkQueryService;
import com.db.course.analytics.support.QueryWindow;
import com.db.course.common.dto.ApiResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * 留存分析 + 单用户点查。
 *
 * <p>这个 controller 里同时住着快慢两条路径，是刻意的对照：
 * <ul>
 *   <li>{@code /cohort}、{@code /days} —— 队列留存矩阵，来自 ADS 预聚合，毫秒级</li>
 *   <li>{@code /user/{userId}}、{@code /query} —— 与单个用户相关，走 Spark Thrift Server
 *       对 Hive 里的 DWS/DWD 现算，秒级</li>
 * </ul>
 * 页面上把两者放进同一个标签页，耗时差就是这门课要讲的东西：<b>能提前算的都提前算了，
 * 剩下没法提前算的（100 万个用户各自的明细）只能现查</b>。
 */
@RestController
@RequestMapping("/api/analytics/retention")
@RequiredArgsConstructor
public class RetentionController {

    private final AdsQueryService adsQueryService;
    private final SparkQueryService sparkQueryService;

    /**
     * 队列留存矩阵。第 0 天是用户的<b>首次活跃日</b>，不是注册日 —— 数据集里注册与
     * 首活可以差好几天，用注册日会让 day_0 自己都不是 100%。
     *
     * @param maxDayN 最大看第几日，默认 30
     */
    @GetMapping("/cohort")
    public ApiResponse<List<RetentionCohort>> cohort(
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(defaultValue = "30") int maxDayN) {
        // 留存看的是"从哪天开始的一批人后来还回来没有"，窗口默认给 90 天：
        // 队列本身要铺开，30 天只够放下一列 d30。
        QueryWindow w = QueryWindow.of(from, to, 90);
        if (maxDayN < 0 || maxDayN > 365) {
            throw new IllegalArgumentException("maxDayN 要在 0..365 之间，收到 " + maxDayN);
        }
        return ApiResponse.ok(adsQueryService.retentionCohort(w.from(), w.to(), maxDayN));
    }

    /** 库里实际算过的第 N 日（0/1/3/7/14/30），供前端填选择器。 */
    @GetMapping("/days")
    public ApiResponse<List<Integer>> days() {
        return ApiResponse.ok(adsQueryService.retentionDays());
    }

    /**
     * 单用户点查：这个用户这一年到底干了什么。
     *
     * <p><b>慢路径。</b>四张不同粒度的表分别查（快照画像 / 留存标记 / 逐日明细 / 近期订单），
     * 秒级返回。响应里的 {@code elapsedMs} 是刻意的 —— 让页面上直接显示这个数字，比在
     * 文档里写"点查比较慢"有说服力。
     *
     * @param days         逐日明细往回看多少天，默认 90。这个参数不只是"看多少"：
     *                     {@code dws_user_daily} 按 dt 分区，只有带上日期谓词才能做
     *                     分区裁剪 —— 去掉它，同一个查询会从秒级变成分钟级。
     * @param recentOrders 最多带几笔已支付订单，默认 20
     */
    @GetMapping("/user/{userId}")
    public ApiResponse<Map<String, Object>> user(@PathVariable String userId,
                                                @RequestParam(defaultValue = "90") int days,
                                                @RequestParam(defaultValue = "20") int recentOrders) {
        if (days < 1 || days > 3650) {
            throw new IllegalArgumentException("days 要在 1..3650 之间，收到 " + days);
        }
        return ApiResponse.ok(sparkQueryService.userOverview(userId, days, recentOrders));
    }

    /**
     * 逃生口：直接把一条 SELECT 交给 Spark SQL 执行。
     *
     * <p>存在的理由是教学演示 —— 前面那些接口都是固定形状的，而这个能让人自己写查询
     * 去验证前面的数字是怎么来的。护栏（只读、库白名单 dws/ads/dwd、强制 LIMIT、
     * 查询超时）见 {@link SparkQueryService}，写操作会被 400 拒绝，理由写在响应里。
     *
     * <p>请求体就是 SQL 本身（{@code Content-Type: text/plain}），不再包一层 JSON ——
     * 包一层只会让 {@code curl -d} 变成一件要查文档的事。
     */
    @PostMapping(value = "/query", consumes = "text/plain")
    public ApiResponse<SqlQueryResult> query(@RequestBody String sql) {
        return ApiResponse.ok(sparkQueryService.query(sql));
    }
}
