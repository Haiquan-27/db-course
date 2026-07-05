package com.db.course.crowd.service;

import com.db.course.common.dto.ServedAdVO;

/**
 * 定向广告投放服务 —— 把"查候选广告 → 成员判定 → 图扩展找相似 → 取出价最高 → 计费"
 * 串成一条真实投放链路。两种实现跑同一套逻辑,各打各的库,用于压测对比存储策略:
 * <ul>
 *   <li>{@code polyglot}:HBase 成员判定 + Neo4j 图扩展 + Mongo 创意读取 + Mongo 计费</li>
 *   <li>{@code mysql}:MySQL 成员判定(索引) + MySQL 递归 CTE + MySQL JSON 创意 + MySQL 计费</li>
 * </ul>
 * 通过 {@code X-Targeting-Backend} 请求头切换,默认 polyglot。
 */
public interface TargetedAdService {

    /**
     * 给某用户挑一条定向广告并展示计费。
     *
     * @param userId   用户 id(决定定向命中)
     * @param city     城市(创意 targeting.cities 过滤),可空
     * @param mealTime 餐段(targeting.meal_times 过滤),可空
     * @return 命中的广告(含 matched_crowd_id / lookalike 标记);无命中返回 fallback Top-1
     */
    ServedAdVO serveAd(String userId, String city, String mealTime);

    /** 本实现用的存储策略名(polyglot / mysql),供埋点 + 响应归因。 */
    String strategy();
}
