-- =============================================================================
-- db-course: seed-ad-creatives.sql
-- =============================================================================
-- Populates t_ad_creative with the SAME ad-creative documents that
-- scripts/seed-ad-creatives.js loads into MongoDB (ad_creatives collection).
-- The mysql-json profile (AdCreativeReadServiceMysqlImpl) reads these via
-- JSON_EXTRACT/JSON_UNQUOTE/CAST in CrowdMetaMapper.xml, the mongo profile
-- (AdCreativeReadServiceMongoImpl) reads the JSONL twin via find(eq("ad_id")).
-- The two backends therefore serve the same logical data and are directly
-- comparable on the benchmark endpoints.
--
-- Schema (mirrors db-course-crowd/src/test/resources/schema.sql):
--   CREATE TABLE IF NOT EXISTS t_ad_creative (
--       id BIGINT AUTO_INCREMENT PRIMARY KEY,
--       ad_id VARCHAR(64) NOT NULL,
--       advertiser_id VARCHAR(64),
--       campaign_id VARCHAR(64),
--       title VARCHAR(512),
--       content  JSON,    -- { type, text, images[], video, landing_url }
--       targeting JSON,   -- { crowd_ids[], cities[], meal_times[], budget_type, bid_price }
--       stats JSON,       -- { impressions, clicks, orders, spend, ctr }
--       status VARCHAR(32),
--       create_time DATETIME,
--       update_time DATETIME,
--       UNIQUE KEY uk_ad_creative_ad_id (ad_id)
--   );
--
-- Run with the crowd API's MySQL (rooted in profile application-mysql-json.yml,
-- db name db_course). Idempotent: uses INSERT ... ON DUPLICATE KEY UPDATE so
-- re-running the seed is safe and refreshes content/targeting/stats in place.
-- =============================================================================

-- 定向投放计费用的高频计数表(MySQL 计费 impl 写这里,避免每 impression 一次 JSON_SET)。
-- Mongo 计费 impl 不用此表(stats 在 BSON 文档里 $inc);此表仅 MySQL 策略 + 报表对账用。
CREATE TABLE IF NOT EXISTS t_ad_stats (
    ad_id        VARCHAR(64) NOT NULL PRIMARY KEY,
    impressions  BIGINT NOT NULL DEFAULT 0,
    clicks       BIGINT NOT NULL DEFAULT 0,
    spend        DECIMAL(14,2) NOT NULL DEFAULT 0.00,
    update_time  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO t_ad_creative
    (ad_id, advertiser_id, campaign_id, title, content, targeting, stats, status, create_time, update_time)
VALUES
-- 1. 海底捞 春季 - 图片 - 新店开业满减
('ad_adv_00000001_camp_00000001',
 'adv_00000001',
 'camp_00000001',
 '新店开业满减(海底捞春季活动)',
 CAST('{"type":"image","text":"新店盛大开业，满100减20，限时优惠！","images":[{"url":"/img/ad/ad_adv_00000001_camp_00000001_banner.png","width":750,"height":400}],"landing_url":"/ad/click?ad_id=ad_adv_00000001_camp_00000001"}' AS JSON),
 CAST('{"crowd_ids":["crowd_breakfast_lover"],"cities":["武汉"],"meal_times":["afternoon_tea"],"budget_type":"CPM","bid_price":2.94}' AS JSON),
 CAST('{"impressions":119133,"clicks":1468,"orders":179,"spend":2355.46,"ctr":0.0123}' AS JSON),
 'active',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 2. 海底捞 夏季 - 视频 - 品牌故事
('ad_adv_00000001_camp_00000002',
 'adv_00000001',
 'camp_00000002',
 '品牌故事(海底捞夏季活动)',
 CAST('{"type":"video","text":"匠心传承，每一口都是故事","video":"/video/ad/ad_adv_00000001_camp_00000002_promo.mp4","landing_url":"/ad/click?ad_id=ad_adv_00000001_camp_00000002"}' AS JSON),
 CAST('{"crowd_ids":["crowd_dinner_spicy","crowd_high_value"],"cities":["北京","成都"],"meal_times":["dinner","latenight"],"budget_type":"CPC","bid_price":3.50}' AS JSON),
 CAST('{"impressions":834201,"clicks":38544,"orders":4932,"spend":120183.50,"ctr":0.0462}' AS JSON),
 'active',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 3. 呷哺呷哺 春季 - 文字 - 限时秒杀
('ad_adv_00000002_camp_00000003',
 'adv_00000002',
 'camp_00000003',
 '限时秒杀(呷哺呷哺春季活动)',
 CAST('{"type":"text","text":"今日限时秒杀，先到先得！","landing_url":"/ad/click?ad_id=ad_adv_00000002_camp_00000003"}' AS JSON),
 CAST('{"crowd_ids":["crowd_lunch_office","crowd_budget_diner"],"cities":["上海","杭州"],"meal_times":["lunch"],"budget_type":"CPM","bid_price":1.20}' AS JSON),
 CAST('{"impressions":41200,"clicks":1180,"orders":96,"spend":982.40,"ctr":0.0286}' AS JSON),
 'paused',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 4. 呷哺呷哺 夏季 - 图片 - 夏季新品推广
('ad_adv_00000002_camp_00000004',
 'adv_00000002',
 'camp_00000004',
 '夏季新品推广(呷哺呷哺夏季活动)',
 CAST('{"type":"image","text":"夏日清凉新品上市，第二份半价！","images":[{"url":"/img/ad/ad_adv_00000002_camp_00000004_banner.png","width":750,"height":400}],"landing_url":"/ad/click?ad_id=ad_adv_00000002_camp_00000004"}' AS JSON),
 CAST('{"crowd_ids":["crowd_family_weekend"],"cities":["上海","南京","苏州"],"meal_times":["dinner","afternoon_tea"],"budget_type":"CPA","bid_price":4.80}' AS JSON),
 CAST('{"impressions":267890,"clicks":12834,"orders":1456,"spend":32145.60,"ctr":0.0479}' AS JSON),
 'active',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 5. 小龙坎 春季 - 视频 - 主厨推荐
('ad_adv_00000003_camp_00000005',
 'adv_00000003',
 'camp_00000005',
 '主厨推荐(小龙坎春季活动)',
 CAST('{"type":"video","text":"主厨匠心之作，品味不一样的美食","video":"/video/ad/ad_adv_00000003_camp_00000005_promo.mp4","landing_url":"/ad/click?ad_id=ad_adv_00000003_camp_00000005"}' AS JSON),
 CAST('{"crowd_ids":["crowd_cuisine_hotpot","crowd_cuisine_sichuan"],"cities":["成都","重庆","西安"],"meal_times":["dinner","latenight"],"budget_type":"CPC","bid_price":2.75}' AS JSON),
 CAST('{"impressions":512340,"clicks":25617,"orders":3202,"spend":64040.00,"ctr":0.0500}' AS JSON),
 'active',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 6. 小龙坎 夏季 - 图片 - 会员日特惠
('ad_adv_00000003_camp_00000006',
 'adv_00000003',
 'camp_00000006',
 '会员日特惠(小龙坎夏季活动)',
 CAST('{"type":"image","text":"会员专享折扣，积分翻倍更划算！","images":[{"url":"/img/ad/ad_adv_00000003_camp_00000006_banner.png","width":750,"height":400},{"url":"/img/ad/ad_adv_00000003_camp_00000006_thumb.png","width":300,"height":200}],"landing_url":"/ad/click?ad_id=ad_adv_00000003_camp_00000006"}' AS JSON),
 CAST('{"crowd_ids":["crowd_high_value"],"cities":["成都","重庆"],"meal_times":["dinner"],"budget_type":"CPM","bid_price":1.95}' AS JSON),
 CAST('{"impressions":98765,"clicks":2963,"orders":415,"spend":8092.50,"ctr":0.0300}' AS JSON),
 'active',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 7. 太二酸菜鱼 春季 - 图片 - 周末聚餐推荐
('ad_adv_00000007_camp_00000013',
 'adv_00000007',
 'camp_00000013',
 '周末聚餐推荐(太二酸菜鱼春季活动)',
 CAST('{"type":"image","text":"周末聚餐首选，多人套餐超值享！","images":[{"url":"/img/ad/ad_adv_00000007_camp_00000013_banner.png","width":750,"height":400}],"landing_url":"/ad/click?ad_id=ad_adv_00000007_camp_00000013"}' AS JSON),
 CAST('{"crowd_ids":["crowd_family_weekend","crowd_date_night"],"cities":["广州","深圳"],"meal_times":["dinner"],"budget_type":"CPM","bid_price":2.10}' AS JSON),
 CAST('{"impressions":154320,"clicks":5401,"orders":702,"spend":14742.00,"ctr":0.0350}' AS JSON),
 'active',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 8. 太二酸菜鱼 夏季 - 文字 - 新用户专享
('ad_adv_00000007_camp_00000014',
 'adv_00000007',
 'camp_00000014',
 '新用户专享(太二酸菜鱼夏季活动)',
 CAST('{"type":"text","text":"新用户首单立减15元，快来体验！","landing_url":"/ad/click?ad_id=ad_adv_00000007_camp_00000014"}' AS JSON),
 CAST('{"crowd_ids":["crowd_budget_diner","crowd_churn_risk"],"cities":["广州","深圳","佛山"],"meal_times":["lunch","dinner"],"budget_type":"CPA","bid_price":5.00}' AS JSON),
 CAST('{"impressions":320100,"clicks":16005,"orders":2241,"spend":44820.00,"ctr":0.0500}' AS JSON),
 'paused',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 9. 必胜客 春季 - 图片 - 夜宵专场折扣
('ad_adv_00000016_camp_00000031',
 'adv_00000016',
 'camp_00000031',
 '夜宵专场折扣(必胜客春季活动)',
 CAST('{"type":"image","text":"深夜食堂，夜宵专场8折起！","images":[{"url":"/img/ad/ad_adv_00000016_camp_00000031_banner.png","width":750,"height":400}],"landing_url":"/ad/click?ad_id=ad_adv_00000016_camp_00000031"}' AS JSON),
 CAST('{"crowd_ids":["crowd_latenight","crowd_sweet_tooth"],"cities":["北京","上海","广州"],"meal_times":["latenight"],"budget_type":"CPC","bid_price":1.85}' AS JSON),
 CAST('{"impressions":218456,"clicks":8302,"orders":913,"spend":16890.50,"ctr":0.0380}' AS JSON),
 'active',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00'),

-- 10. 必胜客 夏季 - 视频 - 限时秒杀
('ad_adv_00000016_camp_00000032',
 'adv_00000016',
 'camp_00000032',
 '限时秒杀(必胜客夏季活动)',
 CAST('{"type":"video","text":"今日限时秒杀，先到先得！","video":"/video/ad/ad_adv_00000016_camp_00000032_promo.mp4","landing_url":"/ad/click?ad_id=ad_adv_00000016_camp_00000032"}' AS JSON),
 CAST('{"crowd_ids":["crowd_high_value","crowd_premium_diner"],"cities":["北京","上海"],"meal_times":["lunch","dinner","afternoon_tea"],"budget_type":"CPM","bid_price":3.25}' AS JSON),
 CAST('{"impressions":687432,"clicks":30891,"orders":3892,"spend":77840.00,"ctr":0.0450}' AS JSON),
 'active',
 '2026-06-01 00:00:00',
 '2026-06-15 00:00:00')

ON DUPLICATE KEY UPDATE
    advertiser_id = VALUES(advertiser_id),
    campaign_id   = VALUES(campaign_id),
    title         = VALUES(title),
    content       = VALUES(content),
    targeting     = VALUES(targeting),
    stats         = VALUES(stats),
    status        = VALUES(status),
    update_time   = VALUES(update_time);
