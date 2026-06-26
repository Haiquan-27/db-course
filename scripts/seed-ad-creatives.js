/**
 * seed-ad-creatives.js — MongoDB seed script for the ad_creatives collection.
 *
 * Loads the SAME 10 ad-creative documents that
 * db-course-crowd/src/main/resources/seed-ad-creatives.sql loads into MySQL's
 * t_ad_creative (JSON columns). The two backends therefore serve identical
 * logical data and are directly comparable via the benchmark endpoints
 * (AdCreativeReadServiceMongoImpl @Profile("mongo") vs
 *  AdCreativeReadServiceMysqlImpl @Profile("mysql-json")).
 *
 * The collection name (ad_creatives) and database name (db_course_crowd) match
 * application-mongo.yml so MongoImpl's Filters.eq("ad_id", adId) finds the docs.
 *
 * Usage:
 *   # Local mongosh (no auth):
 *   mongosh "mongodb://localhost:27017/db_course_crowd" scripts/seed-ad-creatives.js
 *
 *   # In-cluster (BBT), via the mongo pod in bigdata-infra-mxk:
 *   kubectl exec -i -n bigdata-infra-mxk mongodb-0 -- \
 *       mongosh "mongodb://admin:mongodb123@localhost:27017/db_course_crowd?authSource=admin" \
 *       < scripts/seed-ad-creatives.js
 *
 * Idempotent: upserts by ad_id (createOrReplace on the unique ad_id field), so
 * re-running is safe and refreshes content/targeting/stats in place.
 */

// `db` is bound by mongosh to the database in the connection URI.
// Fall back to db_course_crowd if the script is run with no URI / default db.
const targetDb = (typeof db !== 'undefined' && db && db.getName && db.getName() !== 'test')
    ? db
    : db.getSiblingDB('db_course_crowd');

const col = targetDb.getCollection('ad_creatives');

// Ensure lookups by ad_id are fast (mirrors how MongoImpl queries).
try {
    col.createIndex({ ad_id: 1 }, { unique: true });
} catch (e) {
    print('  [warn] createIndex(ad_id) failed (continuing): ' + e.message);
}

// Use ISODate so create_time / update_time are real BSON Dates (matches
// MongoImpl's doc.getDate("create_time") -> LocalDateTime mapping).
function ts(s) { return ISODate(s); }

const creatives = [
    {
        ad_id: 'ad_adv_00000001_camp_00000001',
        advertiser_id: 'adv_00000001',
        campaign_id: 'camp_00000001',
        title: '新店开业满减(海底捞春季活动)',
        content: {
            type: 'image',
            text: '新店盛大开业，满100减20，限时优惠！',
            images: [{ url: '/img/ad/ad_adv_00000001_camp_00000001_banner.png', width: 750, height: 400 }],
            landing_url: '/ad/click?ad_id=ad_adv_00000001_camp_00000001',
        },
        targeting: {
            crowd_ids: ['crowd_breakfast_lover'],
            cities: ['武汉'],
            meal_times: ['afternoon_tea'],
            budget_type: 'CPM',
            bid_price: 2.94,
        },
        stats: { impressions: 119133, clicks: 1468, orders: 179, spend: 2355.46, ctr: 0.0123 },
        status: 'active',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000001_camp_00000002',
        advertiser_id: 'adv_00000001',
        campaign_id: 'camp_00000002',
        title: '品牌故事(海底捞夏季活动)',
        content: {
            type: 'video',
            text: '匠心传承，每一口都是故事',
            video: '/video/ad/ad_adv_00000001_camp_00000002_promo.mp4',
            landing_url: '/ad/click?ad_id=ad_adv_00000001_camp_00000002',
        },
        targeting: {
            crowd_ids: ['crowd_dinner_spicy', 'crowd_high_value'],
            cities: ['北京', '成都'],
            meal_times: ['dinner', 'latenight'],
            budget_type: 'CPC',
            bid_price: 3.50,
        },
        stats: { impressions: 834201, clicks: 38544, orders: 4932, spend: 120183.50, ctr: 0.0462 },
        status: 'active',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000002_camp_00000003',
        advertiser_id: 'adv_00000002',
        campaign_id: 'camp_00000003',
        title: '限时秒杀(呷哺呷哺春季活动)',
        content: {
            type: 'text',
            text: '今日限时秒杀，先到先得！',
            landing_url: '/ad/click?ad_id=ad_adv_00000002_camp_00000003',
        },
        targeting: {
            crowd_ids: ['crowd_lunch_office', 'crowd_budget_diner'],
            cities: ['上海', '杭州'],
            meal_times: ['lunch'],
            budget_type: 'CPM',
            bid_price: 1.20,
        },
        stats: { impressions: 41200, clicks: 1180, orders: 96, spend: 982.40, ctr: 0.0286 },
        status: 'paused',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000002_camp_00000004',
        advertiser_id: 'adv_00000002',
        campaign_id: 'camp_00000004',
        title: '夏季新品推广(呷哺呷哺夏季活动)',
        content: {
            type: 'image',
            text: '夏日清凉新品上市，第二份半价！',
            images: [{ url: '/img/ad/ad_adv_00000002_camp_00000004_banner.png', width: 750, height: 400 }],
            landing_url: '/ad/click?ad_id=ad_adv_00000002_camp_00000004',
        },
        targeting: {
            crowd_ids: ['crowd_family_weekend'],
            cities: ['上海', '南京', '苏州'],
            meal_times: ['dinner', 'afternoon_tea'],
            budget_type: 'CPA',
            bid_price: 4.80,
        },
        stats: { impressions: 267890, clicks: 12834, orders: 1456, spend: 32145.60, ctr: 0.0479 },
        status: 'active',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000003_camp_00000005',
        advertiser_id: 'adv_00000003',
        campaign_id: 'camp_00000005',
        title: '主厨推荐(小龙坎春季活动)',
        content: {
            type: 'video',
            text: '主厨匠心之作，品味不一样的美食',
            video: '/video/ad/ad_adv_00000003_camp_00000005_promo.mp4',
            landing_url: '/ad/click?ad_id=ad_adv_00000003_camp_00000005',
        },
        targeting: {
            crowd_ids: ['crowd_cuisine_hotpot', 'crowd_cuisine_sichuan'],
            cities: ['成都', '重庆', '西安'],
            meal_times: ['dinner', 'latenight'],
            budget_type: 'CPC',
            bid_price: 2.75,
        },
        stats: { impressions: 512340, clicks: 25617, orders: 3202, spend: 64040.00, ctr: 0.0500 },
        status: 'active',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000003_camp_00000006',
        advertiser_id: 'adv_00000003',
        campaign_id: 'camp_00000006',
        title: '会员日特惠(小龙坎夏季活动)',
        content: {
            type: 'image',
            text: '会员专享折扣，积分翻倍更划算！',
            images: [
                { url: '/img/ad/ad_adv_00000003_camp_00000006_banner.png', width: 750, height: 400 },
                { url: '/img/ad/ad_adv_00000003_camp_00000006_thumb.png', width: 300, height: 200 },
            ],
            landing_url: '/ad/click?ad_id=ad_adv_00000003_camp_00000006',
        },
        targeting: {
            crowd_ids: ['crowd_high_value'],
            cities: ['成都', '重庆'],
            meal_times: ['dinner'],
            budget_type: 'CPM',
            bid_price: 1.95,
        },
        stats: { impressions: 98765, clicks: 2963, orders: 415, spend: 8092.50, ctr: 0.0300 },
        status: 'active',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000007_camp_00000013',
        advertiser_id: 'adv_00000007',
        campaign_id: 'camp_00000013',
        title: '周末聚餐推荐(太二酸菜鱼春季活动)',
        content: {
            type: 'image',
            text: '周末聚餐首选，多人套餐超值享！',
            images: [{ url: '/img/ad/ad_adv_00000007_camp_00000013_banner.png', width: 750, height: 400 }],
            landing_url: '/ad/click?ad_id=ad_adv_00000007_camp_00000013',
        },
        targeting: {
            crowd_ids: ['crowd_family_weekend', 'crowd_date_night'],
            cities: ['广州', '深圳'],
            meal_times: ['dinner'],
            budget_type: 'CPM',
            bid_price: 2.10,
        },
        stats: { impressions: 154320, clicks: 5401, orders: 702, spend: 14742.00, ctr: 0.0350 },
        status: 'active',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000007_camp_00000014',
        advertiser_id: 'adv_00000007',
        campaign_id: 'camp_00000014',
        title: '新用户专享(太二酸菜鱼夏季活动)',
        content: {
            type: 'text',
            text: '新用户首单立减15元，快来体验！',
            landing_url: '/ad/click?ad_id=ad_adv_00000007_camp_00000014',
        },
        targeting: {
            crowd_ids: ['crowd_budget_diner', 'crowd_churn_risk'],
            cities: ['广州', '深圳', '佛山'],
            meal_times: ['lunch', 'dinner'],
            budget_type: 'CPA',
            bid_price: 5.00,
        },
        stats: { impressions: 320100, clicks: 16005, orders: 2241, spend: 44820.00, ctr: 0.0500 },
        status: 'paused',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000016_camp_00000031',
        advertiser_id: 'adv_00000016',
        campaign_id: 'camp_00000031',
        title: '夜宵专场折扣(必胜客春季活动)',
        content: {
            type: 'image',
            text: '深夜食堂，夜宵专场8折起！',
            images: [{ url: '/img/ad/ad_adv_00000016_camp_00000031_banner.png', width: 750, height: 400 }],
            landing_url: '/ad/click?ad_id=ad_adv_00000016_camp_00000031',
        },
        targeting: {
            crowd_ids: ['crowd_latenight', 'crowd_sweet_tooth'],
            cities: ['北京', '上海', '广州'],
            meal_times: ['latenight'],
            budget_type: 'CPC',
            bid_price: 1.85,
        },
        stats: { impressions: 218456, clicks: 8302, orders: 913, spend: 16890.50, ctr: 0.0380 },
        status: 'active',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
    {
        ad_id: 'ad_adv_00000016_camp_00000032',
        advertiser_id: 'adv_00000016',
        campaign_id: 'camp_00000032',
        title: '限时秒杀(必胜客夏季活动)',
        content: {
            type: 'video',
            text: '今日限时秒杀，先到先得！',
            video: '/video/ad/ad_adv_00000016_camp_00000032_promo.mp4',
            landing_url: '/ad/click?ad_id=ad_adv_00000016_camp_00000032',
        },
        targeting: {
            crowd_ids: ['crowd_high_value', 'crowd_premium_diner'],
            cities: ['北京', '上海'],
            meal_times: ['lunch', 'dinner', 'afternoon_tea'],
            budget_type: 'CPM',
            bid_price: 3.25,
        },
        stats: { impressions: 687432, clicks: 30891, orders: 3892, spend: 77840.00, ctr: 0.0450 },
        status: 'active',
        create_time: ts('2026-06-01T00:00:00Z'),
        update_time: ts('2026-06-15T00:00:00Z'),
    },
];

// Upsert each document by ad_id (replace-on-match refreshes content/targeting/stats).
let upserted = 0;
let replaced = 0;
for (const doc of creatives) {
    const existing = col.findOne({ ad_id: doc.ad_id });
    col.replaceOne({ ad_id: doc.ad_id }, doc, { upsert: true });
    if (existing) {
        replaced++;
    } else {
        upserted++;
    }
}

print('==========================================================');
print('seed-ad-creatives: MongoDB ad_creatives collection seeded');
print('  database:   ' + targetDb.getName());
print('  collection: ' + col.getName());
print('  total docs: ' + creatives.length +
      ' (inserted: ' + upserted + ', updated: ' + replaced + ')');
print('  distinct advertisers: ' +
      col.distinct('advertiser_id').length);
print('==========================================================');
