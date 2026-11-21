/**
 * @fileoverview generate-ad-creative-seed — generates ad creative documents for MongoDB.
 *
 * Creates one ad creative per campaign (from t_ad_campaign), with realistic
 * content, targeting (linked to crowd rules), and stats.
 *
 * Outputs a JSONL file for direct mongoimport, or can push directly via mongosh.
 *
 * Usage:
 *   node generate-ad-creative-seed.js --output ./seed_sql/ad_creatives.jsonl
 *   # Then load: mongoimport --host n3 --db db_course_crowd --collection ad_creatives --file ad_creatives.jsonl
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import yaml from 'yaml';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const SEED_DIR = path.resolve(__dirname, 'seed');

function padId(num, width = 8) {
  return String(num).padStart(width, '0');
}

// Campaign creative templates by content type
const CREATIVE_TEMPLATES = {
  image: [
    { title: '新店开业满减', text: '新店盛大开业，满100减20，限时优惠！' },
    { title: '夏季新品推广', text: '夏日清凉新品上市，第二份半价！' },
    { title: '会员日特惠', text: '会员专享折扣，积分翻倍更划算！' },
    { title: '周末聚餐推荐', text: '周末聚餐首选，多人套餐超值享！' },
    { title: '夜宵专场折扣', text: '深夜食堂，夜宵专场8折起！' },
  ],
  video: [
    { title: '品牌故事', text: '匠心传承，每一口都是故事' },
    { title: '主厨推荐', text: '主厨匠心之作，品味不一样的美食' },
  ],
  text: [
    { title: '限时秒杀', text: '今日限时秒杀，先到先得！' },
    { title: '新用户专享', text: '新用户首单立减15元，快来体验！' },
  ],
};

const CROWD_IDS = [
  'crowd_dinner_spicy', 'crowd_lunch_office', 'crowd_family_weekend',
  'crowd_high_value', 'crowd_churn_risk', 'crowd_sweet_tooth',
  'crowd_latenight', 'crowd_cuisine_hotpot', 'crowd_cuisine_sichuan',
  'crowd_date_night', 'crowd_breakfast_lover', 'crowd_bbq_fan',
  'crowd_japanese_lover', 'crowd_budget_diner', 'crowd_premium_diner',
];

const MEAL_TIMES = ['breakfast', 'lunch', 'afternoon_tea', 'dinner', 'latenight'];
const BUDGET_TYPES = ['CPC', 'CPM', 'CPA'];
const CITIES = ['北京', '上海', '广州', '深圳', '成都', '杭州', '武汉', '南京', '重庆', '西安'];

function makeRng(seed) {
  let s = seed | 0;
  return function () {
    s = (s + 0x9e3779b9) | 0;
    let t = s ^ (s >>> 16);
    t = Math.imul(t, 0x21f0aaad);
    t = t ^ (t >>> 15);
    t = Math.imul(t, 0x735a2d97);
    return ((t = t ^ (t >>> 15)) >>> 0) / 4294967296;
  };
}

function main() {
  const outputDir = process.argv.find(a => a === '--output')
    ? process.argv[process.argv.indexOf('--output') + 1]
    : path.resolve(__dirname, 'seed_sql');

  const outputFile = path.join(outputDir, 'ad_creatives.jsonl');

  if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir, { recursive: true });

  const rng = makeRng(42);

  // Load chains for advertiser data
  const chains = yaml.parse(fs.readFileSync(path.join(SEED_DIR, 'restaurants', 'chains.yml'), 'utf-8'));
  const chainList = chains?.chains || [];

  // Generate one creative per campaign (60 campaigns = 60 creatives)
  let advSeq = 0;
  let campSeq = 0;
  const creatives = [];

  for (const chain of chainList) {
    advSeq++;
    const advertiserId = `adv_${padId(advSeq)}`;

    // 2 campaigns per advertiser
    for (let c = 0; c < 2; c++) {
      campSeq++;
      const campaignId = `camp_${padId(campSeq)}`;
      const adId = `ad_adv_${padId(advSeq)}_camp_${padId(campSeq)}`;

      const contentTypes = ['image', 'video', 'text'];
      const type = contentTypes[Math.floor(rng() * contentTypes.length)];
      const templates = CREATIVE_TEMPLATES[type];
      const tmpl = templates[Math.floor(rng() * templates.length)];

      // Targeting: pick 1-3 crowd IDs, 1-3 cities, relevant meal times
      const numCrowds = 1 + Math.floor(rng() * 3);
      const selectedCrowds = [];
      for (let i = 0; i < numCrowds; i++) {
        const cid = CROWD_IDS[Math.floor(rng() * CROWD_IDS.length)];
        if (!selectedCrowds.includes(cid)) selectedCrowds.push(cid);
      }

      const numCities = 1 + Math.floor(rng() * 3);
      const selectedCities = [];
      for (let i = 0; i < numCities; i++) {
        const city = CITIES[Math.floor(rng() * CITIES.length)];
        if (!selectedCities.includes(city)) selectedCities.push(city);
      }

      const numMeals = 1 + Math.floor(rng() * 3);
      const selectedMeals = [];
      for (let i = 0; i < numMeals; i++) {
        const meal = MEAL_TIMES[Math.floor(rng() * MEAL_TIMES.length)];
        if (!selectedMeals.includes(meal)) selectedMeals.push(meal);
      }

      const budgetType = BUDGET_TYPES[Math.floor(rng() * BUDGET_TYPES.length)];
      const bidPrice = Math.round((0.5 + rng() * 4.5) * 100) / 100;

      // Stats: realistic ranges
      const impressions = Math.floor(10000 + rng() * 990000);
      const clicks = Math.floor(impressions * (0.01 + rng() * 0.08));
      const orders = Math.floor(clicks * (0.02 + rng() * 0.15));
      const spend = Math.round((orders * (10 + rng() * 40)) * 100) / 100;
      const ctr = Math.round((clicks / impressions) * 10000) / 10000;

      const creative = {
        ad_id: adId,
        advertiser_id: advertiserId,
        campaign_id: campaignId,
        title: `${tmpl.title}(${chain.brand}${c === 0 ? '春季' : '夏季'}活动)`,
        content: {
          type,
          text: tmpl.text,
          images: type === 'image' ? [{
            url: `/img/ad/${adId}_banner.png`,
            width: 750,
            height: 400,
          }] : undefined,
          video: type === 'video' ? `/video/ad/${adId}_promo.mp4` : undefined,
          landing_url: `/ad/click?ad_id=${adId}`,
        },
        targeting: {
          crowd_ids: selectedCrowds,
          cities: selectedCities,
          meal_times: selectedMeals,
          budget_type: budgetType,
          bid_price: bidPrice,
        },
        stats: {
          impressions,
          clicks,
          orders,
          spend,
          ctr,
        },
        status: 'active',
        create_time: { $date: '2026-06-01T00:00:00Z' },
        update_time: { $date: '2026-06-15T00:00:00Z' },
      };

      // Remove undefined fields
      if (!creative.content.images) delete creative.content.images;
      if (!creative.content.video) delete creative.content.video;

      creatives.push(creative);
    }
  }

  // Write as JSONL (one JSON per line for mongoimport)
  const stream = fs.createWriteStream(outputFile);
  for (const doc of creatives) {
    stream.write(JSON.stringify(doc) + '\n');
  }
  stream.end();

  console.log(`  Generated ${creatives.length} ad creatives`);
  console.log(`  Output: ${outputFile}`);
  console.log(`\n  To load into MongoDB:`);
  console.log(`    kubectl exec -i -n bigdata-infra-mxk mongodb-0 -- mongoimport --host localhost -u $MONGO_USER -p $MONGO_PASSWORD --authenticationDatabase admin --db db_course_crowd --collection ad_creatives --file /dev/stdin < ${outputFile}`);
}

main();
