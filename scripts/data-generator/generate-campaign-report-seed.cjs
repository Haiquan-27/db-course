#!/usr/bin/env node
/**
 * Generate seed SQL for t_campaign_report_daily and t_campaign_report_hourly.
 * Run: node scripts/data-generator/generate-campaign-report-seed.js
 */
const fs = require('fs');
const path = require('path');

// 广告主 = chains.yml 里的连锁品牌数；inject-data.js 给每个广告主建 2 条 campaign。
// 所以报表的 campaign 数量必须跟着 chains.yml 走，否则新增连锁后会出现"有投放、无报表"的
// 空报表页（历史 bug：这里写死 60，而实际有 70 条 campaign，后 10 条报表页永远空白）。
const CAMPAIGN_COUNT = (() => {
  if (process.env.CAMPAIGN_COUNT) return parseInt(process.env.CAMPAIGN_COUNT, 10);
  try {
    const yml = fs.readFileSync(path.join(__dirname, 'seed', 'restaurants', 'chains.yml'), 'utf8');
    const chains = (yml.match(/^\s*-\s*brand:/gm) || []).length;
    if (chains > 0) return chains * 2;
  } catch (e) {
    // 回退到 60（旧行为）
  }
  return 60;
})();

const CAMPAIGN_IDS = [];
for (let i = 1; i <= CAMPAIGN_COUNT; i++) {
  CAMPAIGN_IDS.push(`camp_${String(i).padStart(8, '0')}`);
}

// Seed for reproducibility
let seed = 42;
function rand() {
  seed = (seed * 16807 + 0) % 2147483647;
  return (seed - 1) / 2147483646;
}
function randInt(min, max) {
  return Math.floor(rand() * (max - min + 1)) + min;
}

// 报表基准日 = 今天（原来写死 2026-06-17）。投放窗口由 inject-data.js 按"今天±14 天"生成，
// 报表必须跟着"最近 7 天 + 今天 24 小时"走，否则报表页的时间轴和投放窗口对不上。
const BASE_DATE = new Date();
const TODAY_STR = (() => {
  const p = (n) => String(n).padStart(2, '0');
  return `${BASE_DATE.getFullYear()}-${p(BASE_DATE.getMonth() + 1)}-${p(BASE_DATE.getDate())}`;
})();

// --- Daily report ---
const dailyValues = [];
for (const campId of CAMPAIGN_IDS) {
  for (let d = 0; d < 7; d++) {
    const date = new Date(BASE_DATE);
    date.setDate(date.getDate() - (6 - d));
    const dateStr = date.toISOString().slice(0, 10);

    // Daily curve: gradually increasing over the week
    const dayFactor = 0.7 + d * 0.05 + rand() * 0.2;
    const impressions = Math.floor(randInt(80000, 350000) * dayFactor);
    const clicks = Math.floor(impressions * (0.015 + rand() * 0.025)); // CTR 1.5-4%
    const orders = Math.floor(clicks * (0.02 + rand() * 0.03)); // conversion 2-5%
    const spend = (clicks * (0.3 + rand() * 0.7)).toFixed(2);
    const conversions = Math.floor(orders * (0.5 + rand() * 0.5));

    dailyValues.push(`('${campId}', '${dateStr}', ${impressions}, ${clicks}, ${orders}, ${spend}, ${conversions})`);
  }
}

const dailySql = [
  '-- db-course: t_campaign_report_daily seed data',
  `-- Generated ${new Date().toISOString()}`,
  '',
  'INSERT IGNORE INTO t_campaign_report_daily (campaign_id, stat_date, impressions, clicks, orders, spend, conversions) VALUES',
  dailyValues.join(',\n') + ';',
  '',
].join('\n');

// --- Hourly report (last 24h for each campaign) ---
const hourlyValues = [];
for (const campId of CAMPAIGN_IDS) {
  for (let h = 0; h < 24; h++) {
    const hourStr = `${TODAY_STR} ${String(h).padStart(2, '0')}`;

    // Realistic daily curve: low at night, peaks at lunch and dinner
    let hourFactor;
    if (h >= 0 && h <= 5) hourFactor = 0.15 + rand() * 0.1;
    else if (h >= 6 && h <= 9) hourFactor = 0.5 + rand() * 0.2;
    else if (h >= 10 && h <= 13) hourFactor = 1.5 + rand() * 0.3; // lunch peak
    else if (h >= 14 && h <= 16) hourFactor = 0.8 + rand() * 0.2;
    else if (h >= 17 && h <= 21) hourFactor = 2.0 + rand() * 0.4; // dinner peak
    else hourFactor = 0.6 + rand() * 0.3;

    const impressions = Math.floor(randInt(3000, 15000) * hourFactor);
    const clicks = Math.floor(impressions * (0.015 + rand() * 0.025));

    hourlyValues.push(`('${campId}', '${hourStr}', ${impressions}, ${clicks})`);
  }
}

const hourlySql = [
  '-- db-course: t_campaign_report_hourly seed data',
  `-- Generated ${new Date().toISOString()}`,
  '',
  'INSERT IGNORE INTO t_campaign_report_hourly (campaign_id, stat_hour, impressions, clicks) VALUES',
  hourlyValues.join(',\n') + ';',
  '',
].join('\n');

const outDir = path.join(__dirname, 'seed_sql');
fs.writeFileSync(path.join(outDir, 't_campaign_report_daily.sql'), dailySql);
fs.writeFileSync(path.join(outDir, 't_campaign_report_hourly.sql'), hourlySql);

console.log(`Generated ${dailyValues.length} daily rows -> t_campaign_report_daily.sql`);
console.log(`Generated ${hourlyValues.length} hourly rows -> t_campaign_report_hourly.sql`);
