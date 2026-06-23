#!/usr/bin/env node
/**
 * Generate seed SQL for t_campaign_report_daily and t_campaign_report_hourly.
 * Run: node scripts/data-generator/generate-campaign-report-seed.js
 */
const fs = require('fs');
const path = require('path');

const CAMPAIGN_IDS = [];
for (let i = 1; i <= 60; i++) {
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

const BASE_DATE = new Date('2026-06-17');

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
    const hourStr = `2026-06-17 ${String(h).padStart(2, '0')}`;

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
