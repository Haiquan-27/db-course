/**
 * @fileoverview Master Coordinator — orchestrates multi-day, multi-worker
 * event generation for the db-course crowd-packet project.
 *
 * CLI usage:
 *   node master-coordinator.js --profile demo --start-date 2026-06-05
 *   node master-coordinator.js --profile lab --start-date 2026-06-05 --mode http
 *   node master-coordinator.js --profile full_day --dry-run
 *
 * Workflow (see spec §10.7):
 *   1. Load profile configuration (from profiles.yml)
 *   2. Load seed data (restaurants, users, templates, geo, etc.)
 *   3. Initialize UserJourneyGenerator with seed data
 *   4. For each day: identify active users (power-law), shard by city, generate events
 *   5. Dispatch events to workers with QPS-aware token bucket pacing
 *   6. Display progress bar with ETA, error rate, throughput
 *   7. Print summary report
 *
 * @example
 *   # Dry-run (compute stats without sending)
 *   node master-coordinator.js --profile demo --dry-run
 *
 *   # Full execution with HTTP workers
 *   node master-coordinator.js --profile demo --mode http --api-base http://localhost:8080
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Command } from 'commander';
import chalk from 'chalk';
import yaml from 'yaml';
import { parse } from 'csv-parse/sync';
import axios from 'axios';

import { UserJourneyGenerator, buildUserProfile } from './user-journey-generator.js';
import { Worker } from './worker.js';
import { KafkaWorker } from './kafka-worker.js';

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

/** Directory where seed data files live. */
const SEED_DIR = path.resolve(__dirname, 'seed');

/** Profiles config file path. */
const PROFILES_PATH = path.resolve(__dirname, 'profiles.yml');

/** Power-law daily event budgets per user tier (see spec §10.6). */
const POWER_LAW_TIERS = [
  { pct: 0.01, eventsPerDay: 85 },
  { pct: 0.04, eventsPerDay: 37 },
  { pct: 0.15, eventsPerDay: 8 },
  { pct: 0.80, eventsPerDay: 1.4 }
];

// ─────────────────────────────────────────────────────────────────────────────
// Token Bucket (QPS rate limiter)
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Token bucket rate limiter.
 *
 * Maintains a bucket of tokens that refills at a fixed rate (tokensPerSecond).
 * Each event consumes one token. Used to cap throughput in HTTP mode.
 */
class TokenBucket {
  /**
   * @param {number} tokensPerSecond - Max sustained throughput.
   * @param {number} [burstSize] - Max burst (defaults to tokensPerSecond).
   */
  constructor(tokensPerSecond, burstSize = null) {
    this.tokensPerSecond = tokensPerSecond;
    this.burstSize = burstSize || tokensPerSecond;
    this.tokens = this.burstSize;
    this.lastRefill = Date.now();
  }

  /**
   * Try to consume one token from the bucket.
   *
   * @returns {boolean} True if a token was consumed (caller should proceed).
   */
  tryConsume() {
    this._refill();

    if (this.tokens >= 1) {
      this.tokens -= 1;
      return true;
    }
    return false;
  }

  /**
   * Block until a token is available, then consume it.
   *
   * @returns {Promise<void>}
   */
  async consume() {
    while (!this.tryConsume()) {
      const waitMs = Math.ceil(1000 / this.tokensPerSecond);
      await new Promise((r) => setTimeout(r, waitMs));
    }
  }

  /**
   * Refill tokens based on elapsed time since last refill.
   */
  _refill() {
    const now = Date.now();
    const elapsedSec = (now - this.lastRefill) / 1000;
    this.tokens = Math.min(this.burstSize, this.tokens + elapsedSec * this.tokensPerSecond);
    this.lastRefill = now;
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Progress Reporter
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Simple terminal progress reporter with ETA, error rate, and throughput.
 */
class ProgressReporter {
  constructor(totalDays) {
    this.totalDays = totalDays;
    this.startTime = Date.now();
    this.totalEventsSent = 0;
    this.totalErrors = 0;
    this.currentDay = 0;
  }

  /**
   * Update progress display.
   *
   * @param {number} day - Current day index (0-based).
   * @param {number} eventsSent - Events sent so far.
   * @param {number} errors - Errors so far.
   * @param {object[]} workerStats - Array of worker stats.
   */
  update(day, eventsSent, errors, workerStats) {
    this.currentDay = day;
    this.totalEventsSent = eventsSent;
    this.totalErrors = errors;

    const elapsed = (Date.now() - this.startTime) / 1000;
    const throughput = elapsed > 0 ? Math.round(eventsSent / elapsed) : 0;
    const errorRate = eventsSent > 0 ? ((errors / eventsSent) * 100).toFixed(2) : '0.00';

    // Estimate remaining time based on per-day average
    const daysDone = day + 1;
    const avgSecPerDay = elapsed / daysDone;
    const remainingSec = avgSecPerDay * (this.totalDays - daysDone);

    const etaStr = remainingSec > 0
      ? `${Math.round(remainingSec / 60)}m ${Math.round(remainingSec % 60)}s`
      : 'done';

    // Build a compact one-line progress display
    const barWidth = 30;
    const progress = this.totalDays > 0 ? daysDone / this.totalDays : 0;
    const filled = Math.round(progress * barWidth);
    const bar = '█'.repeat(filled) + '░'.repeat(barWidth - filled);

    process.stdout.write(
      `\r${chalk.cyan(`Day ${day + 1}/${this.totalDays}`)} ` +
      `${chalk.green(bar)} ` +
      `${(progress * 100).toFixed(0)}% | ` +
      `${chalk.yellow(`${this._fmtNum(eventsSent)} events`)} | ` +
      `${chalk.blue(`${this._fmtNum(throughput)} ev/s`)} | ` +
      `errors: ${chalk.red(errors)} (${errorRate}%) | ` +
      `ETA: ${chalk.magenta(etaStr)} `
    );
  }

  /**
   * Print final summary report.
   */
  finalize() {
    const elapsed = (Date.now() - this.startTime) / 1000;
    const throughput = elapsed > 0 ? Math.round(this.totalEventsSent / elapsed) : 0;

    console.log('\n');
    console.log(chalk.bold('═══════════════════════════════════════'));
    console.log(chalk.bold('         Generation Summary            '));
    console.log(chalk.bold('═══════════════════════════════════════'));
    console.log(`  Total events sent:  ${chalk.yellow(this._fmtNum(this.totalEventsSent))}`);
    console.log(`  Total errors:       ${chalk.red(this._fmtNum(this.totalErrors))}`);
    console.log(`  Elapsed time:       ${this._fmtDuration(elapsed)}`);
    console.log(`  Avg throughput:     ${chalk.blue(`${this._fmtNum(throughput)} ev/s`)}`);
    console.log(`  Error rate:         ${chalk.red(((this.totalErrors / Math.max(this.totalEventsSent, 1)) * 100).toFixed(2))}%`);
    console.log(chalk.bold('═══════════════════════════════════════\n'));
  }

  _fmtNum(n) {
    if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
    if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`;
    return String(n);
  }

  _fmtDuration(sec) {
    const h = Math.floor(sec / 3600);
    const m = Math.floor((sec % 3600) / 60);
    const s = Math.round(sec % 60);
    if (h > 0) return `${h}h ${m}m ${s}s`;
    if (m > 0) return `${m}m ${s}s`;
    return `${s}s`;
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Power-law helpers
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Determine the expected number of daily events for a user based on power-law
 * distribution. Users are ranked by their position in the population.
 *
 * @param {number} rankPercentile - User's percentile rank (0-1), lower = more active.
 * @returns {number} Expected events per day.
 */
function getEventsPerDayByPercentile(rankPercentile) {
  let cumulative = 0;
  for (const tier of POWER_LAW_TIERS) {
    cumulative += tier.pct;
    if (rankPercentile <= cumulative) {
      return tier.eventsPerDay;
    }
  }
  return 1.4;
}

/**
 * Assign each user a power-law activity tier and return their daily event budget.
 *
 * @param {object[]} users - Array of user objects.
 * @returns {Map<string, number>} Map of userId -> eventsPerDay.
 */
function assignActivityTiers(users) {
  const sorted = [...users].sort((a, b) => {
    // Deterministic sort to maintain consistent power-law: use user_id hash
    const ha = a.user_id || a.id || '';
    const hb = b.user_id || b.id || '';
    return ha.localeCompare(hb);
  });

  const result = new Map();
  for (let i = 0; i < sorted.length; i++) {
    const percentile = i / sorted.length;
    const userId = sorted[i].user_id || sorted[i].id || String(i);
    result.set(userId, getEventsPerDayByPercentile(percentile));
  }
  return result;
}

/**
 * Shard users by city for worker assignment.
 *
 * @param {object[]} users - Array of user objects.
 * @param {number} numWorkers - Number of workers available.
 * @returns {Map<number, object[]>} Map of workerId -> array of users.
 */
function shardUsersByCity(users, numWorkers) {
  // Group users by city
  const cityGroups = new Map();
  for (const user of users) {
    const city = user.city || 'unknown';
    if (!cityGroups.has(city)) cityGroups.set(city, []);
    cityGroups.get(city).push(user);
  }

  // Assign cities to workers round-robin by city size (largest first)
  const sortedCities = [...cityGroups.entries()]
    .sort((a, b) => b[1].length - a[1].length);

  const workerBuckets = Array.from({ length: numWorkers }, () => []);
  let workerIdx = 0;

  for (const [, cityUsers] of sortedCities) {
    workerBuckets[workerIdx].push(...cityUsers);
    workerIdx = (workerIdx + 1) % numWorkers;
  }

  const result = new Map();
  for (let i = 0; i < numWorkers; i++) {
    result.set(i, workerBuckets[i]);
  }
  return result;
}

// ─────────────────────────────────────────────────────────────────────────────
// Seed data loader
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Load seed data from the seed/ directory.
 *
 * Attempts to load:
 *   - YAML files: restaurants, dishes (various cuisines), chain restaurants
 *   - CSV files: cities, districts, city-cuisine affinity, meal-time weights, price sensitivity
 *   - Templates: user_journey_templates.json
 *   - User data: any user CSV/YAML files
 *
 * Missing files are tolerated (the generator uses defaults).
 *
 * @returns {Promise<object>} Loaded seed data object.
 */
async function loadSeedData(apiBase = null) {
  const seedData = {
    restaurants: [],
    cities: [],
    districts: [],
    cuisines: [],
    mealWeights: {},
    priceSensitivity: {},
    templates: null,
    users: [],
    dishes: {}
  };

  // Pull real restaurants from dining-api so generated events carry
  // restaurant_ids that match the ods.t_restaurant dimension table.
  if (apiBase) {
    try {
      console.log(`    Fetching restaurants from ${apiBase} ...`);
      let page = 1;
      const size = 500;
      while (true) {
        const resp = await axios.get(`${apiBase}/api/v1/restaurants`, {
          params: { page, size },
          timeout: 15000,
        });
        const data = resp.data && resp.data.data ? resp.data.data : {};
        const list = data.list || data || [];
        if (!Array.isArray(list) || list.length === 0) break;
        for (const r of list) {
          seedData.restaurants.push({
            restaurant_id: r.restaurant_id || r.id,
            name: r.name || '餐厅',
            cuisine_type: r.cuisine_type || r.cuisine || '其他',
            price_level: r.price_level || 3,
            city: r.city || '上海',
            district: r.district || '商圈',
            avg_rating: r.avg_rating || 4.0,
            meal_tags: ['lunch', 'dinner'],
            scene_tags: [],
          });
        }
        const total = data.total || list.length;
        if (page * size >= total) break;
        page += 1;
        if (page > 50) break; // safety cap (~25000)
      }
      console.log(`    Fetched ${seedData.restaurants.length} real restaurants from API`);
    } catch (e) {
      console.warn(`    WARN: failed to fetch restaurants from API (${e.message}), using seed files`);
    }
  }

  // Helper to load YAML if file exists
  const loadYaml = (filePath) => {
    if (!fs.existsSync(filePath)) return null;
    const content = fs.readFileSync(filePath, 'utf-8');
    return yaml.parse(content);
  };

  // Helper to load CSV if file exists
  const loadCsv = (filePath) => {
    if (!fs.existsSync(filePath)) return [];
    const content = fs.readFileSync(filePath, 'utf-8');
    return parse(content, { columns: true, skip_empty_lines: true, relax_column_count: true });
  };

  // Load restaurants from seed files ONLY if not already fetched from API
  if (seedData.restaurants.length === 0) {
  const chainsFile = path.join(SEED_DIR, 'restaurants', 'chains.yml');
  const chains = loadYaml(chainsFile);
  if (chains && Array.isArray(chains.chains)) {
    for (const chain of chains.chains) {
      if (Array.isArray(chain.cities)) {
        for (let ci = 0; ci < chain.cities.length; ci++) {
          const city = chain.cities[ci];
          const storeCount = Array.isArray(chain.store_count_per_city)
            ? (chain.store_count_per_city[ci] || 1)
            : 1;
          for (let s = 0; s < storeCount; s++) {
            seedData.restaurants.push({
              restaurant_id: `r_${seedData.restaurants.length + 1}`.padEnd(8, '0'),
              name: `${chain.brand}(${city}店)`,
              cuisine_type: chain.cuisine || '火锅',
              price_level: chain.price_level || 3,
              city,
              district: '商圈',
              avg_rating: chain.avg_rating || 4.0,
              meal_tags: chain.meal_tags || ['lunch', 'dinner'],
              scene_tags: chain.scene_tags || []
            });
          }
        }
      }
    }
  }

  // Load independent restaurants
  const indepFile = path.join(SEED_DIR, 'restaurants', 'independent.yml');
  const indep = loadYaml(indepFile);
  if (indep && Array.isArray(indep.restaurants)) {
    for (const r of indep.restaurants) {
      seedData.restaurants.push({
        restaurant_id: `r_${seedData.restaurants.length + 1}`.padEnd(8, '0'),
        name: r.name || `餐厅${seedData.restaurants.length + 1}`,
        cuisine_type: r.cuisine || '川菜',
        price_level: r.price_level || 2,
        city: r.city || '上海',
        district: r.district || '商圈',
        avg_rating: r.avg_rating || 3.5,
        meal_tags: r.meal_tags || ['lunch', 'dinner'],
        scene_tags: r.scene_tags || []
      });
    }
  }
  } // end if (seedData.restaurants.length === 0)

  // Load cities
  const citiesFile = path.join(SEED_DIR, 'geo', 'cities.csv');
  const cityRows = loadCsv(citiesFile);
  seedData.cities = cityRows.map((r) => ({
    name: r.name || r.city || '上海',
    population: parseInt(r.population, 10) || 1000000,
    gdpPerCapita: parseFloat(r.gdp_per_capita) || 50000
  }));

  // Load city-cuisine affinity
  const affinityFile = path.join(SEED_DIR, 'geo', 'city_cuisine_affinity.csv');
  const affinityRows = loadCsv(affinityFile);
  seedData.cuisines = affinityRows;

  // Load meal time weights
  const mealWeightsFile = path.join(SEED_DIR, 'behavior', 'meal_time_weights.csv');
  const mealRows = loadCsv(mealWeightsFile);
  for (const row of mealRows) {
    const city = row.city || row.City || '';
    if (city) {
      seedData.mealWeights[city] = {
        breakfast: parseFloat(row.breakfast) || 0.08,
        lunch: parseFloat(row.lunch) || 0.28,
        afternoon: parseFloat(row.afternoon) || 0.10,
        dinner: parseFloat(row.dinner) || 0.38,
        latenight: parseFloat(row.latenight) || 0.16
      };
    }
  }

  // Load price sensitivity
  const priceSensFile = path.join(SEED_DIR, 'behavior', 'price_sensitivity.csv');
  const priceRows = loadCsv(priceSensFile);
  for (const row of priceRows) {
    const city = row.city || row.City || '';
    if (city) {
      seedData.priceSensitivity[city] = {
        meanLevel: parseFloat(row.mean_level) || 3,
        stddev: parseFloat(row.stddev) || 1
      };
    }
  }

  // Load journey templates
  const templatesFile = path.join(SEED_DIR, 'behavior', 'user_journey_templates.json');
  if (fs.existsSync(templatesFile)) {
    seedData.templates = JSON.parse(fs.readFileSync(templatesFile, 'utf-8'));
  }

  // Load users if available (pre-generated or from CSV)
  const usersDir = path.join(SEED_DIR, 'users');
  if (fs.existsSync(usersDir)) {
    const userFiles = fs.readdirSync(usersDir).filter((f) =>
      (f.endsWith('.csv') || f.endsWith('.yml')) && f.startsWith('users')
    );
    for (const uf of userFiles) {
      const filePath = path.join(usersDir, uf);
      if (uf.endsWith('.csv')) {
        const rows = loadCsv(filePath);
        seedData.users.push(...rows);
      } else {
        const parsed = loadYaml(filePath);
        if (parsed && Array.isArray(parsed.users)) {
          seedData.users.push(...parsed.users);
        }
      }
    }
  }

  return seedData;
}

// ─────────────────────────────────────────────────────────────────────────────
// Mock user generation (when seed users aren't available)
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Generate synthetic users for a given city count when pre-generated seed
 * users are not available. This is a fallback; in production, users come
 * from the seed SQL or the database.
 *
 * @param {number} count - Number of users to generate.
 * @param {object[]} cities - Available cities.
 * @returns {object[]} Array of user profile objects.
 */
function generateMockUsers(count, cities) {
  const users = [];
  const cityNames = cities.length > 0
    ? cities.map((c) => c.name)
    : ['上海', '北京', '深圳', '广州', '成都', '杭州', '武汉', '南京', '重庆', '西安'];

  // City population distribution weights (approximate)
  const cityWeights = [0.12, 0.10, 0.09, 0.08, 0.07, 0.06, 0.05, 0.05, 0.04, 0.04];
  const remainingWeight = 1 - cityWeights.reduce((a, b) => a + b, 0);
  const perRemaining = remainingWeight / Math.max(cityNames.length - cityWeights.length, 1);
  const weights = cityNames.map((_, i) => cityWeights[i] || perRemaining);

  // Cuisine preference templates by city (rough mapping)
  const cuisinePrefsByCity = {
    '成都': { '火锅': 0.22, '川菜': 0.28, '串串': 0.12, '烧烤': 0.10, '日料': 0.08, '西餐': 0.06, '粤菜': 0.05, '快餐': 0.05, '其他': 0.04 },
    '重庆': { '火锅': 0.30, '川菜': 0.20, '烧烤': 0.12, '小面': 0.10, '日料': 0.06, '西餐': 0.05, '粤菜': 0.04, '快餐': 0.08, '其他': 0.05 },
    '广州': { '粤菜': 0.30, '早茶': 0.15, '日料': 0.12, '西餐': 0.10, '火锅': 0.10, '川菜': 0.08, '快餐': 0.08, '东南亚': 0.05, '其他': 0.02 },
    '上海': { '本帮菜': 0.18, '日料': 0.15, '西餐': 0.12, '粤菜': 0.12, '火锅': 0.12, '川菜': 0.10, '快餐': 0.08, '东南亚': 0.08, '其他': 0.05 },
    '北京': { '火锅': 0.15, '烤鸭': 0.12, '川菜': 0.12, '日料': 0.12, '西餐': 0.10, '粤菜': 0.08, '快餐': 0.10, '西北菜': 0.08, '其他': 0.13 }
  };

  const districts = ['浦东新区', '朝阳区', '天河区', '武侯区', '西湖区', '鼓楼区', '渝中区', '雁塔区', '洪山区', '锦江区'];

  for (let i = 0; i < count; i++) {
    const cityIdx = weightedIndex(weights);
    const city = cityNames[cityIdx];

    const prefs = cuisinePrefsByCity[city] || {
      '火锅': 0.15, '川菜': 0.12, '粤菜': 0.12, '日料': 0.10, '西餐': 0.10, '快餐': 0.15, '烧烤': 0.10, '其他': 0.16
    };

    // Add personal variation
    const adjustedPrefs = {};
    for (const [k, v] of Object.entries(prefs)) {
      adjustedPrefs[k] = Math.max(0.01, v + (Math.random() - 0.5) * 0.1);
    }
    // Normalize
    const total = Object.values(adjustedPrefs).reduce((s, v) => s + v, 0);
    for (const k of Object.keys(adjustedPrefs)) {
      adjustedPrefs[k] /= total;
    }

    users.push({
      user_id: `u_${Math.random().toString(36).substring(2, 14).toUpperCase()}`,
      device_id: `d_${Math.random().toString(36).substring(2, 14).toUpperCase()}`,
      nickname: `用户${i + 1}`,
      city,
      district: districts[i % districts.length],
      priceLevel: Math.max(1, Math.min(5, Math.round(3 + (Math.random() - 0.5) * 2))),
      cuisinePrefs: adjustedPrefs,
      tasteTags: Math.random() < 0.35 ? ['辣'] : (Math.random() < 0.5 ? ['鲜'] : ['清淡']),
      restaurantHistory: {},
      deviceType: Math.random() < 0.55 ? 'mobile' : 'desktop',
      osType: Math.random() < 0.58 ? 'android' : 'ios'
    });
  }

  return users;
}

/**
 * Weighted random index selector.
 *
 * @param {number[]} weights - Array of weights.
 * @returns {number} Selected index.
 */
function weightedIndex(weights) {
  const total = weights.reduce((s, w) => s + w, 0);
  let r = Math.random() * total;
  for (let i = 0; i < weights.length; i++) {
    r -= weights[i];
    if (r <= 0) return i;
  }
  return weights.length - 1;
}

// ─────────────────────────────────────────────────────────────────────────────
// Main coordinator logic
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Main generation coordinator.
 *
 * Orchestrates the full pipeline: load config, load seed data, generate
 * user journeys per day, dispatch to workers, report progress.
 */
class MasterCoordinator {

  /**
   * @param {object} options
   * @param {string} options.profile - Profile name (demo|lab|full_day).
   * @param {string} [options.startDate] - Start date string (YYYY-MM-DD). Defaults to today.
   * @param {string} [options.apiBase='http://localhost:8080'] - API base URL.
   * @param {string} [options.mode='http'] - Worker mode (http|playwright|kafka).
   * @param {string} [options.kafkaBrokers='kafka-svc:9092'] - Kafka bootstrap servers (kafka mode).
   * @param {string} [options.kafkaTopic='track-raw'] - Kafka topic (kafka mode).
   * @param {boolean} [options.writeMysql=true] - Also write events to MySQL t_track_event (kafka mode).
   * @param {string} [options.mysqlHost='mysql-svc'] - MySQL host for event insertion.
   * @param {string} [options.mysqlUser='root'] - MySQL user.
   * @param {string} [options.mysqlPassword='dbcourse123'] - MySQL password.
   * @param {number} [options.qps] - Override profiles.yml max_qps (0 = 不限速).
   * @param {number} [options.days] - Override profiles.yml days.
   * @param {number} [options.users] - Override profiles.yml total_users.
   * @param {boolean} [options.dryRun=false] - If true, only compute stats, don't send.
   */
  constructor(options) {
    this.profileName = options.profile || 'demo';
    this.startDate = options.startDate ? new Date(options.startDate) : new Date();
    this.apiBase = options.apiBase || 'http://localhost:8080';
    this.mode = options.mode || 'http';
    this.dryRun = options.dryRun || false;
    this.kafkaBrokers = options.kafkaBrokers || 'kafka-svc:9092';
    this.kafkaTopic = options.kafkaTopic || 'track-raw';
    this.writeMysql = options.writeMysql !== false;
    this.mysqlHost = options.mysqlHost || 'mysql-svc';
    this.mysqlUser = options.mysqlUser || 'root';
    this.mysqlPassword = options.mysqlPassword || 'dbcourse123';
    // 覆盖项：undefined = 用 profiles.yml 的值；给了数就覆盖（qps 允许 0 = 不限速）
    this.qpsOverride = options.qps === undefined || options.qps === null ? null : Number(options.qps);
    this.daysOverride = options.days === undefined || options.days === null ? null : Number(options.days);
    this.usersOverride = options.users === undefined || options.users === null ? null : Number(options.users);

    this.config = null;
    this.seedData = null;
    this.generator = null;
    this.workers = [];
    this.reporter = null;

    this.totalEventsGenerated = 0;
    this.totalEventsSent = 0;
    this.totalErrors = 0;
  }

  /**
   * Run the full generation pipeline.
   *
   * @returns {Promise<{profile: string, days: number, users: number,
   *   eventsGenerated: number, eventsSent: number, errors: number,
   *   elapsedMs: number}>}
   */
  async run() {
    const programStart = Date.now();

    console.log(chalk.bold(`\n  db-course Data Generator  v1.0\n`));
    console.log(`  Profile:  ${chalk.cyan(this.profileName)}`);
    console.log(`  Start:    ${chalk.cyan(this.startDate.toISOString().split('T')[0])}`);
    console.log(`  Mode:     ${chalk.cyan(this.mode)}`);
    console.log(`  Dry run:  ${chalk.cyan(String(this.dryRun))}\n`);

    // 1. Load configuration
    await this._loadConfig();

    // 2. Load seed data
    console.log(chalk.gray('  Loading seed data...'));
    // 所有模式（含 kafka/direct）都从 dining-api 拉真实餐厅，这样生成的事件带的
    // restaurant_id 能 join 上 ods.t_restaurant 维表。否则 seed 兜底会编出
    // r_139300 这类 id，维表 join 不上，下游 dws_user_tag 直接为空。
    this.seedData = await loadSeedData(this.apiBase);
    console.log(chalk.gray(`    Restaurants: ${this.seedData.restaurants.length}`));
    console.log(chalk.gray(`    Cities:      ${this.seedData.cities.length}`));

    // 3. Generate or load users
    const targetUsers = this.config.total_users;
    if (this.seedData.users.length > 0) {
      console.log(chalk.gray(`    Users:       ${this.seedData.users.length} (from seed)`));
    } else {
      console.log(chalk.gray(`    Generating ${targetUsers} mock users (no seed data)...`));
      this.seedData.users = generateMockUsers(targetUsers, this.seedData.cities);
    }
    // Trim to target count
    const users = this.seedData.users.slice(0, targetUsers);
    console.log(chalk.gray(`    Active:      ${users.length} users\n`));

    // 4. Initialize generator
    this.generator = new UserJourneyGenerator({
      templates: this.seedData.templates
        ? this.seedData.templates.journeys
        : undefined,
      restaurants: this.seedData.restaurants,
      cities: this.seedData.cities,
      mealWeights: this.seedData.mealWeights,
      priceSensitivity: this.seedData.priceSensitivity
    });

    // 5. Assign activity tiers (power-law)
    const activityMap = assignActivityTiers(users);

    // 6. Initialize workers
    const numWorkers = this.config.workers;
    if (!this.dryRun) {
      const cityShards = shardUsersByCity(users, numWorkers);
      for (let w = 0; w < numWorkers; w++) {
        const shardUsers = cityShards.get(w) || [];
        const city = shardUsers.length > 0 ? shardUsers[0].city : null;

        let worker;
        if (this.mode === 'kafka') {
          worker = new KafkaWorker({
            kafkaBrokers: this.kafkaBrokers,
            topic: this.kafkaTopic,
            workerId: w,
            city,
            batchSize: this.config.batch_size || 500,
            writeMysql: this.writeMysql,
            mysqlHost: this.mysqlHost,
            mysqlUser: this.mysqlUser,
            mysqlPassword: this.mysqlPassword,
          });
          await worker.init();
        } else {
          worker = new Worker({
            mode: this.mode,
            apiBase: this.apiBase,
            workerId: w,
            city,
            batchSize: this.config.batch_size || 50
          });
          if (this.mode === 'playwright') {
            await worker.initialize();
          }
        }
        this.workers.push(worker);
      }
    }

    // 7. Progress reporter
    this.reporter = new ProgressReporter(this.config.days);

    // 8. Token bucket for QPS control
    const bucket = new TokenBucket(this.config.max_qps);

    // 9. Generate events day by day
    for (let day = 0; day < this.config.days; day++) {
      const currentDate = new Date(this.startDate);
      currentDate.setDate(currentDate.getDate() + day);

      console.log(chalk.gray(`\n  [Day ${day + 1}] ${currentDate.toISOString().split('T')[0]}`));

      // Determine which users are active today (everyone is active every day in this model)
      const activeUsers = users;

      // Generate events
      const dayEvents = [];
      for (const user of activeUsers) {
        const events = this.generator.generateDayJourney(user, currentDate);
        dayEvents.push(...events);
      }

      this.totalEventsGenerated += dayEvents.length;
      console.log(chalk.gray(`    Generated ${dayEvents.length} events`));

      // Dispatch
      if (this.dryRun) {
        this.totalEventsSent += dayEvents.length;
        this.reporter.update(day, this.totalEventsSent, this.totalErrors,
          this.workers.map((w) => w.getStats()));
        continue;
      }

      // Shard events to workers by user's city
      const workerEvents = new Map();
      for (let w = 0; w < this.workers.length; w++) {
        workerEvents.set(w, []);
      }

      for (const event of dayEvents) {
        // Simple round-robin by device_id hash for coarse distribution
        const hash = event.device_id.split('').reduce((acc, c) => acc + c.charCodeAt(0), 0);
        const wIdx = hash % this.workers.length;
        workerEvents.get(wIdx).push(event);
      }

      // Dispatch per worker
      const dispatchPromises = [];
      for (let w = 0; w < this.workers.length; w++) {
        const wEvents = workerEvents.get(w) || [];
        if (wEvents.length === 0) continue;

        dispatchPromises.push(
          this._dispatchWorkerBatch(w, wEvents, bucket)
        );
      }

      const results = await Promise.allSettled(dispatchPromises);
      for (const result of results) {
        if (result.status === 'fulfilled') {
          this.totalEventsSent += result.value.sent;
          this.totalErrors += result.value.failed;
        }
      }

      this.reporter.update(day, this.totalEventsSent, this.totalErrors,
        this.workers.map((w) => w.getStats()));
    }

    // 10. Cleanup
    if (!this.dryRun) {
      for (const w of this.workers) {
        if (w instanceof KafkaWorker) {
          await w.flush();
          if (w.writeMysql) {
            await w.writeMysqlFile(`./track_events_worker_${w.workerId}.sql`);
          }
          await w.close();
        } else {
          await w.shutdown();
        }
      }
    }

    // 11. Final report
    this.reporter.finalize();

    return {
      profile: this.profileName,
      days: this.config.days,
      users: users.length,
      eventsGenerated: this.totalEventsGenerated,
      eventsSent: this.totalEventsSent,
      errors: this.totalErrors,
      elapsedMs: Date.now() - programStart
    };
  }

  /**
   * Load profile configuration from profiles.yml.
   */
  async _loadConfig() {
    if (!fs.existsSync(PROFILES_PATH)) {
      throw new Error(`profiles.yml not found at ${PROFILES_PATH}`);
    }
    const raw = fs.readFileSync(PROFILES_PATH, 'utf-8');
    const parsed = yaml.parse(raw);

    if (!parsed || !parsed.profiles || !parsed.profiles[this.profileName]) {
      const available = parsed ? Object.keys(parsed.profiles).join(', ') : '(none)';
      throw new Error(
        `Unknown profile "${this.profileName}". Available: ${available}`
      );
    }

    this.config = parsed.profiles[this.profileName];
    this.config.max_qps = this.config.max_qps || 5;
    this.config.batch_size = this.config.batch_size || 50;

    // CLI 覆盖：不必为了换个速率/天数重建镜像。
    // 注意 max_qps 的单位是**事件/秒**（_dispatchWorkerBatch 里每个事件 consume 一个
    // token），事件按 ≤50 条一批 POST，所以实际 HTTP QPS ≈ max_qps / 50。
    // 必须是正数：TokenBucket 在 rate<=0 时 tryConsume 永远为 false，会无限空转。
    if (this.qpsOverride !== null && !Number.isNaN(this.qpsOverride)) {
      if (!(this.qpsOverride > 0)) {
        throw new Error(`--qps must be > 0 (got ${this.qpsOverride})`);
      }
      this.config.max_qps = this.qpsOverride;
    }
    if (this.daysOverride !== null && !Number.isNaN(this.daysOverride)) {
      this.config.days = this.daysOverride;
    }
    if (this.usersOverride !== null && !Number.isNaN(this.usersOverride)) {
      this.config.total_users = this.usersOverride;
    }

    console.log(
      `  Effective config: users=${this.config.total_users} days=${this.config.days} ` +
      `max_qps=${this.config.max_qps} (profile=${this.profileName})`
    );
  }

  /**
   * Dispatch a batch of events to a specific worker, respecting QPS limits.
   *
   * @param {number} workerId - Worker index.
   * @param {object[]} events - Events to send.
   * @param {TokenBucket} bucket - Shared token bucket for QPS control.
   * @returns {Promise<{sent: number, success: number, failed: number}>}
   */
  async _dispatchWorkerBatch(workerId, events, bucket) {
    const worker = this.workers[workerId];

    // Split into sub-batches to interleave QPS pacing with work
    const subBatchSize = Math.min(worker.batchSize, 50);
    let totalSent = 0;
    let totalSuccess = 0;
    let totalFailed = 0;

    for (let i = 0; i < events.length; i += subBatchSize) {
      const subBatch = events.slice(i, i + subBatchSize);

      // Rate limit: wait for tokens before sending
      for (let t = 0; t < subBatch.length; t++) {
        await bucket.consume();
      }

      const result = await worker.processBatch(subBatch);
      totalSent += result.sent;
      totalSuccess += result.success;
      totalFailed += result.failed;
    }

    return { sent: totalSent, success: totalSuccess, failed: totalFailed };
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// CLI entry point
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Parse CLI arguments and run the coordinator.
 */
function main() {
  const program = new Command();

  program
    .name('master-coordinator')
    .description('Generate and replay user behavior events for db-course')
    .requiredOption('--profile <name>', 'Profile name: demo, lab, or full_day')
    .option('--start-date <date>', 'Start date (YYYY-MM-DD)', '')
    .option('--api-base <url>', 'API base URL', 'http://localhost:8080')
    .option('--mode <mode>', 'Worker mode: http, playwright, or kafka', 'http')
    .option('--kafka-brokers <brokers>', 'Kafka bootstrap servers (kafka mode)', 'kafka-svc:9092')
    .option('--kafka-topic <topic>', 'Kafka topic (kafka mode)', 'track-raw')
    .option('--no-mysql', 'Skip MySQL event insertion (kafka mode)', false)
    .option('--mysql-host <host>', 'MySQL host', 'mysql-svc')
    .option('--mysql-user <user>', 'MySQL user', 'root')
    .option('--mysql-password <pass>', 'MySQL password', 'dbcourse123')
    // 覆盖 profiles.yml 的三个关键量。commander 12 对未声明选项直接报错，
    // 所以 VM 脚本里那句 --qps 500 以前是跑挂的 —— 声明之后才真正可用。
    .option('--qps <n>', 'Override max events/sec (profiles.yml max_qps)', parseFloat)
    .option('--days <n>', 'Override number of days (profiles.yml days)', parseInt)
    .option('--users <n>', 'Override active user count (profiles.yml total_users)', parseInt)
    .option('--dry-run', 'Compute stats without sending events', false)
    .parse(process.argv);

  const opts = program.opts();

  const coordinator = new MasterCoordinator({
    profile: opts.profile,
    startDate: opts.startDate || undefined,
    apiBase: opts.apiBase,
    mode: opts.mode,
    dryRun: opts.dryRun,
    kafkaBrokers: opts.kafkaBrokers,
    kafkaTopic: opts.kafkaTopic,
    writeMysql: opts.mysql !== false,
    mysqlHost: opts.mysqlHost,
    mysqlUser: opts.mysqlUser,
    mysqlPassword: opts.mysqlPassword,
    qps: opts.qps,
    days: opts.days,
    users: opts.users,
  });

  coordinator.run()
    .then((summary) => {
      process.exit(0);
    })
    .catch((err) => {
      console.error(chalk.red(`\n  Fatal error: ${err.message}`));
      if (err.stack) console.error(chalk.gray(err.stack.split('\n').slice(1, 4).join('\n')));
      process.exit(1);
    });
}

main();
