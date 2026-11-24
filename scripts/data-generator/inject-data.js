/**
 * @fileoverview inject-data — generates and directly writes seed + bulk data into MySQL.
 *
 * Replaces generate-seed-sql.js + generate-bulk-sql.js + manual SQL loading.
 * No intermediate SQL files — uses mysql2 to batch INSERT directly.
 *
 * Usage:
 *   node inject-data.js --users 1000000 --days 30
 *   node inject-data.js --users 1000000 --days 30 --skip-seed --skip-orders
 *   node inject-data.js --only-seed   (seed data only, no bulk)
 *
 * Environment variables (or CLI flags):
 *   MYSQL_HOST     default mysql-svc
 *   MYSQL_PORT     default 3306
 *   MYSQL_USER     default root
 *   MYSQL_PASSWORD default dbcourse123
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parse } from 'csv-parse/sync';
import yaml from 'yaml';
import mysql from 'mysql2/promise';
import { Command } from 'commander';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const SEED_DIR = path.resolve(__dirname, 'seed');

// ─── Deterministic seeded RNG (xoshiro128**) ────────────────────────────────
function makeRng(seed) {
  let s = seed | 0;
  function next() {
    s = (s + 0x9e3779b9) | 0;
    let t = s ^ (s >>> 16);
    t = Math.imul(t, 0x21f0aaad);
    t = t ^ (t >>> 15);
    t = Math.imul(t, 0x735a2d97);
    return ((t = t ^ (t >>> 15)) >>> 0) / 4294967296;
  }
  return next;
}

// ─── Data Loading ────────────────────────────────────────────────────────────

function loadCsv(filePath) {
  if (!fs.existsSync(filePath)) return [];
  return parse(fs.readFileSync(filePath, 'utf-8'), { columns: true, skip_empty_lines: true, relax_column_count: true });
}

function loadYaml(filePath) {
  if (!fs.existsSync(filePath)) return null;
  return yaml.parse(fs.readFileSync(filePath, 'utf-8'));
}

function loadSurnames() {
  const content = fs.readFileSync(path.join(SEED_DIR, 'users', 'surnames.txt'), 'utf-8');
  return content.split('\n').filter(l => l.trim() && !l.startsWith('#')).map(l => {
    const parts = l.trim().split(/[,\s]+/);
    return { name: parts[0], weight: parseFloat(parts[1]) || 1 };
  });
}

function loadGivenNames() {
  const male = fs.readFileSync(path.join(SEED_DIR, 'users', 'given_names_male.txt'), 'utf-8')
    .split('\n').filter(l => l.trim());
  const female = fs.readFileSync(path.join(SEED_DIR, 'users', 'given_names_female.txt'), 'utf-8')
    .split('\n').filter(l => l.trim());
  return { male, female };
}

// ─── Shared Constants ────────────────────────────────────────────────────────

const CUISINE_MAP = {
  '火锅': 'hotpot', '川菜': 'sichuan', '粤菜': 'cantonese', '日料': 'japanese',
  '西餐': 'western', '快餐': 'fastfood', '烧烤': 'bbq', '湘菜': 'hunan',
  '西北菜': 'northwest', '本帮菜': 'shanghai', '浙菜': 'zhejiang',
  '韩餐': 'korean', '东南亚': 'southeast_asian'
};

const TASTE_KEYWORDS = {
  '辣': '辣', '麻辣': '辣', '香辣': '辣', '微辣': '辣', '劲辣': '辣', '鲜辣': '辣',
  '酸辣': '酸,辣', '甜辣': '甜,辣', '酸甜辣': '酸,甜,辣',
  '甜': '甜', '清甜': '甜', '甜咸': '甜,咸', '甜糯': '甜', '香甜': '甜',
  '酸': '酸', '酸爽': '酸', '酸甜': '酸,甜',
  '鲜': '鲜', '咸鲜': '鲜,咸', '鲜甜': '鲜,甜', '鲜美': '鲜', '鲜香': '鲜', '鲜嫩': '鲜',
  '咸': '咸', '咸甜': '咸,甜', '咸香': '咸',
  '清淡': '清淡', '清爽': '清淡', '清香': '清淡',
  '苦': '苦', '苦甘': '苦',
};

const CUISINE_DEFAULT_TASTE = {
  '火锅': '辣,鲜', '川菜': '辣,鲜', '湘菜': '辣,鲜',
  '粤菜': '鲜,清淡', '本帮菜': '鲜,甜', '浙菜': '鲜,甜',
  '日料': '鲜,清淡', '韩餐': '辣,鲜',
  '西餐': '鲜,咸', '烧烤': '辣,咸',
  '快餐': '咸,清淡', '西北菜': '咸,鲜',
};

const CUISINE_SCENE_TAGS = {
  '火锅': 'family,friend', '川菜': 'family,friend,solo', '粤菜': 'family,business',
  '日料': 'date,business,solo', '西餐': 'date,business', '快餐': 'solo',
  '烧烤': 'friend,latenight', '湘菜': 'family,friend',
  '西北菜': 'family,friend', '本帮菜': 'family,business,date', '韩餐': 'friend,date',
};

const CUISINE_MEAL_TAGS = {
  '火锅': 'lunch,dinner,latenight', '川菜': 'lunch,dinner',
  '粤菜': 'breakfast,lunch,dinner', '日料': 'lunch,dinner',
  '西餐': 'lunch,dinner', '快餐': 'breakfast,lunch',
  '烧烤': 'dinner,latenight', '湘菜': 'lunch,dinner',
  '西北菜': 'lunch,dinner', '本帮菜': 'lunch,dinner',
  '韩餐': 'lunch,dinner,latenight',
};

const CATEGORY_MEAL_TAGS = {
  '招牌菜': null, '荤菜': null, '素菜': null,
  '主食': 'lunch,dinner', '小吃': 'latenight,snack',
  '饮品': 'breakfast,afternoon', '套餐': 'lunch,dinner',
};

const CATEGORIES = ['招牌菜', '荤菜', '素菜', '主食', '小吃', '饮品', '套餐'];

const CATEGORY_ALIAS = {
  '海鲜': '荤菜', '肉类': '荤菜', '烤肉': '荤菜', '牛羊肉': '荤菜',
  '刺身': '荤菜', '寿司': '荤菜', '热菜': '荤菜', '小炒': '荤菜',
  '蒸菜': '荤菜', '口味系列': '荤菜', '干锅/铁板': '荤菜', '腊味/熏制': '荤菜',
  '红烧/浓油赤酱': '荤菜', '烧腊': '荤菜', '河鲜海鲜': '荤菜',
  '主菜': '荤菜', '烤物': '荤菜', '炸物': '荤菜', '煮物': '荤菜',
  '汤/锅': '荤菜', '炖/焖': '荤菜', '主餐': '荤菜',
  '豆制品': '素菜', '蔬菜': '素菜', '蔬菜素菜': '素菜', '时蔬素菜': '素菜',
  '冷盘': '素菜', '凉菜': '素菜', '泡菜/小菜': '素菜', '沙拉/凉菜': '素菜',
  '清蒸/清淡': '素菜', '汤品': '素菜', '汤羹': '素菜', '汤': '素菜',
  '前菜': '素菜', '特色': '素菜', '擂': '素菜',
  '面食主食': '主食', '点心/主食': '主食', '拌饭/面食': '主食',
  '意面': '主食', '点心': '主食',
  '小吃/主食': '小吃', '小吃甜品': '小吃', '小食': '小吃',
  '炸鸡/煎炸': '小吃',
  '茶饮': '饮品', '酒类': '饮品', '特色饮品': '饮品', '果汁': '饮品',
  '咖啡': '饮品', '甜品饮品': '饮品', '甜品': '饮品',
  '披萨': '套餐',
};

function extractTasteTags(dishTags, cuisine) {
  if (!Array.isArray(dishTags)) dishTags = dishTags ? [dishTags] : [];
  const tastes = new Set();
  for (const tag of dishTags) {
    const t = tag.trim();
    if (TASTE_KEYWORDS[t]) {
      for (const v of TASTE_KEYWORDS[t].split(',')) tastes.add(v.trim());
    }
  }
  if (tastes.size > 0) return [...tastes].join(',');
  return CUISINE_DEFAULT_TASTE[cuisine] || '鲜,咸';
}

function extractSceneTag(cuisine, assignedCategory) {
  const base = CUISINE_SCENE_TAGS[cuisine] || 'solo';
  if (assignedCategory === '饮品') return 'solo,afternoon';
  if (assignedCategory === '套餐') return 'family,business';
  if (assignedCategory === '小吃') return 'solo,friend';
  return base;
}

function extractMealTimeTag(cuisine, assignedCategory) {
  const catTag = CATEGORY_MEAL_TAGS[assignedCategory];
  if (catTag) return catTag;
  return CUISINE_MEAL_TAGS[cuisine] || 'lunch,dinner';
}

function selectDishesPerCategory(allDishes, perCat = 5) {
  const result = [];
  const byCategory = new Map();
  for (const cat of CATEGORIES) byCategory.set(cat, []);
  for (const d of allDishes) {
    const tags = Array.isArray(d.tags) ? d.tags : (d.tags ? [d.tags] : []);
    if (tags.includes('招牌') && byCategory.get('招牌菜').length < perCat) {
      byCategory.get('招牌菜').push(d);
    }
  }
  for (const d of allDishes) {
    const tags = Array.isArray(d.tags) ? d.tags : (d.tags ? [d.tags] : []);
    if (tags.includes('招牌') && byCategory.get('招牌菜').includes(d)) continue;
    const raw = d.category || '荤菜';
    const mapped = CATEGORY_ALIAS[raw] || (CATEGORIES.includes(raw) ? raw : '荤菜');
    const bucket = byCategory.get(mapped);
    if (bucket && bucket.length < perCat) bucket.push(d);
  }
  for (const cat of CATEGORIES) {
    for (const d of byCategory.get(cat)) {
      result.push({ dish: d, assignedCategory: cat });
    }
  }
  return result;
}

function padId(num, width = 8) {
  return String(num).padStart(width, '0');
}

// ─── MySQL Batch Writer ──────────────────────────────────────────────────────

class MysqlBatchWriter {
  constructor(pool, table, columns, { batchSize = 500, database = 'db_course_dining' } = {}) {
    this.pool = pool;
    this.table = table;
    this.columns = columns;
    this.batchSize = batchSize;
    this.database = database;
    this.buffer = [];
    this.totalInserted = 0;
    this.totalBatches = 0;
  }

  add(row) {
    this.buffer.push(row);
    if (this.buffer.length >= this.batchSize) return this.flush();
    return Promise.resolve();
  }

  async flush() {
    if (this.buffer.length === 0) return;
    await this._insertBatch(this.buffer);
    this.buffer = [];
  }

  async _insertBatch(rows) {
    if (rows.length === 0) return;
    const cols = this.columns.join(', ');
    const rowPlaceholder = `(${this.columns.map(() => '?').join(', ')})`;
    const sql = `INSERT IGNORE INTO ${this.table} (${cols}) VALUES ${rows.map(() => rowPlaceholder).join(', ')}`;
    const flatValues = rows.flat();
    try {
      const conn = await this.pool.getConnection();
      await conn.changeUser({ database: this.database });
      const [result] = await conn.query(sql, flatValues);
      this.totalInserted += result.affectedRows;
      this.totalBatches++;
      conn.release();
    } catch (err) {
      if (rows.length > 1) {
        const half = Math.ceil(rows.length / 2);
        await this._insertBatch(rows.slice(0, half));
        await this._insertBatch(rows.slice(half));
      } else {
        // Single row failed — skip (likely duplicate)
        if (!String(err.message).includes('Duplicate')) {
          console.error(`  WARN insert ${this.table} row: ${err.message.slice(0, 100)}`);
        }
      }
    }
  }

  async close() {
    await this.flush();
    return this.totalInserted;
  }
}

// ─── Seed Data Generation ────────────────────────────────────────────────────

async function injectSeedData(pool) {
  console.log('\n  === Phase 1: Seed Data ===\n');

  // Truncate existing seed tables
  const conn = await pool.getConnection();
  await conn.changeUser({ database: 'db_course_dining' });
  await conn.query('SET FOREIGN_KEY_CHECKS = 0');
  await conn.query('TRUNCATE TABLE t_menu_sku');
  await conn.query('TRUNCATE TABLE t_menu_item');
  await conn.query('TRUNCATE TABLE t_menu_category');
  await conn.query('TRUNCATE TABLE t_restaurant');
  // 广告主/投放两套库都有（crowd 给出价报表，dining 给首页广告位），一起清
  await conn.query('TRUNCATE TABLE t_ad_campaign');
  await conn.query('TRUNCATE TABLE t_advertiser');
  await conn.changeUser({ database: 'db_course_crowd' });
  await conn.query('TRUNCATE TABLE t_ad_campaign');
  await conn.query('TRUNCATE TABLE t_advertiser');
  await conn.query('SET FOREIGN_KEY_CHECKS = 1');
  conn.release();
  console.log('  Truncated seed tables');

  const districts = loadCsv(path.join(SEED_DIR, 'geo', 'districts.csv'));
  const districtsByCity = new Map();
  for (const d of districts) {
    if (!districtsByCity.has(d.city)) districtsByCity.set(d.city, []);
    districtsByCity.get(d.city).push(d.district);
  }

  // Load city coordinates for latitude/longitude generation
  const cityCoords = new Map();
  const cityCoordData = loadCsv(path.join(SEED_DIR, 'geo', 'cities.csv'));
  for (const row of cityCoordData) {
    if (row.latitude && row.longitude) {
      cityCoords.set(row.city, { lat: parseFloat(row.latitude), lng: parseFloat(row.longitude) });
    }
  }

  // Track district usage per city to cycle and build unique addresses
  const districtCounter = new Map();

  const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
  const indep = loadYaml(path.join(SEED_DIR, 'restaurants', 'independent.yml'));
  const cityDist = loadCsv(path.join(SEED_DIR, 'restaurants', 'city_distribution.csv'));

  // Load dish files
  const dishesByCuisine = new Map();
  const dishesDir = path.join(SEED_DIR, 'dishes');
  if (fs.existsSync(dishesDir)) {
    for (const f of fs.readdirSync(dishesDir).filter(f => f.endsWith('.yml'))) {
      const data = loadYaml(path.join(dishesDir, f));
      if (data && Array.isArray(data.dishes)) {
        dishesByCuisine.set(data.cuisine || path.basename(f, '.yml'), data.dishes);
      }
    }
  }

  // ── Restaurants ──
  const restWriter = new MysqlBatchWriter(pool, 't_restaurant',
    ['restaurant_id', 'name', 'cuisine_type', 'price_level', 'city', 'district', 'address', 'tags', 'avg_rating', 'latitude', 'longitude'],
    { batchSize: 200 });

  let restSeq = 0;
  const restaurantList = []; // track for menu generation

  // Chains
  if (chains && Array.isArray(chains.chains)) {
    for (const chain of chains.chains) {
      if (!Array.isArray(chain.cities)) continue;
      for (let ci = 0; ci < chain.cities.length; ci++) {
        const city = chain.cities[ci];
        const storeCount = Array.isArray(chain.store_count_per_city) ? (chain.store_count_per_city[ci] || 1) : 1;
        for (let s = 0; s < storeCount; s++) {
          restSeq++;
          const rid = `r_${padId(restSeq)}`;
          const cuisine = chain.cuisine || '火锅';
          const priceLevel = chain.price_level || 3;
          const rating = chain.avg_rating || 4.0;
          const tags = (chain.scene_tags || []).concat(chain.meal_tags || []).join(',');
          const cityDistricts = districtsByCity.get(city) || ['商圈'];
          // Cycle through districts to avoid duplicates
          const district = cityDistricts[s % cityDistricts.length];
          const ddKey = `${city}|${district}`;
          const ddCount = (districtCounter.get(ddKey) || 0) + 1;
          districtCounter.set(ddKey, ddCount);
          const address = ddCount > 1
            ? `${chain.brand}${city}${district}${ddCount}店`
            : `${chain.brand}${city}${district}店`;

          // Generate coordinates from city center with small random offset
          const coords = cityCoords.get(city);
          const lat = coords ? Math.round((coords.lat + (Math.random() - 0.5) * 0.06) * 10000) / 10000 : null;
          const lng = coords ? Math.round((coords.lng + (Math.random() - 0.5) * 0.06) * 10000) / 10000 : null;

          await restWriter.add([
            rid, `${chain.brand}(${city}店)`, cuisine, priceLevel, city, district,
            address, tags, rating, lat, lng
          ]);
          restaurantList.push({ seq: restSeq, id: rid, cuisine, priceLevel, city, signatureDishes: chain.signature_dishes || [] });
        }
      }
    }
  }

  // Independent
  if (indep && Array.isArray(indep.independent_templates)) {
    const topCities = cityDist.slice(0, 50).map(row => row.city);
    for (const tmpl of indep.independent_templates) {
      const cuisine = tmpl.cuisine || '川菜';
      const basePriceRange = tmpl.base_price_range || [40, 100];
      const sceneTags = (tmpl.scene_tags || []).join(',');
      const mealTags = (tmpl.meal_tags || []).join(',');
      for (let i = 0; i < 10; i++) {
        restSeq++;
        const rid = `r_${padId(restSeq)}`;
        const city = topCities[Math.floor(Math.random() * topCities.length)] || '上海';
        const cityDistrictsList = districtsByCity.get(city) || ['商圈'];
        // Cycle through districts to avoid duplicates
        const district = cityDistrictsList[i % cityDistrictsList.length];
        const patterns = tmpl.naming_patterns || ['{owner}餐厅'];
        const pattern = patterns[i % patterns.length];
        const surnames = tmpl.owner_surnames || ['张'];
        const owner = surnames[Math.floor(Math.random() * surnames.length)];
        const name = pattern
          .replace('{owner}', owner)
          .replace('{district}', district)
          .replace('{adjective}', (tmpl.adjectives || ['经典'])[i % (tmpl.adjectives || []).length])
          .replace('{street}', district + '路')
          .replace('{area}', district);
        const avgPrice = (basePriceRange[0] + basePriceRange[1]) / 2;
        let priceLevel;
        if (avgPrice >= 200) priceLevel = 5;
        else if (avgPrice >= 100) priceLevel = 4;
        else if (avgPrice >= 60) priceLevel = 3;
        else if (avgPrice >= 30) priceLevel = 2;
        else priceLevel = 1;
        priceLevel = Math.max(1, Math.min(5, priceLevel + (Math.random() < 0.15 ? 1 : 0) - (Math.random() < 0.15 ? 1 : 0)));
        const rating = Math.round((3.2 + Math.random() * 1.7) * 10) / 10;
        const tags = sceneTags + (mealTags ? ',' + mealTags : '');

        // Generate coordinates from city center with small random offset
        const coords = cityCoords.get(city);
        const lat = coords ? Math.round((coords.lat + (Math.random() - 0.5) * 0.06) * 10000) / 10000 : null;
        const lng = coords ? Math.round((coords.lng + (Math.random() - 0.5) * 0.06) * 10000) / 10000 : null;

        await restWriter.add([rid, name, cuisine, priceLevel, city, district, `${name}${district}店地址`, tags, rating, lat, lng]);
        restaurantList.push({ seq: restSeq, id: rid, cuisine, priceLevel, city, signatureDishes: [] });
      }
    }
  }

  const restCount = await restWriter.close();
  console.log(`  Restaurants: ${restCount.toLocaleString()}`);

  // ── Menu Categories ──
  const catWriter = new MysqlBatchWriter(pool, 't_menu_category',
    ['category_id', 'restaurant_id', 'name', 'sort_order'], { batchSize: 500 });

  let catSeq = 0;
  for (const rest of restaurantList) {
    for (let idx = 0; idx < CATEGORIES.length; idx++) {
      catSeq++;
      await catWriter.add([`cat_${padId(catSeq)}`, rest.id, CATEGORIES[idx], idx + 1]);
    }
  }

  const catCount = await catWriter.close();
  console.log(`  Menu categories: ${catCount.toLocaleString()}`);

  // ── Menu Items ──
  const dishWriter = new MysqlBatchWriter(pool, 't_menu_item',
    ['dish_id', 'restaurant_id', 'category_id', 'name', 'image_url', 'price', 'original_price',
     'description', 'tags', 'taste_tags', 'cuisine_tag', 'meal_time_tag', 'scene_tag',
     'sales_count', 'is_recommended', 'is_available', 'sort_order'], { batchSize: 500 });

  let dishSeq = 0;

  for (const rest of restaurantList) {
    const dishes = dishesByCuisine.get(rest.cuisine) || dishesByCuisine.get('火锅') || [];
    if (dishes.length === 0) continue;
    const menuDishes = selectDishesPerCategory(dishes, 5);
    for (let idx = 0; idx < menuDishes.length; idx++) {
      const { dish, assignedCategory } = menuDishes[idx];
      dishSeq++;
      const did = `dish_${padId(dishSeq)}`;
      const catIndex = CATEGORIES.indexOf(assignedCategory);
      const cidSeq = (rest.seq - 1) * 7 + catIndex + 1;
      const cid = `cat_${padId(cidSeq)}`;
      const minPrice = Array.isArray(dish.price) ? dish.price[0] : 30;
      const maxPrice = Array.isArray(dish.price) ? dish.price[1] : 80;
      const price = Math.round((minPrice + maxPrice) / 2);
      const tags = Array.isArray(dish.tags) ? dish.tags.join(',') : (dish.tags || '');
      const tasteTags = extractTasteTags(dish.tags, rest.cuisine);
      const cuisineTag = CUISINE_MAP[rest.cuisine] || rest.cuisine;
      const sceneTag = extractSceneTag(rest.cuisine, assignedCategory);
      const mealTimeTag = extractMealTimeTag(rest.cuisine, assignedCategory);
      const isSignature = rest.signatureDishes.includes(dish.name) ? 1 : 0;
      const popularity = dish.popularity || 0.5;

      await dishWriter.add([
        did, rest.id, cid, dish.name || `菜品${idx}`, dish.image_url || '', price,
        Math.round(price * 1.2), dish.description || '', tags, tasteTags, cuisineTag,
        mealTimeTag, sceneTag, Math.round(popularity * 5000), isSignature, 1, idx + 1
      ]);
    }
  }

  const dishCount = await dishWriter.close();
  console.log(`  Menu items: ${dishCount.toLocaleString()}`);

  // ── Menu SKUs ──
  const skuWriter = new MysqlBatchWriter(pool, 't_menu_sku',
    ['sku_id', 'dish_id', 'spec_name', 'price_delta'], { batchSize: 1000 });

  const sizeVariants = [
    { name: '小份', delta: -5 },
    { name: '中份', delta: 0 },
    { name: '大份', delta: 8 }
  ];
  let skuSeq = 0;
  for (let d = 1; d <= dishSeq; d++) {
    const did = `dish_${padId(d)}`;
    for (const variant of sizeVariants) {
      skuSeq++;
      await skuWriter.add([`sku_${padId(skuSeq)}`, did, variant.name, variant.delta]);
    }
  }

  const skuCount = await skuWriter.close();
  console.log(`  Menu SKUs: ${skuCount.toLocaleString()}`);

  // ── Advertisers ──
  // 同样双写：crowd 库给出价/定向/报表，dining 库给首页广告位（见下方 campaigns 注释）。
  const advWriter = new MysqlBatchWriter(pool, 't_advertiser',
    ['advertiser_id', 'name', 'brand', 'restaurant_ids', 'balance', 'status'],
    { batchSize: 200, database: 'db_course_crowd' });
  const advWriterDining = new MysqlBatchWriter(pool, 't_advertiser',
    ['advertiser_id', 'name', 'brand', 'restaurant_ids', 'balance', 'status'],
    { batchSize: 200, database: 'db_course_dining' });

  let advSeq = 0;
  let advRestSeq = 0;
  const advertiserList = [];
  if (chains && Array.isArray(chains.chains)) {
    for (const chain of chains.chains) {
      advSeq++;
      const advId = `adv_${padId(advSeq)}`;
      const restIds = [];
      if (Array.isArray(chain.cities)) {
        for (let ci = 0; ci < chain.cities.length; ci++) {
          const storeCount = Array.isArray(chain.store_count_per_city) ? (chain.store_count_per_city[ci] || 1) : 1;
          for (let s = 0; s < storeCount; s++) {
            advRestSeq++;
            restIds.push(`r_${padId(advRestSeq)}`);
          }
        }
      }
      const balance = Math.round(50000 + Math.random() * 500000);
      const row = [advId, chain.brand + '餐饮集团', chain.brand, JSON.stringify(restIds), balance, 1];
      await advWriter.add(row);
      await advWriterDining.add(row);
      advertiserList.push({ seq: advSeq, id: advId });
    }
  }

  const advCount = await advWriter.close();
  await advWriterDining.close();
  console.log(`  Advertisers: ${advCount.toLocaleString()}`);

  // ── Ad Campaigns ──
  // 投放窗口**相对今天**：start = 今天-14 天，end = 今天+14 天。
  // 原来写死 2026-06-01..2026-06-30，演示日期一过这个窗口，
  // 食客端首页广告位（dining-api /homepage/ads 的 Top-N 要求 start_time <= NOW() <= end_time）
  // 就永远查不到任何投放，页面上的广告横幅一直是空的。
  const campStart = new Date(Date.now() - 14 * 86400000);
  const campEnd = new Date(Date.now() + 14 * 86400000);
  const fmtTs = (d) => {
    const p = (n) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
  };
  const campStartStr = fmtTs(campStart);
  const campEndStr = fmtTs(campEnd);

  // 广告表两套库都要写：出价/定向/报表在 crowd 库（crowd-api 读），
  // 首页广告位由 dining-api 读自己库里的 t_ad_campaign/t_advertiser（System A 不跨库读 System B）。
  const campWriter = new MysqlBatchWriter(pool, 't_ad_campaign',
    ['campaign_id', 'advertiser_id', 'ad_id', 'crowd_id', 'title', 'content_type', 'budget', 'start_time', 'end_time', 'status'],
    { batchSize: 200, database: 'db_course_crowd' });
  const campWriterDining = new MysqlBatchWriter(pool, 't_ad_campaign',
    ['campaign_id', 'advertiser_id', 'ad_id', 'crowd_id', 'title', 'content_type', 'budget', 'start_time', 'end_time', 'status'],
    { batchSize: 200, database: 'db_course_dining' });

  const campaignTemplates = [
    { title: '新店开业满减', contentType: 'image', budget: 50000 },
    { title: '夏季新品推广', contentType: 'video', budget: 80000 },
    { title: '会员日特惠', contentType: 'image', budget: 30000 },
    { title: '周末聚餐推荐', contentType: 'text', budget: 20000 },
    { title: '夜宵专场折扣', contentType: 'image', budget: 25000 }
  ];

  let campSeq = 0;
  for (const adv of advertiserList) {
    for (let c = 0; c < 2; c++) {
      campSeq++;
      const campId = `camp_${padId(campSeq)}`;
      const adId = `ad_adv_${padId(adv.seq)}_camp_${padId(campSeq)}`;
      const crowdId = `crowd_dinner_${campStartStr.slice(0, 10).replace(/-/g, '')}_${campSeq.toString(16).padStart(4, '0')}`;
      const tmpl = campaignTemplates[(campSeq - 1) % campaignTemplates.length];
      const row = [
        campId, adv.id, adId, crowdId,
        `${tmpl.title}(${c === 0 ? '春季' : '夏季'})`, tmpl.contentType, tmpl.budget,
        campStartStr, campEndStr, 1
      ];
      await campWriter.add(row);
      await campWriterDining.add(row);
    }
  }

  const campCount = await campWriter.close();
  await campWriterDining.close();
  console.log(`  Ad campaigns: ${campCount.toLocaleString()}`);

  return { restCount, catCount, dishCount, skuCount, advCount, campCount, restaurantList };
}

// ─── Bulk Data Generation ────────────────────────────────────────────────────

async function injectBulkData(pool, opts, seedData) {
  const totalUsers = opts.users;
  const days = opts.days;
  const startDate = new Date(opts.startDate);
  const rng = makeRng(opts.seed);

  console.log(`\n  === Phase 2: Bulk Data — ${totalUsers.toLocaleString()} users, ${days} days ===\n`);

  // Load geo data
  const cities = loadCsv(path.join(SEED_DIR, 'geo', 'cities.csv'));
  const districtRows = loadCsv(path.join(SEED_DIR, 'geo', 'districts.csv'));
  const surnames = loadSurnames();
  const givenNames = loadGivenNames();
  const phonePrefixes = loadCsv(path.join(SEED_DIR, 'users', 'phone_prefix.csv'));

  const districtsByCity = new Map();
  for (const d of districtRows) {
    if (!districtsByCity.has(d.city)) districtsByCity.set(d.city, []);
    districtsByCity.get(d.city).push(d.district);
  }

  const cityWeights = [];
  let totalWeight = 0;
  for (const c of cities) {
    const w = parseFloat(c.population) || parseFloat(c.gdp_per_capita) || 1;
    cityWeights.push({ city: c.city, tier: parseInt(c.tier) || 4, weight: w });
    totalWeight += w;
  }
  for (const cw of cityWeights) cw.weight /= totalWeight;

  // Build restaurant index for orders
  const restaurants = seedData.restaurantList.map(r => ({
    id: r.id, cuisine: r.cuisine, priceLevel: r.priceLevel, city: r.city
  }));
  const restaurantsByCity = new Map();
  for (const r of restaurants) {
    if (!restaurantsByCity.has(r.city)) restaurantsByCity.set(r.city, []);
    restaurantsByCity.get(r.city).push(r);
  }
  const allRestaurants = restaurants.length > 0 ? restaurants : [{ id: 'r_00000001', cuisine: '火锅', priceLevel: 3, city: '上海' }];

  // Build menu per restaurant (from dish files)
  const dishesByCuisine = new Map();
  const dishFilesDir = path.join(SEED_DIR, 'dishes');
  if (fs.existsSync(dishFilesDir)) {
    for (const f of fs.readdirSync(dishFilesDir).filter(f => f.endsWith('.yml'))) {
      const data = loadYaml(path.join(dishFilesDir, f));
      if (data && data.dishes) {
        dishesByCuisine.set(data.cuisine || path.basename(f, '.yml'), data.dishes);
      }
    }
  }

  const restaurantMenu = new Map();
  let menuDishSeq = 0;
  const menuRng = makeRng(12345);
  for (const rest of restaurants) {
    const dishes = dishesByCuisine.get(rest.cuisine) || dishesByCuisine.get('火锅') || [];
    if (dishes.length === 0) continue;
    const menu = [];
    const sampled = new Set();
    const count = 15 + Math.floor(menuRng() * 11);
    for (let i = 0; i < count && i < dishes.length; i++) {
      let idx;
      do { idx = Math.floor(menuRng() * dishes.length); } while (sampled.has(idx) && sampled.size < dishes.length);
      sampled.add(idx);
      menuDishSeq++;
      const d = dishes[idx];
      const minP = Array.isArray(d.price) ? d.price[0] : 30;
      const maxP = Array.isArray(d.price) ? d.price[1] : 80;
      menu.push({
        dishId: `dish_${padId(menuDishSeq)}`,
        name: d.name || `菜品${i}`,
        price: Math.round((minP + maxP) / 2),
      });
    }
    restaurantMenu.set(rest.id, menu);
  }

  function pickCity() {
    let r = rng();
    for (const cw of cityWeights) { r -= cw.weight; if (r <= 0) return cw; }
    return cityWeights[cityWeights.length - 1];
  }
  function pickDistrict(city) {
    const d = districtsByCity.get(city);
    return d ? d[Math.floor(rng() * d.length)] : '商圈';
  }
  function pickSurname() {
    let r = rng() * 100;
    for (const s of surnames) { r -= s.weight; if (r <= 0) return s.name; }
    return '张';
  }
  function pickGivenName() {
    const pool = rng() < 0.5 ? givenNames.male : givenNames.female;
    return pool[Math.floor(rng() * pool.length)];
  }

  const ORDER_TIERS = [
    { pct: 0.01, ordersPerMonth: 45 },
    { pct: 0.04, ordersPerMonth: 18 },
    { pct: 0.15, ordersPerMonth: 5 },
    { pct: 0.80, ordersPerMonth: 0.8 },
  ];
  function getOrderTier(hash) {
    let cumulative = 0;
    for (const tier of ORDER_TIERS) { cumulative += tier.pct; if (hash < cumulative) return tier; }
    return ORDER_TIERS[ORDER_TIERS.length - 1];
  }

  const STATUS_WEIGHTS = [
    { status: 'completed', weight: 0.72 },
    { status: 'paid', weight: 0.08 },
    { status: 'cooking', weight: 0.03 },
    { status: 'delivering', weight: 0.02 },
    { status: 'pending', weight: 0.05 },
    { status: 'cancelled', weight: 0.07 },
    { status: 'refunded', weight: 0.03 },
  ];
  function pickOrderStatus() {
    let r = rng();
    for (const sw of STATUS_WEIGHTS) { r -= sw.weight; if (r <= 0) return sw.status; }
    return 'completed';
  }

  function randomOrderTime(date) {
    const r = rng();
    let hour;
    if (r < 0.35) hour = 17 + Math.floor(rng() * 3);
    else if (r < 0.65) hour = 11 + Math.floor(rng() * 2);
    else if (r < 0.80) hour = 21 + Math.floor(rng() * 2);
    else if (r < 0.90) hour = 7 + Math.floor(rng() * 2);
    else hour = 14 + Math.floor(rng() * 3);
    const minute = Math.floor(rng() * 60);
    const second = Math.floor(rng() * 60);
    const d = new Date(date);
    d.setHours(hour, minute, second);
    return d;
  }

  function formatDate(d) {
    return d.toISOString().slice(0, 19).replace('T', ' ');
  }

  // ── Truncate bulk tables ──
  const conn = await pool.getConnection();
  await conn.changeUser({ database: 'db_course_dining' });
  await conn.query('SET FOREIGN_KEY_CHECKS = 0');
  await conn.query('TRUNCATE TABLE t_order_item');
  await conn.query('TRUNCATE TABLE t_order');
  await conn.query('TRUNCATE TABLE t_id_mapping');
  await conn.query('TRUNCATE TABLE t_user');
  await conn.query('SET FOREIGN_KEY_CHECKS = 1');
  conn.release();
  console.log('  Truncated bulk tables');

  // ── Users + Id Mapping ──
  if (!opts.skipUsers) {
    const userWriter = new MysqlBatchWriter(pool, 't_user',
      ['user_id', 'phone', 'nickname', 'city', 'district', 'register_time', 'password_hash'],
      { batchSize: 1000 });

    const mappingWriter = new MysqlBatchWriter(pool, 't_id_mapping',
      ['device_id', 'user_id', 'first_seen', 'first_login_time', 'last_active_time'],
      { batchSize: 1000 });

    console.log('  Injecting users and id_mappings...');

    for (let i = 0; i < totalUsers; i++) {
      const { city } = pickCity();
      const district = pickDistrict(city);
      const userId = `u_${(i + 1).toString(16).padStart(12, '0').toUpperCase()}`;
      const prefix = phonePrefixes.length > 0
        ? phonePrefixes[Math.floor(rng() * phonePrefixes.length)].prefix || '138'
        : '138';
      const phone = `${prefix}${String(Math.floor(rng() * 100000000)).padStart(8, '0')}`;
      const surname = pickSurname();
      const givenName = pickGivenName();
      const nickname = `${surname}${givenName}`;
      const registerOffset = Math.floor(rng() * 365 * 24 * 3600);
      const registerDate = new Date(startDate.getTime() - registerOffset * 1000);

      await userWriter.add([userId, phone, nickname, city, district, formatDate(registerDate), 'e027f2cc21c1e17ee57310704fcc522e7ad15b00789fc71a4025a30d09a26add']);

      const deviceId = `d_${(i + 1).toString(16).padStart(12, '0').toUpperCase()}`;
      const firstSeen = new Date(registerDate.getTime() + Math.floor(rng() * 86400000));
      const lastActive = new Date(startDate.getTime() + Math.floor(rng() * days * 86400000));
      await mappingWriter.add([deviceId, userId, formatDate(firstSeen), null, formatDate(lastActive)]);

      if ((i + 1) % 200000 === 0) {
        console.log(`    ${(i + 1).toLocaleString()} / ${totalUsers.toLocaleString()} users (${((i + 1) / totalUsers * 100).toFixed(1)}%)`);
      }
    }

    const userCount = await userWriter.close();
    const mappingCount = await mappingWriter.close();
    console.log(`  Users: ${userCount.toLocaleString()}, Id mappings: ${mappingCount.toLocaleString()}`);
  }

  // ── Orders + Order Items ──
  if (!opts.skipOrders) {
    const orderWriter = new MysqlBatchWriter(pool, 't_order',
      ['order_id', 'user_id', 'device_id', 'restaurant_id', 'total_amount', 'discount_amount',
       'actual_amount', 'status', 'remark', 'create_time', 'pay_time', 'complete_time'],
      { batchSize: 500 });

    const orderItemWriter = new MysqlBatchWriter(pool, 't_order_item',
      ['item_id', 'order_id', 'dish_id', 'dish_name', 'sku_id', 'spec_desc', 'quantity', 'unit_price'],
      { batchSize: 1000 });

    console.log(`\n  Injecting orders and order_items for ${days} days...`);

    const specDescs = ['小份', '中份', '大份'];
    const skuDeltas = [-5, 0, 8];
    let orderIdSeq = 0;
    let itemIdSeq = 0;
    let totalOrders = 0;

    const BATCH_USERS = 50000;

    for (let userStart = 0; userStart < totalUsers; userStart += BATCH_USERS) {
      const userEnd = Math.min(userStart + BATCH_USERS, totalUsers);

      for (let ui = userStart; ui < userEnd; ui++) {
        const userId = `u_${(ui + 1).toString(16).padStart(12, '0').toUpperCase()}`;
        const deviceId = `d_${(ui + 1).toString(16).padStart(12, '0').toUpperCase()}`;

        // Deterministic city for this user
        const userRng = makeRng(parseInt(opts.seed) + ui);
        let r = userRng() * totalWeight;
        let userCity = cityWeights[cityWeights.length - 1].city;
        let cumW = 0;
        for (const cw of cityWeights) {
          cumW += cw.weight;
          if (r <= cumW) { userCity = cw.city; break; }
        }

        const tierHash = rng();
        const tier = getOrderTier(tierHash);
        let ordersForUser = Math.round(tier.ordersPerMonth * (days / 30) * (0.7 + rng() * 0.6));

        let cityRestaurants = restaurantsByCity.get(userCity) || allRestaurants;
        if (cityRestaurants.length === 0) cityRestaurants = allRestaurants;

        for (let oi = 0; oi < ordersForUser; oi++) {
          orderIdSeq++;
          const orderId = `o_${orderIdSeq.toString(16).padStart(12, '0').toUpperCase()}`;

          const restaurant = rng() < 0.9
            ? cityRestaurants[Math.floor(rng() * cityRestaurants.length)]
            : allRestaurants[Math.floor(rng() * allRestaurants.length)];

          const dayOffset = Math.floor(rng() * days);
          const orderDate = new Date(startDate.getTime() + dayOffset * 86400000);
          const createTime = randomOrderTime(orderDate);
          const status = pickOrderStatus();
          const isCompleted = status === 'completed' || status === 'paid';

          const menu = restaurantMenu.get(restaurant.id);
          const itemCount = menu ? (1 + Math.floor(rng() * 4)) : 1;
          let totalAmount = 0;

          for (let ii = 0; ii < itemCount; ii++) {
            itemIdSeq++;
            if (menu && menu.length > 0) {
              const dish = menu[Math.floor(rng() * menu.length)];
              const skuIdx = Math.floor(rng() * 3);
              const unitPrice = Math.max(1, dish.price + skuDeltas[skuIdx]);
              const quantity = 1 + Math.floor(rng() * 2);
              totalAmount += unitPrice * quantity;
              await orderItemWriter.add([
                `oi_${itemIdSeq.toString(16).padStart(12, '0').toUpperCase()}`,
                orderId, dish.dishId, dish.name,
                `sku_${dish.dishId.replace('dish_', '')}_${skuIdx + 1}`,
                specDescs[skuIdx], quantity, unitPrice.toFixed(2)
              ]);
            } else {
              const unitPrice = Math.round(20 + rng() * 80);
              const quantity = 1 + Math.floor(rng() * 2);
              totalAmount += unitPrice * quantity;
              await orderItemWriter.add([
                `oi_${itemIdSeq.toString(16).padStart(12, '0').toUpperCase()}`,
                orderId,
                `dish_${String(Math.floor(rng() * 100000) + 1).padStart(8, '0')}`,
                '菜品', null,
                specDescs[Math.floor(rng() * 3)],
                quantity, unitPrice.toFixed(2)
              ]);
            }
          }

          const discountRate = rng() < 0.3 ? (0.05 + rng() * 0.15) : 0;
          const discountAmount = Math.round(totalAmount * discountRate * 100) / 100;
          const actualAmount = Math.round((totalAmount - discountAmount) * 100) / 100;
          const payTime = isCompleted ? new Date(createTime.getTime() + 30000 + Math.floor(rng() * 300000)) : null;
          const completeTime = status === 'completed' ? new Date(payTime.getTime() + 600000 + Math.floor(rng() * 1800000)) : null;

          await orderWriter.add([
            orderId, userId, deviceId, restaurant.id,
            totalAmount.toFixed(2), discountAmount.toFixed(2), actualAmount.toFixed(2),
            status, null, formatDate(createTime),
            payTime ? formatDate(payTime) : null,
            completeTime ? formatDate(completeTime) : null
          ]);

          totalOrders++;
        }
      }

      if (totalOrders > 0 && (userEnd % 500000 === 0 || userEnd === totalUsers)) {
        console.log(`    ${userEnd.toLocaleString()} / ${totalUsers.toLocaleString()} users — ${totalOrders.toLocaleString()} orders`);
      }
    }

    const orderCount = await orderWriter.close();
    const orderItemCount = await orderItemWriter.close();
    console.log(`  Orders: ${orderCount.toLocaleString()}, Order items: ${orderItemCount.toLocaleString()}`);
  }
}

// ─── Main ────────────────────────────────────────────────────────────────────

async function main() {
  const program = new Command();
  program
    .option('--users <n>', 'Number of users to generate', '1000000')
    .option('--days <n>', 'Number of days of order history', '30')
    .option('--start-date <date>', 'Start date (YYYY-MM-DD)', '2026-05-24')
    .option('--seed <n>', 'Random seed for reproducibility', '42')
    .option('--mysql-host <host>', 'MySQL host', process.env.MYSQL_HOST || 'mysql-svc')
    .option('--mysql-port <port>', 'MySQL port', process.env.MYSQL_PORT || '3306')
    .option('--mysql-user <user>', 'MySQL user', process.env.MYSQL_USER || 'root')
    .option('--mysql-password <pwd>', 'MySQL password', process.env.MYSQL_PASSWORD || 'dbcourse123')
    .option('--skip-seed', 'Skip seed data (restaurants, menus, etc.)')
    .option('--skip-users', 'Skip user/id_mapping generation')
    .option('--skip-orders', 'Skip order/order_item generation')
    .option('--only-seed', 'Only inject seed data, no bulk');

  program.parse();
  const opts = program.opts();

  const totalUsers = parseInt(opts.users);
  const days = parseInt(opts.days);

  console.log(`\n  ${'═'.repeat(50)}`);
  console.log(`  inject-data — Direct MySQL Injection`);
  console.log(`  ${totalUsers.toLocaleString()} users, ${days} days`);
  console.log(`  MySQL: ${opts.mysqlHost}:${opts.mysqlPort}`);
  console.log(`  ${'═'.repeat(50)}\n`);

  const pool = mysql.createPool({
    host: opts.mysqlHost,
    port: parseInt(opts.mysqlPort),
    user: opts.mysqlUser,
    password: opts.mysqlPassword,
    waitForConnections: true,
    connectionLimit: 20,
    queueLimit: 0,
    charset: 'utf8mb4',
  });

  // Increase max_allowed_packet
  try {
    const conn = await pool.getConnection();
    await conn.query("SET GLOBAL max_allowed_packet = 268435456");
    await conn.query("SET GLOBAL net_buffer_length = 32768");
    conn.release();
    console.log('  MySQL max_allowed_packet set to 256MB');
  } catch (err) {
    console.log(`  Warning: could not set max_allowed_packet: ${err.message}`);
  }

  const startTime = Date.now();

  let seedData = null;
  if (!opts.skipSeed) {
    seedData = await injectSeedData(pool);
  } else {
    // Need restaurant list for order generation even if skipping seed
    // Load from existing data in DB
    console.log('\n  Loading restaurant list from DB for order generation...');
    const conn = await pool.getConnection();
    await conn.changeUser({ database: 'db_course_dining' });
    const [rows] = await conn.query('SELECT restaurant_id, cuisine_type, price_level, city FROM t_restaurant');
    conn.release();
    seedData = {
      restaurantList: rows.map((r, i) => ({
        seq: i + 1, id: r.restaurant_id, cuisine: r.cuisine_type,
        priceLevel: r.price_level, city: r.city, signatureDishes: []
      }))
    };
    console.log(`  Loaded ${seedData.restaurantList.length} restaurants from DB`);
  }

  if (!opts.onlySeed) {
    await injectBulkData(pool, { ...opts, users: totalUsers, days, startDate: opts.startDate, seed: parseInt(opts.seed) }, seedData);
  }

  await pool.end();

  const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
  console.log(`\n  ${'═'.repeat(50)}`);
  console.log(`  Complete! Elapsed: ${elapsed}s`);
  console.log(`  ${'═'.repeat(50)}\n`);
}

main().catch(err => {
  console.error('FATAL:', err);
  process.exit(1);
});
