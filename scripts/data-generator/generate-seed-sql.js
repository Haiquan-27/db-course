/**
 * @fileoverview generate-seed-sql — reads seed YAML/CSV files from the seed/
 * directory and produces SQL INSERT statements for key database tables.
 *
 * Outputs one SQL file per table into the seed_sql/ subdirectory:
 *   - t_restaurant.sql       Restaurant records from chains + independent YAML
 *   - t_menu_item.sql        Menu items from dish YAML files
 *   - t_menu_category.sql    Menu categories derived from dish category tags
 *   - t_menu_sku.sql         SKU variations derived from dish price ranges
 *   - t_advertiser.sql       Advertiser records
 *   - t_ad_campaign.sql      Ad campaign records
 *
 * This is a simplified generator — it creates the structural SQL stubs.
 * Full-scale generation (50M users, 1B events) is handled by the master-coordinator.
 *
 * Usage:
 *   node generate-seed-sql.js
 *
 * The generated SQL files use INSERT IGNORE so they are safe to run multiple times.
 *
 * @example
 *   node generate-seed-sql.js
 *   # Writes to seed_sql/t_restaurant.sql, seed_sql/t_menu_item.sql, etc.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import yaml from 'yaml';
import { parse } from 'csv-parse/sync';

// ─────────────────────────────────────────────────────────────────────────────
// Constants
// ─────────────────────────────────────────────────────────────────────────────

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const SEED_DIR = path.resolve(__dirname, 'seed');
const OUTPUT_DIR = path.resolve(__dirname, 'seed_sql');

/** Prefix for generated IDs. */
const ID_PREFIX = {
  restaurant: 'r_',
  dish: 'dish_',
  category: 'cat_',
  sku: 'sku_',
  advertiser: 'adv_',
  campaign: 'camp_'
};

/** Cuisine-to-English mapping for SQL tags. */
const CUISINE_MAP = {
  '火锅': 'hotpot',
  '川菜': 'sichuan',
  '粤菜': 'cantonese',
  '日料': 'japanese',
  '西餐': 'western',
  '快餐': 'fastfood',
  '烧烤': 'bbq',
  '湘菜': 'hunan',
  '西北菜': 'northwest',
  '本帮菜': 'shanghai',
  '浙菜': 'zhejiang',
  '韩餐': 'korean',
  '东南亚': 'southeast_asian'
};

/** Taste keywords extracted from dish tags → taste_tags values. */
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

/** Default taste mapping by cuisine for dishes without explicit taste tags. */
const CUISINE_DEFAULT_TASTE = {
  '火锅': '辣,鲜', '川菜': '辣,鲜', '湘菜': '辣,鲜',
  '粤菜': '鲜,清淡', '本帮菜': '鲜,甜', '浙菜': '鲜,甜',
  '日料': '鲜,清淡', '韩餐': '辣,鲜',
  '西餐': '鲜,咸', '烧烤': '辣,咸',
  '快餐': '咸,清淡', '西北菜': '咸,鲜',
};

/** Scene tag by cuisine (matching CrowdComputeJob crowd rules). */
const CUISINE_SCENE_TAGS = {
  '火锅': 'family,friend',
  '川菜': 'family,friend,solo',
  '粤菜': 'family,business',
  '日料': 'date,business,solo',
  '西餐': 'date,business',
  '快餐': 'solo',
  '烧烤': 'friend,latenight',
  '湘菜': 'family,friend',
  '西北菜': 'family,friend',
  '本帮菜': 'family,business,date',
  '韩餐': 'friend,date',
};

/** Meal time tag by cuisine (matching CrowdComputeJob rules). */
const CUISINE_MEAL_TAGS = {
  '火锅': 'lunch,dinner,latenight',
  '川菜': 'lunch,dinner',
  '粤菜': 'breakfast,lunch,dinner',
  '日料': 'lunch,dinner',
  '西餐': 'lunch,dinner',
  '快餐': 'breakfast,lunch',
  '烧烤': 'dinner,latenight',
  '湘菜': 'lunch,dinner',
  '西北菜': 'lunch,dinner',
  '本帮菜': 'lunch,dinner',
  '韩餐': 'lunch,dinner,latenight',
};

/** Meal time tags by dish category. */
const CATEGORY_MEAL_TAGS = {
  '招牌菜': null, // inherit from cuisine
  '荤菜': null,
  '素菜': null,
  '主食': 'lunch,dinner',
  '小吃': 'latenight,snack',
  '饮品': 'breakfast,afternoon',
  '套餐': 'lunch,dinner',
};

/**
 * Extract taste_tags from dish tags array using TASTE_KEYWORDS mapping.
 * Falls back to cuisine default if no taste keywords found.
 */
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

/**
 * Determine scene_tag for a menu item based on cuisine and dish category.
 */
function extractSceneTag(cuisine, assignedCategory) {
  const base = CUISINE_SCENE_TAGS[cuisine] || 'solo';
  // Vary by category: drinks are more solo, set meals more family
  if (assignedCategory === '饮品') return 'solo,afternoon';
  if (assignedCategory === '套餐') return 'family,business';
  if (assignedCategory === '小吃') return 'solo,friend';
  return base;
}

/**
 * Determine meal_time_tag for a menu item based on cuisine and dish category.
 */
function extractMealTimeTag(cuisine, assignedCategory) {
  const catTag = CATEGORY_MEAL_TAGS[assignedCategory];
  if (catTag) return catTag;
  return CUISINE_MEAL_TAGS[cuisine] || 'lunch,dinner';
}

// ─────────────────────────────────────────────────────────────────────────────
// Utility
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Pad a numeric ID with leading zeros to ensure consistent length.
 *
 * @param {number} num - Sequence number.
 * @param {number} [width=8] - Desired width.
 * @returns {string} Zero-padded string.
 */
function padId(num, width = 8) {
  return String(num).padStart(width, '0');
}

/**
 * Escape a string for use in a SQL value literal (single-quote friendly).
 *
 * @param {string} val - Raw string value.
 * @returns {string} Escaped string.
 */
function sqlEscape(val) {
  if (val === null || val === undefined) return 'NULL';
  const str = String(val).replace(/\\/g, '\\\\').replace(/'/g, "''");
  return `'${str}'`;
}

/**
 * Format a number for SQL (handles decimals without locale issues).
 *
 * @param {number} val - Numeric value.
 * @returns {string} SQL-safe number string.
 */
function sqlNum(val) {
  if (val === null || val === undefined) return 'NULL';
  return String(val);
}

/** Standard menu categories — must match generateMenuCategorySql exactly. */
const CATEGORIES = ['招牌菜', '荤菜', '素菜', '主食', '小吃', '饮品', '套餐'];

/** Map dish-file categories to standard categories. */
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
  '炸鸡/煎炸': '小吃', '凉菜': '小吃',
  '茶饮': '饮品', '酒类': '饮品', '特色饮品': '饮品', '果汁': '饮品',
  '咖啡': '饮品', '甜品饮品': '饮品', '甜品': '饮品',
  '披萨': '套餐',
};

/**
 * Pick up to `perCat` dishes per standard category from a dish list.
 * Returns array of { dish, assignedCategory } objects.
 *
 * @param {Array<object>} allDishes - Raw dish objects from YAML.
 * @param {number} [perCat=5] - Max dishes per category.
 * @returns {Array<{dish: object, assignedCategory: string}>}
 */
function selectDishesPerCategory(allDishes, perCat = 5) {
  const result = [];
  const byCategory = new Map();
  for (const cat of CATEGORIES) byCategory.set(cat, []);
  // Signature dishes go to 招牌菜 first
  for (const d of allDishes) {
    const tags = Array.isArray(d.tags) ? d.tags : (d.tags ? [d.tags] : []);
    if (tags.includes('招牌') && byCategory.get('招牌菜').length < perCat) {
      byCategory.get('招牌菜').push(d);
    }
  }
  // Fill remaining categories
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

/**
 * Ensure output directory exists.
 */
function ensureOutputDir() {
  if (!fs.existsSync(OUTPUT_DIR)) {
    fs.mkdirSync(OUTPUT_DIR, { recursive: true });
  }
}

/**
 * Load a YAML file, returning null if it doesn't exist.
 *
 * @param {string} filePath - Absolute path to YAML file.
 * @returns {object|null} Parsed YAML content or null.
 */
function loadYaml(filePath) {
  if (!fs.existsSync(filePath)) return null;
  return yaml.parse(fs.readFileSync(filePath, 'utf-8'));
}

/**
 * Load a CSV file, returning an empty array if it doesn't exist.
 *
 * @param {string} filePath - Absolute path to CSV file.
 * @returns {Array<object>} Array of parsed rows.
 */
function loadCsv(filePath) {
  if (!fs.existsSync(filePath)) return [];
  const content = fs.readFileSync(filePath, 'utf-8');
  return parse(content, { columns: true, skip_empty_lines: true, relax_column_count: true });
}

/**
 * Write SQL statements to a file.
 *
 * @param {string} filename - Output filename (e.g., 't_restaurant.sql').
 * @param {string} content - SQL content to write.
 */
function writeSql(filename, content) {
  const filePath = path.join(OUTPUT_DIR, filename);
  fs.writeFileSync(filePath, content, 'utf-8');
  console.log(`  Wrote ${filePath} (${content.split('\n').length} lines)`);
}

// ─────────────────────────────────────────────────────────────────────────────
// SQL generators
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Generate t_restaurant.sql from chains.yml and independent.yml.
 *
 * @returns {string} SQL INSERT statements.
 */
function generateRestaurantSql() {
  const lines = [
    '-- db-course: t_restaurant seed data',
    '-- Generated by generate-seed-sql.js',
    `-- ${new Date().toISOString()}`,
    '',
    'INSERT IGNORE INTO t_restaurant (restaurant_id, name, cuisine_type, price_level, city, district, address, tags, avg_rating, latitude, longitude) VALUES'
  ];

  const inserts = [];
  let seq = 0;

  // Load district data for realistic district assignment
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

  // --- Chains ---
  const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
  if (chains && Array.isArray(chains.chains)) {
    for (const chain of chains.chains) {
      if (Array.isArray(chain.cities)) {
        for (let ci = 0; ci < chain.cities.length; ci++) {
          const city = chain.cities[ci];
          const storeCount = Array.isArray(chain.store_count_per_city)
            ? (chain.store_count_per_city[ci] || 1)
            : 1;

          const cityDistricts = districtsByCity.get(city) || ['商圈'];
          for (let s = 0; s < storeCount; s++) {
            seq++;
            const rid = `${ID_PREFIX.restaurant}${padId(seq)}`;
            const name = `${chain.brand}(${city}店)`;
            const cuisine = chain.cuisine || '火锅';
            const priceLevel = chain.price_level || 3;
            const rating = chain.avg_rating || 4.0;
            const tags = (chain.scene_tags || []).concat(chain.meal_tags || []).join(',');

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
            const lat = coords ? (coords.lat + (Math.random() - 0.5) * 0.06).toFixed(4) : 'NULL';
            const lng = coords ? (coords.lng + (Math.random() - 0.5) * 0.06).toFixed(4) : 'NULL';

            inserts.push(
              `(${sqlEscape(rid)}, ${sqlEscape(name)}, ${sqlEscape(cuisine)}, ` +
              `${sqlNum(priceLevel)}, ${sqlEscape(city)}, ${sqlEscape(district)}, ` +
              `${sqlEscape(address)}, ${sqlEscape(tags)}, ${sqlNum(rating)}, ${lat}, ${lng})`
            );
          }
        }
      }
    }
  }

  // --- Independent restaurants from templates ---
  const indep = loadYaml(path.join(SEED_DIR, 'restaurants', 'independent.yml'));
  const cityDist = loadCsv(path.join(SEED_DIR, 'restaurants', 'city_distribution.csv'));

  if (indep && Array.isArray(indep.independent_templates)) {
    // Build city list with district info for random selection
    const topCities = cityDist.slice(0, 50).map(row => row.city);

    for (const tmpl of indep.independent_templates) {
      const cuisine = tmpl.cuisine || '川菜';
      const basePriceRange = tmpl.base_price_range || [40, 100];
      const sceneTags = (tmpl.scene_tags || []).join(',');
      const mealTags = (tmpl.meal_tags || []).join(',');

      // Generate ~10 independent restaurants per cuisine template across cities
      const count = 10;
      for (let i = 0; i < count; i++) {
        seq++;
        const rid = `${ID_PREFIX.restaurant}${padId(seq)}`;
        const city = topCities[Math.floor(Math.random() * topCities.length)] || '上海';

        // Cycle through districts to avoid duplicates
        const cityDistrictsList = districtsByCity.get(city) || ['商圈'];
        const district = cityDistrictsList[i % cityDistrictsList.length];

        // Pick a naming pattern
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

        // Derive price_level from base_price_range
        const avgPrice = (basePriceRange[0] + basePriceRange[1]) / 2;
        let priceLevel;
        if (avgPrice >= 200) priceLevel = 5;
        else if (avgPrice >= 100) priceLevel = 4;
        else if (avgPrice >= 60) priceLevel = 3;
        else if (avgPrice >= 30) priceLevel = 2;
        else priceLevel = 1;
        // Add some variance
        priceLevel = Math.max(1, Math.min(5, priceLevel + (Math.random() < 0.15 ? 1 : 0) - (Math.random() < 0.15 ? 1 : 0)));

        const rating = Math.round((3.2 + Math.random() * 1.7) * 10) / 10;
        const tags = sceneTags + (mealTags ? ',' + mealTags : '');

        // Generate coordinates from city center with small random offset
        const coords = cityCoords.get(city);
        const lat = coords ? (coords.lat + (Math.random() - 0.5) * 0.06).toFixed(4) : 'NULL';
        const lng = coords ? (coords.lng + (Math.random() - 0.5) * 0.06).toFixed(4) : 'NULL';

        inserts.push(
          `(${sqlEscape(rid)}, ${sqlEscape(name)}, ${sqlEscape(cuisine)}, ` +
          `${sqlNum(priceLevel)}, ${sqlEscape(city)}, ${sqlEscape(district)}, ` +
          `${sqlEscape(`${name}${district}店地址`)}, ${sqlEscape(tags)}, ${sqlNum(rating)}, ${lat}, ${lng})`
        );
      }
    }
  }

  if (inserts.length === 0) {
    return '-- No restaurant seed data found.\n';
  }

  lines.push(inserts.join(',\n') + ';');
  lines.push('');
  return lines.join('\n');
}

/**
 * Generate t_menu_category.sql from dish YAML files.
 *
 * @returns {string} SQL INSERT statements.
 */
function generateMenuCategorySql() {
  const lines = [
    '-- db-course: t_menu_category seed data',
    '-- Generated by generate-seed-sql.js',
    `-- ${new Date().toISOString()}`,
    '',
    'INSERT IGNORE INTO t_menu_category (category_id, restaurant_id, name, sort_order) VALUES'
  ];

  const inserts = [];
  let seq = 0;
  let restSeq = 0;

  // Derive categories from chain restaurant menus
  const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
  if (chains && Array.isArray(chains.chains)) {
    for (const chain of chains.chains) {
      if (Array.isArray(chain.cities)) {
        for (let ci = 0; ci < chain.cities.length; ci++) {
          const storeCount = Array.isArray(chain.store_count_per_city)
            ? (chain.store_count_per_city[ci] || 1)
            : 1;

          for (let s = 0; s < storeCount; s++) {
            restSeq++;

            // Standard categories (similar to chain restaurants)
            const categories = ['招牌菜', '荤菜', '素菜', '主食', '小吃', '饮品', '套餐'];
            categories.forEach((catName, idx) => {
              seq++;
              const cid = `${ID_PREFIX.category}${padId(seq)}`;
              const rid = `${ID_PREFIX.restaurant}${padId(restSeq)}`;
              inserts.push(
                `(${sqlEscape(cid)}, ${sqlEscape(rid)}, ${sqlEscape(catName)}, ${sqlNum(idx + 1)})`
              );
            });
          }
        }
      }
    }
  }

  if (inserts.length === 0) {
    return '-- No menu category data found.\n';
  }

  lines.push(inserts.join(',\n') + ';');
  lines.push('');
  return lines.join('\n');
}

/**
 * Generate t_menu_item.sql from dish YAML files.
 *
 * Reads all dish YAML files in seed/dishes/ and creates menu items
 * assigned to chain restaurants based on cuisine type.
 *
 * @returns {string} SQL INSERT statements.
 */
function generateMenuItemSql() {
  const lines = [
    '-- db-course: t_menu_item seed data',
    '-- Generated by generate-seed-sql.js',
    `-- ${new Date().toISOString()}`,
    '',
    'INSERT IGNORE INTO t_menu_item (dish_id, restaurant_id, category_id, name, image_url, price, original_price, description, tags, taste_tags, cuisine_tag, meal_time_tag, scene_tag, sales_count, is_recommended, is_available, sort_order) VALUES'
  ];

  const inserts = [];
  let dishSeq = 0;
  let restSeq = 0;

  // Load all dish YAML files
  const dishesDir = path.join(SEED_DIR, 'dishes');
  const dishFiles = [];
  if (fs.existsSync(dishesDir)) {
    const files = fs.readdirSync(dishesDir).filter((f) => f.endsWith('.yml'));
    for (const f of files) {
      const cuisineName = path.basename(f, '.yml'); // e.g., "hotpot", "sichuan"
      const data = loadYaml(path.join(dishesDir, f));
      if (data && Array.isArray(data.dishes)) {
        dishFiles.push({ cuisine: data.cuisine || cuisineName, dishes: data.dishes });
      }
    }
  }

  if (dishFiles.length === 0) {
    return '-- No menu item seed data found.\n';
  }

  // Build a map: cuisine_type -> chain index in the chain list
  const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
  const chainCuisineMap = new Map();

  if (chains && Array.isArray(chains.chains)) {
    let chainRestSeq = 0;
    for (const chain of chains.chains) {
      if (Array.isArray(chain.cities)) {
        for (let ci = 0; ci < chain.cities.length; ci++) {
          const storeCount = Array.isArray(chain.store_count_per_city)
            ? (chain.store_count_per_city[ci] || 1)
            : 1;

          for (let s = 0; s < storeCount; s++) {
            chainRestSeq++;
            const cuisine = chain.cuisine || '火锅';
            if (!chainCuisineMap.has(cuisine)) {
              chainCuisineMap.set(cuisine, []);
            }
            chainCuisineMap.get(cuisine).push(chainRestSeq);
          }
        }
      }
    }
  }

  restSeq = 0;

  // Assign dishes to matching restaurants
  if (chains && Array.isArray(chains.chains)) {
    for (const chain of chains.chains) {
      if (Array.isArray(chain.cities)) {
        for (let ci = 0; ci < chain.cities.length; ci++) {
          const storeCount = Array.isArray(chain.store_count_per_city)
            ? (chain.store_count_per_city[ci] || 1)
            : 1;

          for (let s = 0; s < storeCount; s++) {
            restSeq++;
            const rid = `${ID_PREFIX.restaurant}${padId(restSeq)}`;
            const chainCuisine = chain.cuisine || '火锅';
            const signatureDishes = chain.signature_dishes || [];

            // Find matching dish file for this cuisine
            const matchingDishFile = dishFiles.find(
              (df) => df.cuisine === chainCuisine
            );

            if (!matchingDishFile) continue;

            // Pick dishes spread across all categories
            const menuDishes = selectDishesPerCategory(matchingDishFile.dishes, 5);

            menuDishes.forEach(({ dish, assignedCategory }, idx) => {
              dishSeq++;
              const did = `${ID_PREFIX.dish}${padId(dishSeq)}`;

              // Compute category ID to match the IDs generated by generateMenuCategorySql:
              //   cat_< (restSeq-1)*7 + categoryIndex + 1 >
              const catIndex = CATEGORIES.indexOf(assignedCategory);
              const cidSeq = (restSeq - 1) * 7 + catIndex + 1;
              const cid = `${ID_PREFIX.category}${padId(cidSeq)}`;

              // Determine price
              const minPrice = Array.isArray(dish.price) ? dish.price[0] : 30;
              const maxPrice = Array.isArray(dish.price) ? dish.price[1] : 80;
              const price = Math.round((minPrice + maxPrice) / 2);

              // Tags
              const tags = Array.isArray(dish.tags) ? dish.tags.join(',') : (dish.tags || '');
              const tasteTags = extractTasteTags(dish.tags, chainCuisine);
              const cuisineTag = CUISINE_MAP[chainCuisine] || chainCuisine;
              const sceneTag = extractSceneTag(chainCuisine, assignedCategory);
              const mealTimeTag = extractMealTimeTag(chainCuisine, assignedCategory);
              const isSignature = signatureDishes.includes(dish.name) ? 1 : 0;
              const popularity = dish.popularity || 0.5;

              inserts.push(
                `(${sqlEscape(did)}, ${sqlEscape(rid)}, ${sqlEscape(cid)}, ` +
                `${sqlEscape(dish.name)}, ${sqlEscape(dish.image_url || '')}, ${sqlNum(price)}, ${sqlNum(Math.round(price * 1.2))}, ` +
                `${sqlEscape(dish.description || '')}, ${sqlEscape(tags)}, ` +
                `${sqlEscape(tasteTags)}, ${sqlEscape(cuisineTag)}, ` +
                `${sqlEscape(mealTimeTag)}, ${sqlEscape(sceneTag)}, ` +
                `${sqlNum(Math.round(popularity * 5000))}, ${sqlNum(isSignature)}, 1, ${sqlNum(idx + 1)})`
              );
            });
          }
        }
      }
    }
  }

  if (inserts.length === 0) {
    return '-- No menu item data could be generated.\n';
  }

  lines.push(inserts.join(',\n') + ';');
  lines.push('');
  return lines.join('\n');
}

/**
 * Generate t_menu_sku.sql with simple size/taste variations.
 *
 * @returns {string} SQL INSERT statements.
 */
function generateMenuSkuSql() {
  const lines = [
    '-- db-course: t_menu_sku seed data',
    '-- Generated by generate-seed-sql.js',
    `-- ${new Date().toISOString()}`,
    '',
    'INSERT IGNORE INTO t_menu_sku (sku_id, dish_id, spec_name, price_delta) VALUES'
  ];

  const inserts = [];
  let skuSeq = 0;
  let dishSeq = 0;

  const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
  if (!chains || !Array.isArray(chains.chains)) {
    return '-- No chain restaurant data found for SKU generation.\n';
  }

  // Load dish files
  const dishesDir = path.join(SEED_DIR, 'dishes');
  let totalDishes = 0;

  if (fs.existsSync(dishesDir)) {
    const files = fs.readdirSync(dishesDir).filter((f) => f.endsWith('.yml'));
    for (const f of files) {
      const data = loadYaml(path.join(dishesDir, f));
      if (data && Array.isArray(data.dishes)) {
        // Count dishes per cuisine file — same logic as generateMenuItemSql
        const selected = selectDishesPerCategory(data.dishes, 5);
        totalDishes += selected.length;
      }
    }
  }

  // Generate 2-3 SKUs per dish (size variants)
  const sizeVariants = [
    { name: '小份', delta: -5 },
    { name: '中份', delta: 0 },
    { name: '大份', delta: 8 }
  ];

  // Count total chain restaurants to determine dish seq
  let restCount = 0;
  for (const chain of chains.chains) {
    if (Array.isArray(chain.cities)) {
      for (let ci = 0; ci < chain.cities.length; ci++) {
        restCount += Array.isArray(chain.store_count_per_city)
          ? (chain.store_count_per_city[ci] || 1)
          : 1;
      }
    }
  }

  for (let d = 1; d <= totalDishes; d++) {
    dishSeq++;
    const did = `${ID_PREFIX.dish}${padId(dishSeq)}`;

    // 3 SKUs per dish
    for (const variant of sizeVariants) {
      skuSeq++;
      const sid = `${ID_PREFIX.sku}${padId(skuSeq)}`;
      inserts.push(
        `(${sqlEscape(sid)}, ${sqlEscape(did)}, ${sqlEscape(variant.name)}, ${sqlNum(variant.delta)})`
      );
    }
  }

  if (inserts.length === 0) {
    return '-- No SKU data generated.\n';
  }

  lines.push(inserts.join(',\n') + ';');
  lines.push('');
  return lines.join('\n');
}

/**
 * Generate t_advertiser.sql from seed data.
 *
 * Creates advertiser records from chain restaurant brands.
 *
 * @returns {string} SQL INSERT statements.
 */
function generateAdvertiserSql() {
  const lines = [
    '-- db-course: t_advertiser seed data',
    '-- Generated by generate-seed-sql.js',
    `-- ${new Date().toISOString()}`,
    '',
    'INSERT IGNORE INTO t_advertiser (advertiser_id, name, brand, restaurant_ids, balance, status) VALUES'
  ];

  const inserts = [];
  let advSeq = 0;
  let restSeq = 0;

  const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
  if (chains && Array.isArray(chains.chains)) {
    for (const chain of chains.chains) {
      advSeq++;
      const advId = `${ID_PREFIX.advertiser}${padId(advSeq)}`;

      // Collect restaurant IDs for this brand
      const restIds = [];
      if (Array.isArray(chain.cities)) {
        for (let ci = 0; ci < chain.cities.length; ci++) {
          const storeCount = Array.isArray(chain.store_count_per_city)
            ? (chain.store_count_per_city[ci] || 1)
            : 1;
          for (let s = 0; s < storeCount; s++) {
            restSeq++;
            restIds.push(`"${ID_PREFIX.restaurant}${padId(restSeq)}"`);
          }
        }
      }

      const brandAbbrev = chain.brand || `brand_${advSeq}`;
      const balance = Math.round(50000 + Math.random() * 500000);

      inserts.push(
        `(${sqlEscape(advId)}, ${sqlEscape(chain.brand + '餐饮集团')}, ${sqlEscape(chain.brand)}, ` +
        `${sqlEscape(`[${restIds.join(',')}]`)}, ${sqlNum(balance)}, 1)`
      );
    }
  }

  if (inserts.length === 0) {
    return '-- No advertiser seed data found.\n';
  }

  lines.push(inserts.join(',\n') + ';');
  lines.push('');
  return lines.join('\n');
}

/**
 * Generate t_ad_campaign.sql with example ad campaigns.
 *
 * Creates a few campaigns per advertiser.
 *
 * @returns {string} SQL INSERT statements.
 */
function generateAdCampaignSql() {
  const lines = [
    '-- db-course: t_ad_campaign seed data',
    '-- Generated by generate-seed-sql.js',
    `-- ${new Date().toISOString()}`,
    '',
    'INSERT IGNORE INTO t_ad_campaign (campaign_id, advertiser_id, ad_id, crowd_id, title, content_type, budget, start_time, end_time, status) VALUES'
  ];

  const inserts = [];
  let campSeq = 0;
  let advSeq = 0;

  const chainCount = (() => {
    const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
    return (chains && Array.isArray(chains.chains)) ? chains.chains.length : 0;
  })();

  const campaignTemplates = [
    { title: '新店开业满减', contentType: 'image', budget: 50000 },
    { title: '夏季新品推广', contentType: 'video', budget: 80000 },
    { title: '会员日特惠', contentType: 'image', budget: 30000 },
    { title: '周末聚餐推荐', contentType: 'text', budget: 20000 },
    { title: '夜宵专场折扣', contentType: 'image', budget: 25000 }
  ];

  for (let a = 1; a <= chainCount; a++) {
    advSeq++;
    const advId = `${ID_PREFIX.advertiser}${padId(advSeq)}`;

    // 2 campaigns per advertiser
    for (let c = 0; c < 2; c++) {
      campSeq++;
      const campId = `${ID_PREFIX.campaign}${padId(campSeq)}`;
      const adId = `ad_adv_${padId(advSeq)}_camp_${padId(campSeq)}`;
      const crowdId = `crowd_dinner_20260605_${campSeq.toString(16).padStart(4, '0')}`;
      const tmpl = campaignTemplates[(campSeq - 1) % campaignTemplates.length];

      inserts.push(
        `(${sqlEscape(campId)}, ${sqlEscape(advId)}, ${sqlEscape(adId)}, ` +
        `${sqlEscape(crowdId)}, ${sqlEscape(`${tmpl.title}(${c === 0 ? '春季' : '夏季'})`)}, ${sqlEscape(tmpl.contentType)}, ` +
        `${sqlNum(tmpl.budget)}, '2026-06-01 00:00:00', '2026-06-30 23:59:59', 1)`
      );
    }
  }

  if (inserts.length === 0) {
    return '-- No campaign seed data found.\n';
  }

  lines.push(inserts.join(',\n') + ';');
  lines.push('');
  return lines.join('\n');
}

// ─────────────────────────────────────────────────────────────────────────────
// Main
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Run all SQL generators and write output files.
 */
function main() {
  ensureOutputDir();

  console.log('  Generating seed SQL...\n');

  const generators = [
    { file: 't_restaurant.sql', gen: generateRestaurantSql },
    { file: 't_menu_category.sql', gen: generateMenuCategorySql },
    { file: 't_menu_item.sql', gen: generateMenuItemSql },
    { file: 't_menu_sku.sql', gen: generateMenuSkuSql },
    { file: 't_advertiser.sql', gen: generateAdvertiserSql },
    { file: 't_ad_campaign.sql', gen: generateAdCampaignSql }
  ];

  for (const { file, gen } of generators) {
    const sql = gen();
    writeSql(file, sql);
  }

  console.log(`\n  ${'─'.repeat(40)}`);
  console.log(`  Output directory: ${OUTPUT_DIR}`);
  console.log('  Done.');
}

main();
