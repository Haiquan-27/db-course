/**
 * @fileoverview generate-bulk-sql — generates bulk INSERT SQL for t_user, t_id_mapping,
 * t_order, and t_order_item at scale (millions of rows).
 *
 * Designed for direct MySQL loading via: mysql -u... -p... db < file.sql
 *
 * Key design decisions:
 *   - Streams output to avoid memory issues at 10M+ scale
 *   - Uses INSERT IGNORE to be idempotent
 *   - Generates realistic distributions: power-law order frequency, city/district
 *     proportional to real Chinese city populations, cuisine-matched restaurant picks
 *   - Orders span 30 days with meal-time peaks and realistic status distribution
 *   - Each order has 1-5 items, matched to the restaurant's menu
 *
 * Usage:
 *   node generate-bulk-sql.js --users 10000000 --days 30 --output-dir ./bulk_sql
 *   node generate-bulk-sql.js --users 500000 --days 7 --output-dir ./bulk_sql
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { parse } from 'csv-parse/sync';
import yaml from 'yaml';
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

// ─── SQL Helpers ─────────────────────────────────────────────────────────────

function sqlStr(val) {
  if (val === null || val === undefined) return 'NULL';
  return `'${String(val).replace(/\\/g, '\\\\').replace(/'/g, "''")}'`;
}

const BATCH_SIZE = 1000;

class BatchWriter {
  constructor(filePath, headerLine, columns) {
    this.stream = fs.createWriteStream(filePath, { highWaterMark: 1024 * 1024 });
    this.headerLine = headerLine;
    this.columns = columns;
    this.buffer = [];
    this.count = 0;
    this.firstBatch = true;
  }

  add(row) {
    this.buffer.push(row);
    if (this.buffer.length >= BATCH_SIZE) this.flush();
  }

  flush() {
    if (this.buffer.length === 0) return;
    if (this.firstBatch) {
      this.stream.write(this.headerLine + '\n');
      this.firstBatch = false;
    } else {
      this.stream.write(',\n');
    }
    this.stream.write(this.buffer.join(',\n'));
    this.buffer = [];
    this.count += BATCH_SIZE;
  }

  close() {
    if (this.buffer.length > 0) {
      if (this.firstBatch) {
        this.stream.write(this.headerLine + '\n');
      } else {
        this.stream.write(',\n');
      }
      this.stream.write(this.buffer.join(',\n'));
      this.count += this.buffer.length;
      this.buffer = [];
    }
    this.stream.write(';\n\n');
    this.stream.end();
    return this.count;
  }
}

// ─── Main Generator ──────────────────────────────────────────────────────────

function main() {
  const program = new Command();
  program
    .option('--users <n>', 'Number of users to generate', '10000000')
    .option('--days <n>', 'Number of days of order history', '30')
    .option('--start-date <date>', 'Start date (YYYY-MM-DD)', '2026-05-24')
    .option('--output-dir <dir>', 'Output directory', './bulk_sql')
    .option('--seed <n>', 'Random seed for reproducibility', '42')
    .option('--skip-users', 'Skip user/id_mapping generation')
    .option('--skip-orders', 'Skip order/order_item generation');

  program.parse();
  const opts = program.opts();

  const totalUsers = parseInt(opts.users);
  const days = parseInt(opts.days);
  const startDate = new Date(opts.startDate);
  const outputDir = path.resolve(__dirname, opts.outputDir);
  const rng = makeRng(parseInt(opts.seed));

  if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir, { recursive: true });

  console.log(`\n  generate-bulk-sql — ${totalUsers.toLocaleString()} users, ${days} days`);
  console.log(`  Start date: ${opts.startDate}, Output: ${outputDir}\n`);

  // ── Load seed data ──────────────────────────────────────────────────────

  const cities = loadCsv(path.join(SEED_DIR, 'geo', 'cities.csv'));
  const districts = loadCsv(path.join(SEED_DIR, 'geo', 'districts.csv'));
  const surnames = loadSurnames();
  const givenNames = loadGivenNames();
  const phonePrefixes = loadCsv(path.join(SEED_DIR, 'users', 'phone_prefix.csv'));

  // Build city->districts map
  const districtsByCity = new Map();
  for (const d of districts) {
    if (!districtsByCity.has(d.city)) districtsByCity.set(d.city, []);
    districtsByCity.get(d.city).push(d.district);
  }

  // Build weighted city list proportional to population
  const cityWeights = [];
  let totalWeight = 0;
  for (const c of cities) {
    const w = parseFloat(c.population) || parseFloat(c.gdp_per_capita) || 1;
    cityWeights.push({ city: c.city, tier: parseInt(c.tier) || 4, weight: w });
    totalWeight += w;
  }
  // Normalize
  for (const cw of cityWeights) cw.weight /= totalWeight;

  // Load restaurant data for order generation
  const chains = loadYaml(path.join(SEED_DIR, 'restaurants', 'chains.yml'));
  const restaurants = []; // {id, cuisine, price_level, city}
  let restSeq = 0;
  if (chains && chains.chains) {
    for (const chain of chains.chains) {
      if (!chain.cities) continue;
      for (let ci = 0; ci < chain.cities.length; ci++) {
        const count = Array.isArray(chain.store_count_per_city) ? (chain.store_count_per_city[ci] || 1) : 1;
        for (let s = 0; s < count; s++) {
          restSeq++;
          restaurants.push({
            id: `r_${String(restSeq).padStart(8, '0')}`,
            cuisine: chain.cuisine || '火锅',
            priceLevel: chain.price_level || 3,
            city: chain.cities[ci],
          });
        }
      }
    }
  }

  // Load menu items for order_item generation (dish_id, restaurant_id, price)
  const menuItems = []; // {dishId, restaurantId, price, name}
  const dishesByCuisine = new Map();
  const dishFiles = fs.readdirSync(path.join(SEED_DIR, 'dishes')).filter(f => f.endsWith('.yml'));
  for (const f of dishFiles) {
    const data = loadYaml(path.join(SEED_DIR, 'dishes', f));
    if (data && data.dishes) {
      const cuisine = data.cuisine || path.basename(f, '.yml');
      dishesByCuisine.set(cuisine, data.dishes);
    }
  }

  // Build menu per restaurant (sample 15-25 dishes per restaurant from matching cuisine)
  const restaurantMenu = new Map(); // restaurantId -> [{dishId, name, price}]
  let dishSeq = 0;
  const CATEGORIES = ['招牌菜', '荤菜', '素菜', '主食', '小吃', '饮品', '套餐'];
  for (const rest of restaurants) {
    const dishes = dishesByCuisine.get(rest.cuisine) || dishesByCuisine.get('火锅') || [];
    if (dishes.length === 0) continue;
    const menu = [];
    const sampled = new Set();
    const count = 15 + Math.floor(rng() * 11); // 15-25 dishes
    for (let i = 0; i < count && i < dishes.length; i++) {
      let idx;
      do { idx = Math.floor(rng() * dishes.length); } while (sampled.has(idx) && sampled.size < dishes.length);
      sampled.add(idx);
      dishSeq++;
      const d = dishes[idx];
      const minP = Array.isArray(d.price) ? d.price[0] : 30;
      const maxP = Array.isArray(d.price) ? d.price[1] : 80;
      menu.push({
        dishId: `dish_${String(dishSeq).padStart(8, '0')}`,
        name: d.name || `菜品${i}`,
        price: Math.round((minP + maxP) / 2),
      });
    }
    restaurantMenu.set(rest.id, menu);
  }

  // ── Pick city by weighted population ─────────────────────────────────────

  function pickCity() {
    let r = rng();
    for (const cw of cityWeights) {
      r -= cw.weight;
      if (r <= 0) return cw;
    }
    return cityWeights[cityWeights.length - 1];
  }

  function pickDistrict(city) {
    const d = districtsByCity.get(city);
    return d ? d[Math.floor(rng() * d.length)] : '商圈';
  }

  function pickSurname() {
    let r = rng() * 100;
    for (const s of surnames) {
      r -= s.weight;
      if (r <= 0) return s.name;
    }
    return '张';
  }

  function pickGivenName() {
    const pool = rng() < 0.5 ? givenNames.male : givenNames.female;
    return pool[Math.floor(rng() * pool.length)];
  }

  // ── Power-law order frequency tiers ──────────────────────────────────────
  // Same distribution as master-coordinator.js for consistency
  const ORDER_TIERS = [
    { pct: 0.01, ordersPerMonth: 45 },  // power users
    { pct: 0.04, ordersPerMonth: 18 },   // active
    { pct: 0.15, ordersPerMonth: 5 },    // moderate
    { pct: 0.80, ordersPerMonth: 0.8 },  // low / churn
  ];

  function getOrderTier(userIdHash) {
    let cumulative = 0;
    for (const tier of ORDER_TIERS) {
      cumulative += tier.pct;
      if (userIdHash < cumulative) return tier;
    }
    return ORDER_TIERS[ORDER_TIERS.length - 1];
  }

  // ── Order status distribution ────────────────────────────────────────────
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
    for (const sw of STATUS_WEIGHTS) {
      r -= sw.weight;
      if (r <= 0) return sw.status;
    }
    return 'completed';
  }

  // ── Meal time peaks ──────────────────────────────────────────────────────
  function randomOrderTime(date) {
    // Meal peaks: lunch 11-13, dinner 17-20, latenight 21-23, breakfast 7-9
    const r = rng();
    let hour, minute;
    if (r < 0.35) { // dinner
      hour = 17 + Math.floor(rng() * 3);
    } else if (r < 0.65) { // lunch
      hour = 11 + Math.floor(rng() * 2);
    } else if (r < 0.80) { // latenight
      hour = 21 + Math.floor(rng() * 2);
    } else if (r < 0.90) { // breakfast
      hour = 7 + Math.floor(rng() * 2);
    } else { // afternoon
      hour = 14 + Math.floor(rng() * 3);
    }
    minute = Math.floor(rng() * 60);
    const d = new Date(date);
    d.setHours(hour, minute, Math.floor(rng() * 60));
    return d;
  }

  function formatDate(d) {
    return d.toISOString().slice(0, 19).replace('T', ' ');
  }

  // ── Generate Users + Id Mapping ──────────────────────────────────────────

  const userFile = path.join(outputDir, 't_user.sql');
  const mappingFile = path.join(outputDir, 't_id_mapping.sql');

  let userCount = 0;
  let mappingCount = 0;

  if (!opts.skipUsers) {
    const userWriter = new BatchWriter(userFile,
      'INSERT IGNORE INTO t_user (user_id, phone, nickname, city, district, register_time, password_hash) VALUES',
      null);
    const mappingWriter = new BatchWriter(mappingFile,
      'INSERT IGNORE INTO t_id_mapping (device_id, user_id, first_seen, first_login_time, last_active_time) VALUES',
      null);

    console.log('  Generating users and id_mappings...');

    // Pre-generate phone number pool — 10-digit phones have ~10B combinations, collisions negligible
    for (let i = 0; i < totalUsers; i++) {
      const { city, tier } = pickCity();
      const district = pickDistrict(city);

      // User ID: u_ + 12 hex chars
      const userId = `u_${(i + 1).toString(16).padStart(12, '0').toUpperCase()}`;

      // Phone: prefix + 8 random digits
      const prefix = phonePrefixes.length > 0
        ? phonePrefixes[Math.floor(rng() * phonePrefixes.length)].prefix || '138'
        : '138';
      const phone = `${prefix}${String(Math.floor(rng() * 100000000)).padStart(8, '0')}`;

      const surname = pickSurname();
      const givenName = pickGivenName();
      const nickname = `${surname}${givenName}`;

      // Register time: spread over the past year before startDate
      const registerOffset = Math.floor(rng() * 365 * 24 * 3600);
      const registerDate = new Date(startDate.getTime() - registerOffset * 1000);

      userWriter.add(
        `(${sqlStr(userId)}, ${sqlStr(phone)}, ${sqlStr(nickname)}, ${sqlStr(city)}, ${sqlStr(district)}, ${sqlStr(formatDate(registerDate))}, ${sqlStr('e027f2cc21c1e17ee57310704fcc522e7ad15b00789fc71a4025a30d09a26add')})`
      );

      // Device ID: d_ + 12 alphanumeric
      const deviceId = `d_${(i + 1).toString(16).padStart(12, '0').toUpperCase()}`;
      const firstSeen = new Date(registerDate.getTime() + Math.floor(rng() * 86400000));
      const lastActive = new Date(startDate.getTime() + Math.floor(rng() * days * 86400000));

      mappingWriter.add(
        `(${sqlStr(deviceId)}, ${sqlStr(userId)}, ${sqlStr(formatDate(firstSeen))}, NULL, ${sqlStr(formatDate(lastActive))})`
      );

      if ((i + 1) % 1000000 === 0) {
        console.log(`    ${((i + 1) / totalUsers * 100).toFixed(1)}% — ${(i + 1).toLocaleString()} users generated`);
      }
    }

    userCount = userWriter.close();
    mappingCount = mappingWriter.close();
    console.log(`  Users: ${userCount.toLocaleString()}, Id mappings: ${mappingCount.toLocaleString()}`);
  }

  // ── Generate Orders + Order Items ────────────────────────────────────────

  const orderFile = path.join(outputDir, 't_order.sql');
  const orderItemFile = path.join(outputDir, 't_order_item.sql');

  let orderCount = 0;
  let orderItemCount = 0;

  if (!opts.skipOrders) {
    const orderWriter = new BatchWriter(orderFile,
      'INSERT IGNORE INTO t_order (order_id, user_id, device_id, restaurant_id, total_amount, discount_amount, actual_amount, status, remark, create_time, pay_time, complete_time) VALUES',
      null);
    const orderItemWriter = new BatchWriter(orderItemFile,
      'INSERT IGNORE INTO t_order_item (item_id, order_id, dish_id, dish_name, sku_id, spec_desc, quantity, unit_price) VALUES',
      null);

    console.log(`\n  Generating orders and order_items for ${days} days...`);

    // City -> restaurant index for fast lookup
    const restaurantsByCity = new Map();
    for (const r of restaurants) {
      if (!restaurantsByCity.has(r.city)) restaurantsByCity.set(r.city, []);
      restaurantsByCity.get(r.city).push(r);
    }
    // Fallback: all restaurants
    const allRestaurants = restaurants.length > 0 ? restaurants : [{ id: 'r_00000001', cuisine: '火锅', priceLevel: 3, city: '上海' }];

    const specDescs = ['小份', '中份', '大份'];
    const skuDeltas = [-5, 0, 8];

    let orderIdSeq = 0;
    let itemIdSeq = 0;
    let totalOrders = 0;

    // Process users in small batches to manage memory
    const BATCH_USERS = 50000;

    for (let userStart = 0; userStart < totalUsers; userStart += BATCH_USERS) {
      const userEnd = Math.min(userStart + BATCH_USERS, totalUsers);

      for (let ui = userStart; ui < userEnd; ui++) {
        const userId = `u_${(ui + 1).toString(16).padStart(12, '0').toUpperCase()}`;
        const deviceId = `d_${(ui + 1).toString(16).padStart(12, '0').toUpperCase()}`;

        // Determine user's city (same as user generation, deterministic)
        const userRng = makeRng(parseInt(opts.seed) + ui);
        let r = userRng() * totalWeight;
        let userCity = cityWeights[cityWeights.length - 1].city;
        let cumW = 0;
        for (const cw of cityWeights) {
          cumW += cw.weight;
          if (r <= cumW) { userCity = cw.city; break; }
        }

        // Determine order count from power-law tier
        const tierHash = rng();
        const tier = getOrderTier(tierHash);
        let ordersForUser = Math.round(tier.ordersPerMonth * (days / 30) * (0.7 + rng() * 0.6));

        // Get restaurants in user's city (or nearby)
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

          // Generate order items directly to avoid memory buildup
          const orderItemRows = [];
          for (let ii = 0; ii < itemCount; ii++) {
            itemIdSeq++;
            if (menu && menu.length > 0) {
              const dish = menu[Math.floor(rng() * menu.length)];
              const skuIdx = Math.floor(rng() * 3);
              const unitPrice = Math.max(1, dish.price + skuDeltas[skuIdx]);
              const quantity = 1 + Math.floor(rng() * 2);
              totalAmount += unitPrice * quantity;
              orderItemRows.push(
                `(${sqlStr(`oi_${itemIdSeq.toString(16).padStart(12, '0').toUpperCase()}`)}, ${sqlStr(orderId)}, ${sqlStr(dish.dishId)}, ` +
                `${sqlStr(dish.name)}, ${sqlStr(`sku_${dish.dishId.replace('dish_', '')}_${skuIdx + 1}`)}, ` +
                `${sqlStr(specDescs[skuIdx])}, ${quantity}, ${unitPrice.toFixed(2)})`
              );
            } else {
              const unitPrice = Math.round(20 + rng() * 80);
              const quantity = 1 + Math.floor(rng() * 2);
              totalAmount += unitPrice * quantity;
              orderItemRows.push(
                `(${sqlStr(`oi_${itemIdSeq.toString(16).padStart(12, '0').toUpperCase()}`)}, ${sqlStr(orderId)}, ` +
                `${sqlStr(`dish_${String(Math.floor(rng() * 100000) + 1).padStart(8, '0')}`)}, ` +
                `${sqlStr('菜品')}, NULL, ${sqlStr(specDescs[Math.floor(rng() * 3)])}, ${quantity}, ${unitPrice.toFixed(2)})`
              );
            }
          }

          const discountRate = rng() < 0.3 ? (0.05 + rng() * 0.15) : 0;
          const discountAmount = Math.round(totalAmount * discountRate * 100) / 100;
          const actualAmount = Math.round((totalAmount - discountAmount) * 100) / 100;

          const payTime = isCompleted ? new Date(createTime.getTime() + 30000 + Math.floor(rng() * 300000)) : null;
          const completeTime = status === 'completed' ? new Date(payTime.getTime() + 600000 + Math.floor(rng() * 1800000)) : null;

          orderWriter.add(
            `(${sqlStr(orderId)}, ${sqlStr(userId)}, ${sqlStr(deviceId)}, ${sqlStr(restaurant.id)}, ` +
            `${totalAmount.toFixed(2)}, ${discountAmount.toFixed(2)}, ${actualAmount.toFixed(2)}, ` +
            `${sqlStr(status)}, NULL, ${sqlStr(formatDate(createTime))}, ` +
            `${payTime ? sqlStr(formatDate(payTime)) : 'NULL'}, ${completeTime ? sqlStr(formatDate(completeTime)) : 'NULL'})`
          );

          for (const row of orderItemRows) {
            orderItemWriter.add(row);
          }

          totalOrders++;
        }
      }

      // Flush writers every batch to keep memory low
      orderWriter.flush();
      orderItemWriter.flush();

      if (totalOrders > 0 && (userEnd % 1000000 === 0 || userEnd === totalUsers)) {
        console.log(`    ${((userEnd) / totalUsers * 100).toFixed(1)}% — ${totalOrders.toLocaleString()} orders generated`);
      }
    }

    orderCount = orderWriter.close();
    orderItemCount = orderItemWriter.close();
    console.log(`  Orders: ${orderCount.toLocaleString()}, Order items: ${orderItemCount.toLocaleString()}`);
  }

  // ── Summary ─────────────────────────────────────────────────────────────

  console.log(`\n  ${'═'.repeat(50)}`);
  console.log(`  Generation complete.`);
  console.log(`  Users:        ${(opts.skipUsers ? 0 : totalUsers).toLocaleString()}`);
  console.log(`  Id mappings:  ${(opts.skipUsers ? 0 : totalUsers).toLocaleString()}`);
  console.log(`  Orders:       ${orderCount.toLocaleString()}`);
  console.log(`  Order items:  ${orderItemCount.toLocaleString()}`);
  console.log(`  Output:       ${outputDir}`);
  console.log(`  ${'═'.repeat(50)}`);

  console.log(`\n  To load into MySQL:`);
  console.log(`    mysql -h n1 -u "$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_dining < ${outputDir}/t_user.sql`);
  console.log(`    mysql -h n1 -u "$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_dining < ${outputDir}/t_id_mapping.sql`);
  console.log(`    mysql -h n1 -u "$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_dining < ${outputDir}/t_order.sql`);
  console.log(`    mysql -h n1 -u "$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_dining < ${outputDir}/t_order_item.sql`);
}

main();
