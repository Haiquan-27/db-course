/**
 * @fileoverview Catalog builders — restaurants, menus, advertisers, ad campaigns.
 *
 * The constant tables and tag extractors are the same ones `inject-data.js` uses
 * (that file now imports them from here, so there is one copy).
 *
 * Unlike `inject-data.js`, nothing here touches MySQL or `Math.random`: every
 * entity is a pure function of `(seed, entity index)`, so N shards can rebuild the
 * same catalog independently.
 */

import { randInt, rngFor, weightedRandomPick } from './rng.js';
import { restaurantId, categoryId, itemId, skuId, advertiserId, campaignId, adId, padId } from './ids.js';

// ─────────────────────────────────────────────────────────────────────────────
// Shared constant tables (also used by inject-data.js)
// ─────────────────────────────────────────────────────────────────────────────

export const CUISINE_MAP = {
  '火锅': 'hotpot', '川菜': 'sichuan', '粤菜': 'cantonese', '日料': 'japanese',
  '西餐': 'western', '快餐': 'fastfood', '烧烤': 'bbq', '湘菜': 'hunan',
  '西北菜': 'northwest', '本帮菜': 'shanghai', '浙菜': 'zhejiang',
  '韩餐': 'korean', '东南亚': 'southeast_asian'
};

export const TASTE_KEYWORDS = {
  '辣': '辣', '麻辣': '辣', '香辣': '辣', '微辣': '辣', '劲辣': '辣', '鲜辣': '辣',
  '酸辣': '酸,辣', '甜辣': '甜,辣', '酸甜辣': '酸,甜,辣',
  '甜': '甜', '清甜': '甜', '甜咸': '甜,咸', '甜糯': '甜', '香甜': '甜',
  '酸': '酸', '酸爽': '酸', '酸甜': '酸,甜',
  '鲜': '鲜', '咸鲜': '鲜,咸', '鲜甜': '鲜,甜', '鲜美': '鲜', '鲜香': '鲜', '鲜嫩': '鲜',
  '咸': '咸', '咸甜': '咸,甜', '咸香': '咸',
  '清淡': '清淡', '清爽': '清淡', '清香': '清淡',
  '苦': '苦', '苦甘': '苦',
};

export const CUISINE_DEFAULT_TASTE = {
  '火锅': '辣,鲜', '川菜': '辣,鲜', '湘菜': '辣,鲜',
  '粤菜': '鲜,清淡', '本帮菜': '鲜,甜', '浙菜': '鲜,甜',
  '日料': '鲜,清淡', '韩餐': '辣,鲜',
  '西餐': '鲜,咸', '烧烤': '辣,咸',
  '快餐': '咸,清淡', '西北菜': '咸,鲜',
};

export const CUISINE_SCENE_TAGS = {
  '火锅': 'family,friend', '川菜': 'family,friend,solo', '粤菜': 'family,business',
  '日料': 'date,business,solo', '西餐': 'date,business', '快餐': 'solo',
  '烧烤': 'friend,latenight', '湘菜': 'family,friend',
  '西北菜': 'family,friend', '本帮菜': 'family,business,date', '韩餐': 'friend,date',
};

export const CUISINE_MEAL_TAGS = {
  '火锅': 'lunch,dinner,latenight', '川菜': 'lunch,dinner',
  '粤菜': 'breakfast,lunch,dinner', '日料': 'lunch,dinner',
  '西餐': 'lunch,dinner', '快餐': 'breakfast,lunch',
  '烧烤': 'dinner,latenight', '湘菜': 'lunch,dinner',
  '西北菜': 'lunch,dinner', '本帮菜': 'lunch,dinner',
  '韩餐': 'lunch,dinner,latenight',
};

export const CATEGORY_MEAL_TAGS = {
  '招牌菜': null, '荤菜': null, '素菜': null,
  '主食': 'lunch,dinner', '小吃': 'latenight,snack',
  '饮品': 'breakfast,afternoon', '套餐': 'lunch,dinner',
};

export const CATEGORIES = ['招牌菜', '荤菜', '素菜', '主食', '小吃', '饮品', '套餐'];

export const CATEGORY_ALIAS = {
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

/** Portion variants and their price deltas (from inject-data.js). */
export const SIZE_VARIANTS = [
  { name: '小份', delta: -5 },
  { name: '中份', delta: 0 },
  { name: '大份', delta: 8 },
];

/** Normalise a seed file's category label to one of CATEGORIES. */
export function normalizeCategory(raw) {
  const c = raw || '荤菜';
  return CATEGORY_ALIAS[c] || (CATEGORIES.includes(c) ? c : '荤菜');
}

/**
 * Map a dish's free-text tags to canonical taste tags.
 *
 * @param {string[]|string} dishTags - Raw tags from the dish seed file.
 * @param {string} cuisine - Cuisine (fallback).
 * @returns {string} Comma-separated taste tags.
 */
export function extractTasteTags(dishTags, cuisine) {
  if (!Array.isArray(dishTags)) dishTags = dishTags ? [dishTags] : [];
  const tastes = new Set();
  for (const tag of dishTags) {
    const t = String(tag).trim();
    if (TASTE_KEYWORDS[t]) {
      for (const v of TASTE_KEYWORDS[t].split(',')) tastes.add(v.trim());
    }
  }
  if (tastes.size > 0) return [...tastes].join(',');
  return CUISINE_DEFAULT_TASTE[cuisine] || '鲜,咸';
}

/** Scene tags for a dish, by cuisine and assigned category. */
export function extractSceneTag(cuisine, assignedCategory) {
  const base = CUISINE_SCENE_TAGS[cuisine] || 'solo';
  if (assignedCategory === '饮品') return 'solo,afternoon';
  if (assignedCategory === '套餐') return 'family,business';
  if (assignedCategory === '小吃') return 'solo,friend';
  return base;
}

/** Meal-time tags for a dish, by cuisine and assigned category. */
export function extractMealTimeTag(cuisine, assignedCategory) {
  const catTag = CATEGORY_MEAL_TAGS[assignedCategory];
  if (catTag) return catTag;
  return CUISINE_MEAL_TAGS[cuisine] || 'lunch,dinner';
}

/**
 * Group a restaurant's signature dishes by category the way inject-data does.
 *
 * @param {object[]} allDishes - Dish pool for the cuisine.
 * @param {number} [perCat] - Maximum dishes kept per category.
 * @returns {Array<{dish: object, assignedCategory: string}>} Categorised dishes.
 */
export function selectDishesPerCategory(allDishes, perCat = 5) {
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
    const bucket = byCategory.get(normalizeCategory(d.category));
    if (bucket && bucket.length < perCat) bucket.push(d);
  }
  for (const cat of CATEGORIES) {
    for (const d of byCategory.get(cat)) {
      result.push({ dish: d, assignedCategory: cat });
    }
  }
  return result;
}

// ─────────────────────────────────────────────────────────────────────────────
// Restaurants
// ─────────────────────────────────────────────────────────────────────────────

/** Prefix used for a restaurant's address by cuisine type. */
function deliveryFee(rng, priceLevel) {
  if (priceLevel >= 4) return 0;
  return pickFrom([0, 2, 3, 3, 5, 5], rng);
}

function pickFrom(arr, rng) {
  return arr[Math.floor(rng() * arr.length)];
}

/**
 * Build the full restaurant catalog.
 *
 * Chain stores keep their seed parameters and are multiplied by `scale`; when a
 * city has more stores than districts, store names get a branch number
 * (`海底捞(北京朝阳区2店)`) so names stay unique.
 *
 * @param {object} params - Parameters.
 * @param {number} params.seed - Dataset seed.
 * @param {number} [params.scale] - Restaurant multiplier (1 = seed-file volume).
 * @param {object} params.geo - Result of `loadGeo()`.
 * @param {object} params.seeds - Result of `loadRestaurantSeeds()`.
 * @returns {object[]} Restaurant rows, ordered by sequence.
 */
export function buildRestaurants({ seed, scale = 1, geo, seeds, ratingMissing = 0 }) {
  const out = [];
  let seq = 0;

  const provinceOf = (city) => (geo.cityByCity.get(city) || {}).province || '';
  const districtsOf = (city) => geo.districtsByCity.get(city) || ['商圈'];
  const coordsOf = (city) => geo.cityByCity.get(city) || null;

  // ── Chains ──
  for (let chainIdx = 0; chainIdx < seeds.chains.length; chainIdx++) {
    const chain = seeds.chains[chainIdx];
    if (!Array.isArray(chain.cities)) continue;
    for (let ci = 0; ci < chain.cities.length; ci++) {
      const city = chain.cities[ci];
      if (!geo.cityByCity.has(city)) continue;
      const perCity = Array.isArray(chain.store_count_per_city) ? (chain.store_count_per_city[ci] || 1) : 1;
      const storeCount = Math.max(1, Math.round(perCity * scale));
      const districts = districtsOf(city);
      const coords = coordsOf(city);
      const cuisine = chain.cuisine || '火锅';
      const priceLevel = chain.price_level || 3;
      const baseRating = chain.avg_rating || 4.0;

      for (let s = 0; s < storeCount; s++) {
        seq++;
        const rng = rngFor(seed, 'restaurant', seq);
        const district = districts[s % districts.length];
        const branchNo = Math.floor(s / districts.length) + 1;
        const branchSuffix = branchNo > 1 ? `${branchNo}店` : '店';
        const name = `${chain.brand}(${city}${district}${branchSuffix})`;
        const rating = Math.min(5, Math.max(3.0, baseRating + (rng() - 0.5) * 0.4));
        out.push({
          seq,
          restaurant_id: restaurantId(seq),
          restaurant_name: name,
          brand_name: chain.brand,
          is_chain: true,
          cuisine,
          cuisine_type: cuisine,
          price_level: priceLevel,
          priceLevel,
          city,
          province: provinceOf(city),
          district,
          address: `${city}${district}${chain.brand}${branchNo > 1 ? branchNo : ''}号`,
          latitude: coords ? round4(coords.latitude + (rng() - 0.5) * 0.06) : '',
          longitude: coords ? round4(coords.longitude + (rng() - 0.5) * 0.06) : '',
          avg_rating: rng() < ratingMissing ? '' : round1(rating),
          avgRating: round1(rating),
          rating_count: Math.round(200 + rng() * 20000),
          monthly_sales: Math.round((150 + rng() * 4000) * (priceLevel <= 3 ? 1.4 : 0.8)),
          delivery_fee: deliveryFee(rng, priceLevel),
          min_order_amount: priceLevel >= 4 ? 30 : (rng() < 0.5 ? 0 : 15),
          avg_delivery_minutes: randInt(25, 55, rng),
          open_date: openDate(rng),
          business_hours: businessHoursFor(chain.meal_tags),
          meal_tags: (chain.meal_tags || ['lunch', 'dinner']).join(','),
          mealTags: chain.meal_tags || ['lunch', 'dinner'],
          scene_tags: (chain.scene_tags || ['family']).join(','),
          status: rng() < 0.01 ? 'paused' : 'open',
          signature_dishes: chain.signature_dishes || [],
        });
      }
    }
  }

  // ── Independents ──
  //
  // City assignment happens up front, in two passes:
  //   1. if the budget allows, every city in `cities.csv` gets at least one store
  //      (otherwise users in small cities would have no restaurant to browse, and
  //      their journeys would produce no events at all);
  //   2. the rest follow population, which is what independent restaurant counts
  //      actually track.
  // Each slot draws from its own RNG stream, so the plan does not depend on how the
  // stores are later iterated.
  const independentPerTemplate = Math.max(10, Math.round(10 * scale));
  const totalIndependents = independentPerTemplate * seeds.independent.length;
  const cityPlan = buildIndependentCityPlan({
    seed,
    slots: totalIndependents,
    cities: geo.cities,
    cityWeights: geo.cityWeights,
    totalWeight: geo.totalWeight,
  });

  let indepSlot = 0;
  for (const tmpl of seeds.independent) {
    const cuisine = tmpl.cuisine || '川菜';
    const basePriceRange = tmpl.base_price_range || [40, 100];
    const baseRating = tmpl.base_rating || null;
    for (let i = 0; i < independentPerTemplate; i++) {
      seq++;
      const rng = rngFor(seed, 'restaurant', seq);
      const city = cityPlan[indepSlot++] || '上海';
      const districts = districtsOf(city);
      const coords = coordsOf(city);
      const district = districts[i % districts.length];
      const patterns = tmpl.naming_patterns || ['{owner}餐厅'];
      const pattern = patterns[i % patterns.length];
      const surnames = tmpl.owner_surnames || ['张'];
      const owner = surnames[Math.floor(rng() * surnames.length)];
      const adjectives = tmpl.adjectives || ['经典'];
      const name = pattern
        .replace('{owner}', owner)
        .replace('{district}', district)
        .replace('{adjective}', adjectives[i % adjectives.length])
        .replace('{street}', district + '路')
        .replace('{area}', district);

      const avgPrice = (basePriceRange[0] + basePriceRange[1]) / 2;
      let priceLevel = avgPrice >= 200 ? 5 : avgPrice >= 100 ? 4 : avgPrice >= 60 ? 3 : avgPrice >= 30 ? 2 : 1;
      if (rng() < 0.15) priceLevel = Math.min(5, priceLevel + 1);
      if (rng() < 0.15) priceLevel = Math.max(1, priceLevel - 1);
      const rating = baseRating || round1(3.2 + rng() * 1.7);
      const mealTags = tmpl.meal_tags || ['lunch', 'dinner'];

      out.push({
        seq,
        restaurant_id: restaurantId(seq),
        restaurant_name: name,
        brand_name: '',
        is_chain: false,
        cuisine,
        cuisine_type: cuisine,
        price_level: priceLevel,
        priceLevel,
        city,
        province: provinceOf(city),
        district,
        address: `${city}${district}${name}${district}店地址`,
        latitude: coords ? round4(coords.latitude + (rng() - 0.5) * 0.06) : '',
        longitude: coords ? round4(coords.longitude + (rng() - 0.5) * 0.06) : '',
        avg_rating: rng() < ratingMissing ? '' : rating,
        avgRating: rating,
        rating_count: Math.round(20 + rng() * 4000),
        monthly_sales: Math.round(30 + rng() * 1200),
        delivery_fee: deliveryFee(rng, priceLevel),
        min_order_amount: priceLevel >= 4 ? 20 : (rng() < 0.5 ? 0 : 15),
        avg_delivery_minutes: randInt(25, 60, rng),
        open_date: openDate(rng),
        business_hours: businessHoursFor(mealTags),
        meal_tags: mealTags.join(','),
        mealTags,
        scene_tags: (tmpl.scene_tags || ['family']).join(','),
        status: rng() < 0.02 ? 'paused' : (rng() < 0.005 ? 'closed' : 'open'),
        signature_dishes: [],
      });
    }
  }

  return out;
}

/**
 * Decide which city each independent restaurant goes to.
 *
 * Pass 1 covers every city once when there are enough slots; pass 2 fills the rest
 * by population. Each slot uses its own stream, so the result is independent of
 * iteration order and identical on every machine.
 *
 * @param {object} params - Parameters.
 * @param {number} params.seed - Dataset seed.
 * @param {number} params.slots - Number of independent stores to place.
 * @param {object[]} params.cities - Cities from `cities.csv`.
 * @param {Array<{city: string, weight: number}>} params.cityWeights - Population weights.
 * @param {number} params.totalWeight - Sum of the weights.
 * @returns {string[]} City for each slot.
 */
export function buildIndependentCityPlan({ seed, slots, cities, cityWeights, totalWeight }) {
  const plan = [];
  if (slots >= cities.length) {
    for (const c of cities) plan.push(c.city);
  }
  while (plan.length < slots) {
    const rng = rngFor(seed, 'cityplan', plan.length);
    plan.push(pickWeightedCity(cityWeights, totalWeight, rng) || '上海');
  }
  return plan;
}

function pickWeightedCity(cityDist, total, rng) {
  if (cityDist.length === 0 || total <= 0) return null;
  let r = rng() * total;
  for (const c of cityDist) {
    r -= c.weight;
    if (r <= 0) return c.city;
  }
  return cityDist[cityDist.length - 1].city;
}

function businessHoursFor(mealTags) {
  const tags = Array.isArray(mealTags) ? mealTags : [];
  if (tags.includes('breakfast')) return tags.includes('latenight') ? '07:00-24:00' : '07:00-21:30';
  if (tags.includes('latenight')) return '10:30-24:00';
  return '10:00-22:00';
}

function openDate(rng) {
  const year = 2018 + Math.floor(rng() * 8);
  const month = String(1 + Math.floor(rng() * 12)).padStart(2, '0');
  const day = String(1 + Math.floor(rng() * 28)).padStart(2, '0');
  return `${year}-${month}-${day}`;
}

const round4 = (n) => Math.round(n * 10000) / 10000;
const round1 = (n) => Math.round(n * 10) / 10;

// ─────────────────────────────────────────────────────────────────────────────
// Menu items
// ─────────────────────────────────────────────────────────────────────────────

/** Menu size range per restaurant. */
export const MENU_SIZE_MIN = 15;
export const MENU_SIZE_SPAN = 11; // → 15..25 items

/**
 * Build one restaurant's menu.
 *
 * Item ids are derived from the restaurant sequence and the position in the menu
 * (`dish_%08d`, `seq = restSeq * 64 + idx`), which keeps them unique and stable
 * without any global counter — 64 is the per-restaurant capacity.
 *
 * @param {object} rest - Restaurant pool row.
 * @param {Map<string, object[]>} dishesByCuisine - Dish pools.
 * @param {number} seed - Dataset seed.
 * @returns {object[]} Menu item rows (each carrying its three portion SKUs).
 */
export function buildMenuForRestaurant(rest, dishesByCuisine, seed) {
  const pool = dishesByCuisine.get(rest.cuisine) || dishesByCuisine.get('火锅') || [];
  if (pool.length === 0) return [];

  const rng = rngFor(seed, 'menu', rest.seq);
  const count = Math.min(pool.length, MENU_SIZE_MIN + Math.floor(rng() * MENU_SIZE_SPAN));

  // Deterministic sample without replacement (partial Fisher-Yates on an index array).
  const idx = [];
  for (let i = 0; i < pool.length; i++) idx.push(i);
  for (let i = 0; i < count; i++) {
    const j = i + Math.floor(rng() * (pool.length - i));
    const t = idx[i]; idx[i] = idx[j]; idx[j] = t;
  }
  const chosen = idx.slice(0, count).sort((a, b) => a - b); // menu order follows the dish file

  const categoryCursor = new Map();
  const rows = [];
  for (let k = 0; k < chosen.length; k++) {
    const dish = pool[chosen[k]];
    const category = normalizeCategory(dish.category);
    const sortOrder = (categoryCursor.get(category) || 0) + 1;
    categoryCursor.set(category, sortOrder);
    const minP = Array.isArray(dish.price) ? dish.price[0] : 30;
    const maxP = Array.isArray(dish.price) ? dish.price[1] : 80;
    const price = Math.round((minP + maxP) / 2);
    const popularity = dish.popularity || 0.5;
    const tags = Array.isArray(dish.tags) ? dish.tags : (dish.tags ? [dish.tags] : []);
    const itemSeq = rest.seq * 64 + k + 1;

    rows.push({
      seq: itemSeq,
      item_id: itemId(itemSeq),
      restaurant_id: rest.restaurant_id,
      cuisine: rest.cuisine,
      category,
      category_seq: rest.seq * 7 + CATEGORIES.indexOf(category) + 1,
      item_name: dish.name || `菜品${k}`,
      description: dish.description || '',
      price,
      original_price: Math.round(price * 1.2),
      taste_tags: extractTasteTags(dish.tags, rest.cuisine),
      meal_time_tag: extractMealTimeTag(rest.cuisine, category),
      scene_tag: extractSceneTag(rest.cuisine, category),
      is_signature: tags.includes('招牌'),
      is_available: !(rng() < 0.04),
      sales_count: Math.round(popularity * 5000 * (1 + rng() * 0.6)),
      sort_order: sortOrder,
      cuisine_code: CUISINE_MAP[rest.cuisine] || rest.cuisine,
      // Every item carries the three portion variants the order builder picks from.
      skus: SIZE_VARIANTS.map((v, vi) => ({
        sku_id: skuId((itemSeq - 1) * 3 + vi + 1),
        spec_name: v.name,
        price_delta: v.delta,
        spec_desc: v.name,
        unit_price: Math.max(1, price + v.delta),
      })),
    });
  }
  return rows;
}

/** Category id for a restaurant+category pair (kept in the internal schema's shape). */
export function categoryIdFor(restSeq, category) {
  return categoryId(restSeq * 7 + CATEGORIES.indexOf(category) + 1);
}

/** menu_items.csv row from a menu item pool object. */
export function menuItemRow(item) {
  return {
    item_id: item.item_id,
    restaurant_id: item.restaurant_id,
    cuisine: item.cuisine,
    category: item.category,
    item_name: item.item_name,
    description: item.description,
    price: item.price,
    original_price: item.original_price,
    taste_tags: item.taste_tags,
    meal_time_tag: item.meal_time_tag,
    scene_tag: item.scene_tag,
    is_signature: item.is_signature,
    is_available: item.is_available,
    sales_count: item.sales_count,
    sort_order: item.sort_order,
  };
}

// ─────────────────────────────────────────────────────────────────────────────
// Advertisers & campaigns
// ─────────────────────────────────────────────────────────────────────────────

/** Campaign copy templates (from inject-data.js). */
export const CAMPAIGN_TEMPLATES = [
  { title: '新店开业满减', contentType: 'image', budget: 50000 },
  { title: '夏季新品推广', contentType: 'video', budget: 80000 },
  { title: '会员日特惠', contentType: 'image', budget: 30000 },
  { title: '周末聚餐推荐', contentType: 'text', budget: 20000 },
  { title: '夜宵专场折扣', contentType: 'image', budget: 25000 },
  { title: '午市套餐立减', contentType: 'image', budget: 18000 },
  { title: '品牌周年庆', contentType: 'video', budget: 120000 },
  { title: '新客首单立减', contentType: 'text', budget: 15000 },
];

/** Ad placements a campaign can buy. */
export const AD_PLACEMENTS = [
  { value: 'home_banner', weight: 0.4, cpc: 1.2 },
  { value: 'home_recommend', weight: 0.3, cpc: 0.9 },
  { value: 'search_top', weight: 0.2, cpc: 1.6 },
  { value: 'order_success', weight: 0.1, cpc: 0.6 },
];

export const CAMPAIGNS_PER_ADVERTISER = 4;

/**
 * Build advertisers and their campaigns.
 *
 * Campaign windows are placed inside the dataset's own date range (never relative
 * to the wall clock, unlike inject-data's today±14d window).
 *
 * @param {object} params - Parameters.
 * @param {number} params.seed - Dataset seed.
 * @param {object[]} params.restaurants - Restaurant pool.
 * @param {object[]} params.chains - Chain seed templates.
 * @param {number} params.totalDays - Dataset length in days.
 * @returns {{advertisers: object[], campaigns: object[]}} Advertiser and campaign rows.
 */
export function buildAds({ seed, restaurants, chains, totalDays }) {
  const advertisers = [];
  const campaigns = [];

  const byBrand = new Map();
  for (const r of restaurants) {
    if (!r.brand_name) continue;
    if (!byBrand.has(r.brand_name)) byBrand.set(r.brand_name, []);
    byBrand.get(r.brand_name).push(r.restaurant_id);
  }

  let advSeq = 0;
  let campSeq = 0;
  for (const chain of chains) {
    if (!byBrand.has(chain.brand)) continue;
    advSeq++;
    const rng = rngFor(seed, 'advertiser', advSeq);
    const restIds = byBrand.get(chain.brand);
    advertisers.push({
      seq: advSeq,
      advertiser_id: advertiserId(advSeq),
      advertiser_name: `${chain.brand}餐饮集团`,
      brand: chain.brand,
      restaurant_ids: restIds.join(','),
      balance: Math.round(50000 + rng() * 500000),
      status: 'active',
    });

    for (let c = 0; c < CAMPAIGNS_PER_ADVERTISER; c++) {
      campSeq++;
      const crng = rngFor(seed, 'campaign', campSeq);
      const tmpl = CAMPAIGN_TEMPLATES[(campSeq - 1) % CAMPAIGN_TEMPLATES.length];
      const duration = Math.min(totalDays, 30 + Math.floor(crng() * 90));
      const startOffset = Math.floor(crng() * Math.max(1, totalDays - duration));
      const placementRow = weightedRandomPick(AD_PLACEMENTS, (p) => p.weight, crng);
      const placement = placementRow.value;
      campaigns.push({
        seq: campSeq,
        campaign_id: campaignId(campSeq),
        advertiser_id: advertiserId(advSeq),
        ad_id: adId(advSeq, campSeq),
        title: `${tmpl.title}(${['春季', '夏季', '秋季', '冬季'][c % 4]})`,
        content_type: tmpl.contentType,
        budget: Math.round(tmpl.budget * (0.6 + crng() * 0.8)),
        start_day_offset: startOffset,
        end_day_offset: startOffset + duration,
        placement,
        cpc: Math.round((placementRow.cpc * (0.8 + crng() * 0.5)) * 100) / 100,
        restaurant_id: restIds[Math.floor(crng() * restIds.length)],
      });
    }
  }

  return { advertisers, campaigns };
}

/** `padId` re-export so callers don't need both id modules. */
export { padId };
