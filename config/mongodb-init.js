// =============================================================================
// MongoDB Initialization Script — db-course Crowd Packet System
//
// Creates collections, indexes, and inserts sample documents for:
//   - ad_creatives              — Advertising creative content
//   - user_behavior_snapshots   — Periodic user behavior snapshots
//
// Usage:
//   mongosh mongodb://localhost:27017/crowd_packet mongodb-init.js
//   -- or --
//   mongosh --eval "load('mongodb-init.js')"
//
// When used with docker-compose, mount this file to /docker-entrypoint-initdb.d/
// and MongoDB will execute it automatically on first start.
// =============================================================================

// Switch to target database (auto-creates if not exists)
db = db.getSiblingDB('crowd_packet');

print('[mongodb-init.js] Initializing database: crowd_packet');

// =============================================================================
// 1. ad_creatives — Advertising creative content store
//    Stores ad creatives with content, targeting, and stats
//    Document model: nested content (images/video/text) and targeting rules
// =============================================================================

print('[mongodb-init.js] Creating collection: ad_creatives');

// Create collection explicitly (optional, will be auto-created on first insert)
db.createCollection('ad_creatives');

// --- Indexes ---

// Unique index on ad_id — business key for ad creative lookup
db.ad_creatives.createIndex(
  { ad_id: 1 },
  {
    unique: true,
    name: 'idx_ad_creatives_ad_id',
    background: true
  }
);

// Index on advertiser_id — filter creatives by advertiser
db.ad_creatives.createIndex(
  { advertiser_id: 1 },
  {
    name: 'idx_ad_creatives_advertiser_id',
    background: true
  }
);

// Index on status — filter active/paused/ended campaigns
db.ad_creatives.createIndex(
  { status: 1 },
  {
    name: 'idx_ad_creatives_status',
    background: true
  }
);

// Index on targeting.crowd_ids — find creatives targeting a specific crowd
db.ad_creatives.createIndex(
  { 'targeting.crowd_ids': 1 },
  {
    name: 'idx_ad_creatives_targeting_crowd_ids',
    background: true
  }
);

// Compound index: advertiser + status — common query pattern for ad dashboards
db.ad_creatives.createIndex(
  { advertiser_id: 1, status: 1, create_time: -1 },
  {
    name: 'idx_ad_creatives_advertiser_status_time',
    background: true
  }
);

print('[mongodb-init.js] Created 5 indexes on ad_creatives');

// --- Sample document ---
print('[mongodb-init.js] Inserting sample ad creative document...');

db.ad_creatives.insertOne({
  ad_id: 'ad_hdl_hotpot_promo_001',
  advertiser_id: 'adv_001',
  campaign_id: 'camp_001',
  title: '海底捞火锅季 · 满200减50',
  content: {
    type: 'image',
    images: [
      {
        url: 'https://cdn.example.com/banner_1080x720.jpg',
        width: 1080,
        height: 720
      },
      {
        url: 'https://cdn.example.com/banner_750x1334.jpg',
        width: 750,
        height: 1334
      }
    ],
    text: '冬日火锅狂欢，全场菜品8折起',
    video: null,
    landing_url: 'https://m.example.com/promo/hdl/hotpot'
  },
  targeting: {
    crowd_ids: ['crowd_dinner_spicy_20260605_a3f2'],
    cities: ['上海', '北京', '深圳'],
    meal_times: ['dinner', 'latenight'],
    budget_type: 'CPC',
    bid_price: 2.5
  },
  stats: {
    impressions: 1250000,
    clicks: 38000,
    orders: 1200,
    spend: 95000.00,
    ctr: 0.0304
  },
  status: 'running',
  create_time: new Date('2026-06-01T00:00:00Z'),
  update_time: new Date('2026-06-05T12:00:00Z')
});

print('[mongodb-init.js] Sample ad creative inserted.');

// =============================================================================
// 2. user_behavior_snapshots — Periodic user behavior snapshots
//    Stores 30-day behavior sequence snapshots for crowd analysis
//    TTL index auto-deletes snapshots after 90 days
// =============================================================================

print('[mongodb-init.js] Creating collection: user_behavior_snapshots');

db.createCollection('user_behavior_snapshots');

// --- Indexes ---

// Compound index on user_id + snapshot_date — primary lookup for user snapshots
db.user_behavior_snapshots.createIndex(
  { user_id: 1, snapshot_date: 1 },
  {
    unique: true,
    name: 'idx_ubs_user_snapshot',
    background: true
  }
);

// TTL index on snapshot_date — auto-delete snapshots older than 90 days
// expireAfterSeconds: 90 days = 90 * 24 * 60 * 60 = 7776000
db.user_behavior_snapshots.createIndex(
  { snapshot_date: 1 },
  {
    name: 'idx_ubs_snapshot_date_ttl',
    expireAfterSeconds: 7776000,
    background: true
  }
);

// Index on user_id alone — for user-level queries
db.user_behavior_snapshots.createIndex(
  { user_id: 1 },
  {
    name: 'idx_ubs_user_id',
    background: true
  }
);

print('[mongodb-init.js] Created 3 indexes on user_behavior_snapshots');

// --- Sample document ---
print('[mongodb-init.js] Inserting sample user behavior snapshot...');

db.user_behavior_snapshots.insertOne({
  user_id: 'u_B4E3A1D02C05',
  device_id: 'd_A3F2B9C01D04',
  snapshot_date: '2026-06-05',
  window_days: 30,
  behavior_sequence: [
    { ts: new Date('2026-06-05T18:30:00Z'), type: 'search', kw: '火锅' },
    { ts: new Date('2026-06-05T18:32:00Z'), type: 'view', restaurant_id: 'r_001', duration_ms: 45000 },
    { ts: new Date('2026-06-05T18:35:00Z'), type: 'click', element: 'coupon_btn' },
    { ts: new Date('2026-06-05T19:10:00Z'), type: 'order', restaurant_id: 'r_001', amount: 238.00 }
  ],
  aggregated: {
    viewed_restaurant_ids: ['r_001', 'r_015', 'r_042'],
    search_keywords: ['火锅', '辣', '聚餐'],
    favorite_hours: [18, 19, 20],
    total_orders: 3,
    total_spend: 586.50
  }
});

print('[mongodb-init.js] Sample user behavior snapshot inserted.');

// =============================================================================
// 3. Verification
// =============================================================================

print('');
print('======================================================================');
print(' MongoDB Initialization Complete');
print('======================================================================');
print('');

// List collections
print('Collections in crowd_packet database:');
db.getCollectionNames().forEach(function(collName) {
  print('  - ' + collName + ' (' + db[collName].countDocuments() + ' documents)');
});

// List indexes
print('');
print('Indexes on ad_creatives:');
db.ad_creatives.getIndexes().forEach(function(idx) {
  print('  - ' + idx.name + ': ' + JSON.stringify(idx.key));
});

print('');
print('Indexes on user_behavior_snapshots:');
db.user_behavior_snapshots.getIndexes().forEach(function(idx) {
  print('  - ' + idx.name + ': ' + JSON.stringify(idx.key) + (idx.expireAfterSeconds ? ' (TTL: ' + idx.expireAfterSeconds + 's)' : ''));
});

print('');
print('[mongodb-init.js] Done.');
