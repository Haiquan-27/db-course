#!/usr/bin/env node

/**
 * generate-placeholder-images.js
 *
 * Generates SVG placeholder images for dishes, restaurants, and ads.
 * Run from the project root: node scripts/generate-placeholder-images.js
 *
 * Output directories:
 *   public/img/dish/        — 12+ SVGs per cuisine (300x200)
 *   public/img/restaurant/  — 30 SVGs (300x200)
 *   public/img/ad/          — 10 SVGs (600x200)
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const PUBLIC_DIR = path.resolve(__dirname, '..', 'public');

// ─────────────────────────────────────────────────────────────────────────────
// Cuisine definitions
// ─────────────────────────────────────────────────────────────────────────────

const CUISINES = [
  {
    id: 'hotpot',
    label: '火锅',
    emojis: ['🫕', '🔥', '🍲', '🥘', '🌶️', '🥩', '🦐', '🥟', '🍜', '🥬', '🧄', '🥢', '🦀'],
    gradient: ['#c0392b', '#e67e22'],
    textColor: '#ffffff',
    shadow: 'rgba(0,0,0,0.2)',
  },
  {
    id: 'sichuan',
    label: '川菜',
    emojis: ['🌶️', '🥟', '🍜', '🔥', '🥘', '🦐', '🥩', '🥬', '🧄', '🥢', '🍗', '🥟', '🍚'],
    gradient: ['#6b0000', '#c0392b'],
    textColor: '#ffffff',
    shadow: 'rgba(0,0,0,0.25)',
  },
  {
    id: 'cantonese',
    label: '粤菜',
    emojis: ['🥟', '🦐', '🥘', '🍵', '🍤', '🥬', '🦀', '🐟', '🥠', '🍚', '🥢', '🍲', '🍰'],
    gradient: ['#b8860b', '#f0c040'],
    textColor: '#2c3e50',
    shadow: 'rgba(0,0,0,0.1)',
  },
  {
    id: 'japanese',
    label: '日料',
    emojis: ['🍣', '🍱', '🍜', '🍙', '🍵', '🥟', '🦐', '🐟', '🍤', '🥢', '🍶', '🍡', '🍥'],
    gradient: ['#e08e9b', '#f5c6d0'],
    textColor: '#2c3e50',
    shadow: 'rgba(0,0,0,0.08)',
  },
  {
    id: 'western',
    label: '西餐',
    emojis: ['🥩', '🍝', '🥗', '🍕', '🥖', '🧀', '🍷', '🥐', '🍰', '🥓', '🍳', '🍮', '🥂'],
    gradient: ['#6b4918', '#b8860b'],
    textColor: '#ffffff',
    shadow: 'rgba(0,0,0,0.2)',
  },
  {
    id: 'bbq',
    label: '烧烤',
    emojis: ['🍖', '🍗', '🥩', '🔥', '🍢', '🍡', '🌽', '🥓', '🍺', '🦐', '🍄', '🧅', '🥘'],
    gradient: ['#b84500', '#e67e00'],
    textColor: '#ffffff',
    shadow: 'rgba(0,0,0,0.2)',
  },
  {
    id: 'fastfood',
    label: '快餐',
    emojis: ['🍔', '🍟', '🌭', '🍕', '🥪', '🍗', '🥤', '🍦', '🧇', '🥟', '🍜', '🥙', '🌮'],
    gradient: ['#d4a017', '#f1c40f'],
    textColor: '#2c3e50',
    shadow: 'rgba(0,0,0,0.1)',
  },
  {
    id: 'drinks',
    label: '饮品',
    emojis: ['🥤', '🧋', '☕', '🍵', '🧃', '🥛', '🍺', '🍷', '🥂', '🍹', '🧉', '🫖', '🍸'],
    gradient: ['#0e7c6b', '#2980b9'],
    textColor: '#ffffff',
    shadow: 'rgba(0,0,0,0.15)',
  },
];

// ─────────────────────────────────────────────────────────────────────────────
// SVG template helpers
// ─────────────────────────────────────────────────────────────────────────────

function escapeXml(s) {
  return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

function dishSvgVariants(cuisine, count) {
  const files = [];
  for (let i = 1; i <= count; i++) {
    const label = cuisine.label;
    const emoji = cuisine.emojis[(i - 1) % cuisine.emojis.length];
    const g1 = cuisine.gradient[0];
    const g2 = cuisine.gradient[1];
    const tc = cuisine.textColor;
    const sh = cuisine.shadow;
    const num = String(i).padStart(2, '0');

    const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 200" width="300" height="200">
  <defs>
    <linearGradient id="bg-${cuisine.id}-${num}" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="${g1}" />
      <stop offset="100%" stop-color="${g2}" />
    </linearGradient>
    <filter id="shadow-${num}">
      <feDropShadow dx="0" dy="2" stdDeviation="3" flood-color="${sh}" />
    </filter>
  </defs>
  <rect width="300" height="200" rx="12" fill="url(#bg-${cuisine.id}-${num})" />
  <circle cx="150" cy="100" r="60" fill="rgba(255,255,255,0.12)" />
  <text x="150" y="110" text-anchor="middle" dominant-baseline="central" font-size="52" filter="url(#shadow-${num})">${escapeXml(emoji)}</text>
  <rect x="60" y="155" width="180" height="28" rx="14" fill="rgba(0,0,0,0.15)" />
  <text x="150" y="174" text-anchor="middle" font-size="13" font-weight="600" fill="${tc}" font-family="Arial, sans-serif">${label} · ${num}</text>
</svg>`;
    files.push({ name: `${cuisine.id}-${num}.svg`, content: svg });
  }
  return files;
}

function restaurantSvg(index, total) {
  const colors = [
    ['#c0392b', '#e74c3c'],
    ['#2980b9', '#3498db'],
    ['#27ae60', '#2ecc71'],
    ['#8e44ad', '#9b59b6'],
    ['#d35400', '#e67e22'],
    ['#16a085', '#1abc9c'],
    ['#2c3e50', '#34495e'],
    ['#7f8c8d', '#95a5a6'],
    ['#f39c12', '#f1c40f'],
    ['#c0392b', '#e74c3c'],
    ['#2980b9', '#3498db'],
    ['#27ae60', '#2ecc71'],
    ['#8e44ad', '#9b59b6'],
    ['#d35400', '#e67e22'],
    ['#16a085', '#1abc9c'],
    ['#2c3e50', '#34495e'],
    ['#7f8c8d', '#95a5a6'],
    ['#f39c12', '#f1c40f'],
    ['#c0392b', '#e74c3c'],
    ['#2980b9', '#3498db'],
    ['#27ae60', '#2ecc71'],
    ['#8e44ad', '#9b59b6'],
    ['#d35400', '#e67e22'],
    ['#16a085', '#1abc9c'],
    ['#2c3e50', '#34495e'],
    ['#7f8c8d', '#95a5a6'],
    ['#f39c12', '#f1c40f'],
    ['#c0392b', '#e74c3c'],
    ['#2980b9', '#3498db'],
    ['#27ae60', '#2ecc71'],
  ];

  const c = colors[index % colors.length];
  const num = String(index).padStart(2, '0');
  const storeEmojis = ['🏪', '🏬', '🏠', '🍽️', '🥢', '🍴', '🏘️', '🍜'];
  const emoji = storeEmojis[index % storeEmojis.length];

  const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 200" width="300" height="200">
  <defs>
    <linearGradient id="rbg-${num}" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="${c[0]}" />
      <stop offset="100%" stop-color="${c[1]}" />
    </linearGradient>
  </defs>
  <rect width="300" height="200" rx="12" fill="url(#rbg-${num})" />
  <rect x="80" y="40" width="140" height="100" rx="4" fill="rgba(255,255,255,0.15)" />
  <rect x="100" y="55" width="100" height="8" rx="2" fill="rgba(255,255,255,0.2)" />
  <rect x="100" y="70" width="80" height="8" rx="2" fill="rgba(255,255,255,0.2)" />
  <rect x="100" y="85" width="90" height="8" rx="2" fill="rgba(255,255,255,0.2)" />
  <rect x="120" y="105" width="60" height="35" rx="2" fill="rgba(0,0,0,0.15)" />
  <circle cx="145" cy="120" r="6" fill="rgba(255,255,255,0.3)" />
  <text x="150" y="175" text-anchor="middle" font-size="14" font-weight="600" fill="#ffffff" font-family="Arial, sans-serif">餐厅 · ${num}</text>
</svg>`;

  return { name: `restaurant-${num}.svg`, content: svg };
}

function adSvg(index) {
  const campaigns = [
    { color1: '#e74c3c', color2: '#f39c12', emoji: '🎉', text: '限时特惠', desc: '全场满减 限时抢购' },
    { color1: '#3498db', color2: '#2ecc71', emoji: '🔥', text: '新品上市', desc: '尝鲜特价 不容错过' },
    { color1: '#9b59b6', color2: '#e74c3c', emoji: '⭐', text: '会员专享', desc: '积分翻倍 好礼相送' },
    { color1: '#2c3e50', color2: '#16a085', emoji: '💥', text: '爆款推荐', desc: '人气TOP 限时折扣' },
    { color1: '#e67e22', color2: '#c0392b', emoji: '🍽️', text: '美食节', desc: '百家好店 齐聚一堂' },
    { color1: '#1abc9c', color2: '#3498db', emoji: '🎊', text: '新店开业', desc: '全场五折 欢迎光临' },
    { color1: '#f39c12', color2: '#e74c3c', emoji: '💰', text: '红包雨', desc: '百万红包 先到先得' },
    { color1: '#8e44ad', color2: '#c0392b', emoji: '🎁', text: '惊喜盲盒', desc: '下单抽奖 百分百中' },
    { color1: '#d35400', color2: '#f1c40f', emoji: '🏆', text: '品质甄选', desc: '匠心美食 安心之选' },
    { color1: '#2980b9', color2: '#8e44ad', emoji: '🌟', text: '夏日盛宴', desc: '清凉一夏 美食相伴' },
  ];

  const cam = campaigns[index % campaigns.length];
  const num = String(index).padStart(2, '0');

  const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 600 200" width="600" height="200">
  <defs>
    <linearGradient id="abg-${num}" x1="0%" y1="0%" x2="100%" y2="0%">
      <stop offset="0%" stop-color="${cam.color1}" />
      <stop offset="50%" stop-color="${cam.color2}" />
      <stop offset="100%" stop-color="${cam.color1}" />
    </linearGradient>
    <pattern id="dots-${num}" x="0" y="0" width="20" height="20" patternUnits="userSpaceOnUse">
      <circle cx="10" cy="10" r="1.5" fill="rgba(255,255,255,0.08)" />
    </pattern>
  </defs>
  <rect width="600" height="200" rx="12" fill="url(#abg-${num})" />
  <rect width="600" height="200" rx="12" fill="url(#dots-${num})" />
  <text x="80" y="105" text-anchor="middle" dominant-baseline="central" font-size="56" filter="drop-shadow(0 2px 4px rgba(0,0,0,0.2))">${escapeXml(cam.emoji)}</text>
  <text x="200" y="85" font-size="28" font-weight="800" fill="#ffffff" font-family="Arial, sans-serif">${escapeXml(cam.text)}</text>
  <text x="200" y="120" font-size="16" fill="rgba(255,255,255,0.85)" font-family="Arial, sans-serif">${escapeXml(cam.desc)}</text>
  <rect x="420" y="75" width="120" height="40" rx="20" fill="rgba(255,255,255,0.2)" stroke="rgba(255,255,255,0.4)" stroke-width="1" />
  <text x="480" y="100" text-anchor="middle" font-size="14" font-weight="700" fill="#ffffff" font-family="Arial, sans-serif">立即查看</text>
</svg>`;

  return { name: `ad-${num}.svg`, content: svg };
}

function defaultSvg(type) {
  switch (type) {
    case 'dish':
      return {
        name: 'default.svg',
        content: `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 200" width="300" height="200">
  <defs>
    <linearGradient id="dbg" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="#bdc3c7" />
      <stop offset="100%" stop-color="#95a5a6" />
    </linearGradient>
  </defs>
  <rect width="300" height="200" rx="12" fill="url(#dbg)" />
  <circle cx="150" cy="95" r="45" fill="rgba(255,255,255,0.15)" />
  <text x="150" y="100" text-anchor="middle" dominant-baseline="central" font-size="40">🍽️</text>
  <text x="150" y="165" text-anchor="middle" font-size="13" font-weight="600" fill="#555" font-family="Arial, sans-serif">暂无图片</text>
</svg>`,
      };
    case 'restaurant':
      return {
        name: 'default.svg',
        content: `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 200" width="300" height="200">
  <defs>
    <linearGradient id="rbg" x1="0%" y1="0%" x2="100%" y2="100%">
      <stop offset="0%" stop-color="#bdc3c7" />
      <stop offset="100%" stop-color="#7f8c8d" />
    </linearGradient>
  </defs>
  <rect width="300" height="200" rx="12" fill="url(#rbg)" />
  <rect x="100" y="50" width="100" height="80" rx="4" fill="rgba(255,255,255,0.15)" />
  <rect x="115" y="62" width="70" height="6" rx="2" fill="rgba(255,255,255,0.2)" />
  <rect x="115" y="74" width="55" height="6" rx="2" fill="rgba(255,255,255,0.2)" />
  <rect x="115" y="86" width="65" height="6" rx="2" fill="rgba(255,255,255,0.2)" />
  <rect x="130" y="100" width="40" height="28" rx="2" fill="rgba(0,0,0,0.1)" />
  <text x="150" y="165" text-anchor="middle" font-size="13" font-weight="600" fill="#555" font-family="Arial, sans-serif">暂无图片</text>
</svg>`,
      };
    case 'ad':
      return {
        name: 'default.svg',
        content: `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 600 200" width="600" height="200">
  <defs>
    <linearGradient id="adbg" x1="0%" y1="0%" x2="100%" y2="0%">
      <stop offset="0%" stop-color="#bdc3c7" />
      <stop offset="100%" stop-color="#95a5a6" />
    </linearGradient>
  </defs>
  <rect width="600" height="200" rx="12" fill="url(#adbg)" />
  <text x="300" y="100" text-anchor="middle" dominant-baseline="central" font-size="48">📢</text>
  <text x="300" y="155" text-anchor="middle" font-size="14" font-weight="600" fill="#555" font-family="Arial, sans-serif">广告位 · 暂无内容</text>
</svg>`,
      };
    default:
      throw new Error(`Unknown default type: ${type}`);
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Main
// ─────────────────────────────────────────────────────────────────────────────

function ensureDir(dir) {
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }
}

function main() {
  const rootDir = path.resolve(PUBLIC_DIR, 'img');
  const dishDir = path.join(rootDir, 'dish');
  const restaurantDir = path.join(rootDir, 'restaurant');
  const adDir = path.join(rootDir, 'ad');

  ensureDir(rootDir);
  ensureDir(dishDir);
  ensureDir(restaurantDir);
  ensureDir(adDir);

  console.log('Generating SVG placeholder images...\n');

  // ── Dishes: 12+ per cuisine ──
  const DISH_VARIANTS = 12; // 12 per cuisine = 96 total
  let count = 0;
  for (const cuisine of CUISINES) {
    const variants = dishSvgVariants(cuisine, DISH_VARIANTS);
    for (const { name, content } of variants) {
      fs.writeFileSync(path.join(dishDir, name), content, 'utf-8');
      count++;
    }
    console.log(`  dish/: ${count} files (${cuisine.label})`);
  }

  // ── Restaurants: 30 ──
  const RESTAURANT_COUNT = 30;
  for (let i = 0; i < RESTAURANT_COUNT; i++) {
    const svg = restaurantSvg(i, RESTAURANT_COUNT);
    fs.writeFileSync(path.join(restaurantDir, svg.name), svg.content, 'utf-8');
  }
  console.log(`  restaurant/: ${RESTAURANT_COUNT} files`);

  // ── Ads: 10 ──
  const AD_COUNT = 10;
  for (let i = 0; i < AD_COUNT; i++) {
    const svg = adSvg(i);
    fs.writeFileSync(path.join(adDir, svg.name), svg.content, 'utf-8');
  }
  console.log(`  ad/: ${AD_COUNT} files`);

  // ── Default fallback SVGs ──
  const defaults = [
    { type: 'dish', dir: dishDir },
    { type: 'restaurant', dir: restaurantDir },
    { type: 'ad', dir: adDir },
  ];
  for (const { type, dir } of defaults) {
    const svg = defaultSvg(type);
    fs.writeFileSync(path.join(dir, svg.name), svg.content, 'utf-8');
  }
  console.log('  defaults: dish, restaurant, ad');

  console.log(`\n  Done. Generated ${count + RESTAURANT_COUNT + AD_COUNT + defaults.length} SVG files total.`);
}

main();
