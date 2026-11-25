/**
 * @fileoverview Ad impressions and clicks.
 *
 * Impressions come from the page views a journey actually produced (a home-page
 * view exposes banner inventory), and a click row exists only where the session
 * really clicked a banner — so `ad_clicks.impression_id` always resolves to an
 * impression from the same session, which is what makes the funnel analysable.
 */

import { randInt } from './rng.js';
import { clickId, impressionId } from './ids.js';
import { AD_PLACEMENTS } from './catalog.js';

/** Placements a page view can expose. */
const PLACEMENT_FOR_PAGE = {
  home: ['home_banner', 'home_recommend'],
  search: ['search_top'],
  order_success: ['order_success'],
};

/**
 * Ad slots a page view exposes.
 *
 * A home view carries one banner plus a sponsored feed, so it yields several
 * impressions per view; a search page carries one top slot. This is what puts the
 * click-through rate in the low single digits — one impression per view made every
 * banner tap worth 6-7%.
 */
const SLOTS_PER_PAGE = {
  home: [3, 5],
  search: [2, 2],
  order_success: [1, 1],
};

/**
 * Which campaigns are live on a given day.
 *
 * @param {object[]} campaigns - All campaigns.
 * @param {number} dayIdx - Day index within the dataset.
 * @returns {object[]} Campaigns whose window covers the day.
 */
export function campaignsOnDay(campaigns, dayIdx) {
  const out = [];
  for (const c of campaigns) {
    if (dayIdx >= c.start_day_offset && dayIdx < c.end_day_offset) out.push(c);
  }
  return out;
}

/**
 * Classify a page view into an ad-bearing page type.
 *
 * @param {object} e - Track event.
 * @returns {string|null} `home` | `search` | `order_success` | null.
 */
function pageTypeOf(e) {
  if (e.event_type !== 'page_view') return null;
  const url = e.page_url || '';
  if (url === '/') return 'home';
  if (url.startsWith('/search')) return 'search';
  if (url === '/order' || url.startsWith('/order/')) return 'order_success';
  return null;
}

const jitterSec = (rng) => randInt(1, 25, rng) * 1000;

/**
 * Build the ad rows for one journey.
 *
 * @param {object} params - Parameters.
 * @param {object[]} params.events - The journey's events.
 * @param {object[]} params.activeCampaigns - Campaigns live on this day.
 * @param {function(): number} params.rng - Random source.
 * @param {number} params.userIndex - User index.
 * @param {number} params.dayIdx - Day index.
 * @param {number} params.seqStart - First sequence number to use for ids.
 * @param {string} params.userId - Published user id ('' when anonymous).
 * @param {string} params.deviceId - Device id.
 * @param {string} params.sessionId - Session id.
 * @param {string} params.city - Canonical city.
 * @param {string} params.district - District.
 * @param {string} params.deviceType - Device type.
 * @returns {{impressions: object[], clicks: object[], nextSeq: number}} Ad rows.
 */
export function buildAdRows(params) {
  const { events, activeCampaigns, rng, userIndex, dayIdx, seqStart, userId, deviceId, sessionId, city, district, deviceType } = params;
  const impressions = [];
  const clicks = [];
  if (activeCampaigns.length === 0) return { impressions, clicks, nextSeq: seqStart };

  const byPlacement = new Map();
  for (const c of activeCampaigns) {
    if (!byPlacement.has(c.placement)) byPlacement.set(c.placement, []);
    byPlacement.get(c.placement).push(c);
  }

  const pickCampaign = (placement) => {
    // Prefer a campaign that actually bought this slot; otherwise any live campaign
    // fills it (a page always has something to show).
    const pool = byPlacement.get(placement);
    if (pool && pool.length > 0) return pool[Math.floor(rng() * pool.length)];
    return activeCampaigns[Math.floor(rng() * activeCampaigns.length)];
  };

  let seq = seqStart;
  // Impressions are indexed by the *page slot* they appeared in, which is also what
  // a later click on that page looks up — see below.
  const byPage = new Map();

  for (const e of events) {
    const pageType = pageTypeOf(e);
    if (!pageType) continue;

    const placements = PLACEMENT_FOR_PAGE[pageType];
    const [minSlots, maxSlots] = SLOTS_PER_PAGE[pageType];
    const count = maxSlots > minSlots ? randInt(minSlots, maxSlots, rng) : minSlots;
    const baseMs = Date.parse(`${e.event_time}Z`);

    for (let i = 0; i < count; i++) {
      const placement = placements[Math.floor(rng() * placements.length)];
      const campaign = pickCampaign(placement);
      seq++;
      const row = {
        impression_id: impressionId(userIndex, dayIdx, seq),
        ad_id: campaign.ad_id,
        campaign_id: campaign.campaign_id,
        advertiser_id: campaign.advertiser_id,
        user_id: userId,
        device_id: deviceId,
        session_id: sessionId,
        placement,
        city,
        district,
        device_type: deviceType,
        impression_time: new Date(baseMs + i * 1000 + jitterSec(rng)),
      };
      impressions.push(row);
      if (!byPage.has(placement)) byPage.set(placement, []);
      byPage.get(placement).push(row);
    }
  }

  // A banner click is only plausible if the ad was on screen in this session.
  for (const e of events) {
    if (e.event_type !== 'click' || e.element_id !== 'banner-ad') continue;
    const pool = byPage.get('home_banner') || byPage.get('home_recommend');
    if (!pool || pool.length === 0) continue; // no impression inventory → no click row
    const imp = pool[Math.floor(rng() * pool.length)];
    let props = {};
    try { props = JSON.parse(e.extra_data || '{}'); } catch { props = {}; }
    seq++;
    clicks.push({
      click_id: clickId(userIndex, dayIdx, seq, 0),
      impression_id: imp.impression_id,
      ad_id: imp.ad_id,
      campaign_id: imp.campaign_id,
      advertiser_id: imp.advertiser_id,
      user_id: userId,
      device_id: deviceId,
      session_id: sessionId,
      placement: imp.placement,
      city,
      district,
      device_type: deviceType,
      click_time: new Date(Date.parse(`${e.event_time}Z`)),
      click_x: props.click_x ?? '',
      click_y: props.click_y ?? '',
      viewport_width: props.viewport_width ?? '',
      viewport_height: props.viewport_height ?? '',
      cost: (activeCampaigns.find((c) => c.campaign_id === imp.campaign_id) || {}).cpc ?? 0,
    });
  }

  return { impressions, clicks, nextSeq: seq };
}

/** Placement catalogue, re-exported for the docs generator. */
export { AD_PLACEMENTS };
