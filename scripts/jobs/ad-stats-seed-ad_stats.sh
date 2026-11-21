#!/bin/bash
# Seed demo delivery metrics so the "广告投放实时效果" dashboard is non-empty.
#
# The pipeline injects campaigns/advertisers but no ad impressions, and the
# ad-creative stats in MongoDB are not visible to the MySQL-backed dashboard
# query. This step fills MySQL t_ad_creative.stats / t_ad_stats once per ad,
# with deterministic numbers derived from the campaign id (idempotent: rows
# that already exist are left untouched).
set -euo pipefail
# shellcheck disable=SC1091
source ./.env

mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_crowd <<'SQL'
INSERT IGNORE INTO t_ad_creative
  (ad_id, advertiser_id, campaign_id, title, content, targeting, stats, status, create_time, update_time)
SELECT
  s.ad_id, s.advertiser_id, s.campaign_id, s.title, '{}', '{}',
  JSON_OBJECT(
    'impressions', s.impressions,
    'clicks', s.clicks,
    'orders', s.orders,
    'spend', s.spend,
    'ctr', s.ctr
  ),
  'active', NOW(), NOW()
FROM (
  SELECT
    t.*,
    ROUND(t.clicks * 0.032) AS orders,
    ROUND(t.clicks * 2.5, 2) AS spend,
    ROUND(t.clicks / t.impressions * 100, 2) AS ctr
  FROM (
    SELECT
      c.ad_id, c.advertiser_id, c.campaign_id, c.title,
      (100000 + CRC32(c.campaign_id) % 900000) AS impressions,
      ROUND((100000 + CRC32(c.campaign_id) % 900000) *
            (0.010 + (CRC32(c.campaign_id) % 90) / 10000.0)) AS clicks
    FROM t_ad_campaign c
  ) t
) s;

INSERT IGNORE INTO t_ad_stats (ad_id, impressions, clicks, spend)
SELECT
  ad_id,
  CAST(JSON_UNQUOTE(JSON_EXTRACT(stats, '$.impressions')) AS UNSIGNED),
  CAST(JSON_UNQUOTE(JSON_EXTRACT(stats, '$.clicks')) AS UNSIGNED),
  CAST(JSON_UNQUOTE(JSON_EXTRACT(stats, '$.spend')) AS DECIMAL(14,2))
FROM t_ad_creative
WHERE stats IS NOT NULL;
SQL

echo "Ad stats seeding complete"
