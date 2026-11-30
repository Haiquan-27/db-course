# Online Food-Delivery User Behavior Dataset (`dining-user-behavior` v1)

A large-scale event-level dataset for online food-delivery research: user activity,
orders and their line items, reviews, advertising exposure and clicks, plus a restaurant
and menu catalogue.

> This page describes the dataset **as published**. The platform's ETL layer backfills
> anonymous `user_id` and derives `login` / `order` events on top of it — that is platform
> behaviour, not part of the dataset. See the [数据流全景](../architecture/data-flow.md) (DWD section).

## At a glance

| | |
|---|---|
| Users | 1,000,000 |
| Restaurants | 20,945 |
| Menu items | 418,975 |
| Orders | 59,408,526 |
| Order lines | 148,523,988 |
| Reviews | 16,987,444 |
| Ad impressions | 1,161,395,367 |
| Ad clicks | 31,918,629 |
| Events | 1,692,021,160 |
| Period | 2025-11-26 … 2026-11-25 (365 days) |
| Compression | gzip (one file per table, or one per shard) |

## Files

| Path | Rows | Description |
|---|---:|---|
| `users/users-part-NN.csv.gz` | 1,000,000 | One row per user account. |
| `restaurants/restaurants-part-NN.csv.gz` | 20,945 | One row per restaurant. |
| `menu_items/menu_items-part-NN.csv.gz` | 418,975 | One row per menu item. |
| `orders/orders-part-NN.csv.gz` | 59,408,526 | One row per order. |
| `order_items/order_items-part-NN.csv.gz` | 148,523,988 | One row per order line. |
| `reviews/reviews-part-NN.csv.gz` | 16,987,444 | One row per review. |
| `ad_impressions/ad_impressions-part-NN.csv.gz` | 1,161,395,367 | One row per ad impression. |
| `ad_clicks/ad_clicks-part-NN.csv.gz` | 31,918,629 | One row per ad click. |
| `events/dt=YYYY-MM-DD/part-NN.csv.gz` | 1,692,021,160 | One row per tracked event, partitioned by `event_date`. |
| `splits/train.txt`, `splits/test.txt` | — | One `YYYY-MM-DD` per line. Split by time, never at random. |
| `sample/*_head1000.csv` | 1,000 | Uncompressed first rows of each table, for a quick look. |
| `manifest.json` | — | Row counts, sizes and sha256 of every file (over uncompressed bytes). |

Tables with more than one shard are named `<table>-part-NN.csv.gz`; concatenating the
shards in part order reproduces the table. Event files are partitioned by day, so a
range scan only touches the days it needs.

## Parquet form

Every table above also exists as zstd Parquet under `parquet/`, and that is the copy
published to Kaggle — the paths in the quick start below are the CSV ones, so on Kaggle
read `parquet/<table>` instead. `parquet/events` is Hive-partitioned by `event_date`,
one directory per day, the same days as the CSV `dt=` partitions, and it prunes on them
the same way. `parquet.sql` (shipped alongside) rebuilds the whole Parquet form from the
CSVs: `spark-sql -f parquet.sql`.

## Quick start

```python
import pandas as pd

users = pd.concat([
    pd.read_csv(f"users/users-part-{part:02d}.csv.gz", dtype={"user_id": "string", "phone": "string"})
    for part in range(64)
], ignore_index=True)

train_days = set(open("splits/train.txt").read().split())
events = pd.concat([
    pd.read_csv(f"events/dt={dt}/part-{part:02d}.csv.gz")
    for dt in sorted(train_days) for part in range(64)
], ignore_index=True)
```

> `user_id`, `phone` and every `*_id` are opaque strings — read them with an explicit
> string dtype, otherwise pandas will turn `u_00000000002A`-style values into lossy numbers.

```python
# Parquet form — same tables, no shard/part bookkeeping
users = pd.read_parquet("parquet/users")
events = pd.read_parquet("parquet/events")  # every day; pass filters=[...] to prune
```

## Splits

| Split | Days | Window |
|---|---:|---|
| train | 304 | 2025-11-26 … 2026-09-25 |
| test | 61 | 2026-09-26 … 2026-11-25 |

Splits are contiguous in time. A user may appear in both train and test — the split is
temporal, not user-based, which is what makes next-order prediction a meaningful task.

## Schema

Column-level documentation is in [`DATA_DICTIONARY.md`](DATA_DICTIONARY.md); the mapping to
the platform's internal storage schema is in [`COLUMN_MAPPING.md`](COLUMN_MAPPING.md).

All timestamps are **UTC**, formatted `YYYY-MM-DD HH:MM:SS`.

## Known data quality issues

These are present on purpose — cleaning them up is part of working with the data.

- 0.3% of events are re-reported: the same `event_id` appears twice.
- 2% of city values use an alias or a different case (`北京市`, `Shanghai`, `SHENZHEN`).
- 8% of users have no `birth_year`; 3% of restaurants have no `avg_rating`.
- 60% of sessions carry no UTM parameters; 60% of reviews have no merchant reply; 80% of orders have no remark.
- ~15% of sessions are anonymous: `user_id` is empty while `device_id` is present.
- Refunded orders have a **negative** `actual_amount` (the refunded amount).
- Cancelled orders have `cancel_time` but no `pay_time`; refunded orders have `refund_time`.
- Several events can share a timestamp: times are recorded at second granularity.

## License

CC-BY-4.0. You are free to share and adapt the material with attribution.

## Citation

```
Online Food-Delivery User Behavior Dataset (dining-user-behavior), v1. 2026.
```

## Provenance

| | |
|---|---|
| Dataset | `dining-user-behavior` v1 |
| Generator version | `1.0.0` |
| Seed | `42` |
| Profile | `standard` |
| Built | 2026-11-26T07:37:07.059Z |
| Rebuild | `node generate-dataset.js generate --profile standard --seed 42 --start-dt 2025-11-26 --dirty realistic --part-count 64` |

The dataset is a deterministic function of the seed: regenerating with the same seed,
profile and shard layout reproduces every file byte for byte, and `manifest.json` records
the sha256 of each file so the claim can be checked.
