"""Map advertiser_id -> cuisine for video material selection.

The seed chains.yml enumerates 35 brands positionally (no advertiser_id field).
Brand at index i (0-based) maps to advertiser_id adv_{i+1:08d}, matching the
ad_creatives.jsonl convention (adv_00000001..adv_00000035).
"""
import yaml


def build_map(chains_yml_path):
    """Build {advertiser_id: cuisine} from chains.yml.

    Brands are listed under the `chains:` key, in file order; brand i (0-based)
    -> adv_{i+1:08d}. If a brand carries an explicit `advertiser_id` field, that
    value is used instead (forward-compatible).
    """
    with open(chains_yml_path, encoding="utf-8") as f:
        data = yaml.safe_load(f)
    m = {}
    brands = data if isinstance(data, list) else (data.get("chains") or data.get("brands") or [])
    has_aid = any(b.get("advertiser_id") for b in brands)
    for i, b in enumerate(brands):
        cuisine = b.get("cuisine")
        if not cuisine:
            continue
        aid = b.get("advertiser_id") if has_aid else f"adv_{i + 1:08d}"
        m[aid] = cuisine
    return m


def cuisine_for(mapping, advertiser_id):
    return mapping.get(advertiser_id)
