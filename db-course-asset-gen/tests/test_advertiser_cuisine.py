"""Tests for advertiser_id -> cuisine mapping (positional chains.yml convention)."""
from advertiser_cuisine import build_map, cuisine_for

# Mirrors the real chains.yml structure: a top-level `chains:` list, each brand
# has `brand` + `cuisine` (NO advertiser_id). Brand i -> adv_{i+1:08d}.
SAMPLE_YML = """\
chains:
  - brand: "海底捞"
    cuisine: "火锅"
  - brand: "太二酸菜鱼"
    cuisine: "川菜"
  - brand: "点都德"
    cuisine: "粤菜"
"""


def test_positional_mapping(tmp_path):
    p = tmp_path / "chains.yml"
    p.write_text(SAMPLE_YML, encoding="utf-8")
    m = build_map(str(p))
    # brand 0 -> adv_00000001, brand 1 -> adv_00000002, etc.
    assert cuisine_for(m, "adv_00000001") == "火锅"
    assert cuisine_for(m, "adv_00000002") == "川菜"
    assert cuisine_for(m, "adv_00000003") == "粤菜"
    assert len(m) == 3


def test_unknown_advertiser(tmp_path):
    p = tmp_path / "chains.yml"
    p.write_text(SAMPLE_YML, encoding="utf-8")
    m = build_map(str(p))
    assert cuisine_for(m, "adv_99999999") is None


def test_explicit_advertiser_id_used(tmp_path):
    """If a brand has an explicit advertiser_id, it wins over positional."""
    yml = """\
chains:
  - brand: "X"
    cuisine: "川菜"
    advertiser_id: "adv_custom_01"
"""
    p = tmp_path / "chains.yml"
    p.write_text(yml, encoding="utf-8")
    m = build_map(str(p))
    assert cuisine_for(m, "adv_custom_01") == "川菜"
