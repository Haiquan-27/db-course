"""Generate food photography prompts from seed YAML data."""

import random
from pathlib import Path

import yaml


# Style modifiers for photorealistic food photography
STYLE_PREFIXES = [
    "Professional food photography of",
    "Appetizing close-up of",
    "Beautifully plated",
    "Gourmet presentation of",
    "Restaurant-quality dish of",
]

STYLE_SUFFIXES = [
    ", warm ambient lighting, shallow depth of field, on white ceramic plate, dark wood table, 8k, photorealistic, high detail",
    ", soft natural light, bokeh background, elegant plating, rustic table setting, professional food photography",
    ", top-down overhead shot, clean white background, studio lighting, sharp focus, food magazine quality",
    ", 45-degree angle, warm tones, garnish detail, marble surface, shallow DOF, ultra realistic",
    ", close-up macro, steam rising, rich colors, dark moody background, professional lighting, 8k",
]

CUISINE_EN = {
    "川菜": "Sichuan cuisine",
    "粤菜": "Cantonese cuisine",
    "湘菜": "Hunan cuisine",
    "火锅": "Hot pot",
    "日料": "Japanese cuisine",
    "韩餐": "Korean cuisine",
    "烧烤": "BBQ and grilled meats",
    "西北菜": "Northwestern Chinese cuisine",
    "快餐": "Fast casual Chinese",
    "上海菜": "Shanghai cuisine",
    "饮品": "Beverages and drinks",
}

TAG_EN = {
    "招牌": "signature",
    "辣": "spicy",
    "经典": "classic",
    "鲜": "fresh",
    "嫩": "tender",
    "蒜香": "garlic",
    "红油": "chili oil",
    "麻": "numbing",
    "甜": "sweet",
    "酸": "sour",
    "咸": "savory",
    "香": "aromatic",
    "冷吃": "cold served",
    "热吃": "hot served",
    "汤": "soup",
    "面": "noodles",
    "饭": "rice",
    "素": "vegetarian",
    "海鲜": "seafood",
    "牛肉": "beef",
    "鸡肉": "chicken",
    "猪肉": "pork",
    "羊肉": "lamb",
}


def translate_dish_name(name: str) -> str:
    """Provide a basic English description for common Chinese dish names.
    For a production system, use an LLM or proper translation API."""
    return name


def generate_dish_prompt(dish: dict, cuisine: str = "") -> str:
    """Generate a food photography prompt from a dish entry."""
    name = dish.get("name", "delicious dish")
    desc = dish.get("description", "")
    tags = dish.get("tags", [])
    if isinstance(tags, str):
        tags = [t.strip() for t in tags.split(",") if t.strip()]

    cuisine_en = CUISINE_EN.get(cuisine, "Chinese")

    tag_descriptors = []
    for t in tags[:3]:
        en = TAG_EN.get(t, t)
        tag_descriptors.append(en)

    style_prefix = random.choice(STYLE_PREFIXES)
    style_suffix = random.choice(STYLE_SUFFIXES)

    parts = [f"{style_prefix} {name}"]
    if desc:
        parts.append(f", {desc}")
    if tag_descriptors:
        parts.append(f", {', '.join(tag_descriptors)}")
    parts.append(f", {cuisine_en} style")
    parts.append(style_suffix)

    return "".join(parts)


def load_dish_seeds(seed_dir: str | Path) -> list[dict]:
    """Load all dish YAML files from the seed directory."""
    seed_dir = Path(seed_dir)
    dishes = []
    for yml_file in sorted(seed_dir.glob("*.yml")):
        with open(yml_file, encoding="utf-8") as f:
            data = yaml.safe_load(f)
        cuisine = data.get("cuisine", "")
        for dish in data.get("dishes", []):
            dish["_cuisine"] = cuisine
            dish["_source_file"] = yml_file.name
            dishes.append(dish)
    return dishes


def generate_all_prompts(seed_dir: str | Path) -> list[dict]:
    """Generate prompts for all dishes in the seed data."""
    dishes = load_dish_seeds(seed_dir)
    results = []
    for dish in dishes:
        prompt = generate_dish_prompt(dish, dish.get("_cuisine", ""))
        results.append({
            "name": dish["name"],
            "cuisine": dish.get("_cuisine", ""),
            "source_file": dish.get("_source_file", ""),
            "category": dish.get("category", ""),
            "prompt": prompt,
            "tags": dish.get("tags", ""),
            "image_url": dish.get("image_url", ""),
        })
    return results
