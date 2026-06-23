"""Generate ad banner prompts for the crowd platform."""

import random
from pathlib import Path

import yaml


AD_STYLES = [
    "Vibrant advertising banner for {name} restaurant, {cuisine} cuisine, featuring {dish}, colorful graphic design, modern layout, appetizing food illustration, warm color palette, promotional style",
    "Eye-catching promotional banner for {name}, {cuisine} dining, {dish} featured dish, bold typography, bright appetizing colors, flat design illustration, restaurant marketing",
    "Restaurant ad creative for {name}, {cuisine} specialties, showcasing {dish}, warm gradient background, food illustration, modern Chinese restaurant branding, promotional banner",
    "Digital marketing banner for {name} restaurant, {cuisine} food, {dish} hero image, clean modern layout, appetizing warm tones, food delivery app style, promotional design",
]

CUISINE_EN = {
    "川菜": "Sichuan", "粤菜": "Cantonese", "湘菜": "Hunan", "火锅": "Hot Pot",
    "日料": "Japanese", "韩餐": "Korean", "烧烤": "BBQ", "西北菜": "Northwestern",
    "快餐": "Fast Casual", "上海菜": "Shanghai", "饮品": "Beverages",
}


def load_restaurant_data(seed_dir: str | Path) -> list[dict]:
    """Load dish data grouped by cuisine for ad generation."""
    seed_dir = Path(seed_dir)
    by_cuisine = {}
    for yml_file in sorted(seed_dir.glob("*.yml")):
        with open(yml_file, encoding="utf-8") as f:
            data = yaml.safe_load(f)
        cuisine = data.get("cuisine", "")
        if cuisine not in by_cuisine:
            by_cuisine[cuisine] = {"cuisine": cuisine, "dishes": []}
        for dish in data.get("dishes", []):
            by_cuisine[cuisine]["dishes"].append(dish)
    return list(by_cuisine.values())


def generate_ad_prompts(seed_dir: str | Path, ads_per_cuisine: int = 2) -> list[dict]:
    """Generate ad banner prompts grouped by cuisine type."""
    cuisines = load_restaurant_data(seed_dir)
    results = []
    for group in cuisines:
        cuisine = group["cuisine"]
        cuisine_en = CUISINE_EN.get(cuisine, "Chinese")
        popular_dishes = sorted(group["dishes"], key=lambda d: d.get("popularity", 0), reverse=True)
        featured = popular_dishes[:ads_per_cuisine * 2]

        for i, dish in enumerate(featured[:ads_per_cuisine]):
            template = random.choice(AD_STYLES)
            prompt = template.format(
                name=f"{cuisine_en} Kitchen",
                cuisine=cuisine_en,
                dish=dish["name"],
            )
            results.append({
                "cuisine": cuisine,
                "cuisine_en": cuisine_en,
                "dish_name": dish["name"],
                "prompt": prompt,
                "filename": f"ad_{cuisine_en.lower().replace(' ', '_')}_{i+1}",
            })
    return results
