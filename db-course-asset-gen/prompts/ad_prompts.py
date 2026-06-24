"""Generate ad banner and restaurant cover prompts for the crowd platform."""

import random
from pathlib import Path

import yaml


AD_STYLES = [
    "Vibrant advertising banner for {name} restaurant, {cuisine} cuisine, featuring {dish}, colorful graphic design, modern layout, appetizing food illustration, warm color palette, promotional style",
    "Eye-catching promotional banner for {name}, {cuisine} dining, {dish} featured dish, bold typography, bright appetizing colors, flat design illustration, restaurant marketing",
    "Restaurant ad creative for {name}, {cuisine} specialties, showcasing {dish}, warm gradient background, food illustration, modern Chinese restaurant branding, promotional banner",
    "Digital marketing banner for {name} restaurant, {cuisine} food, {dish} hero image, clean modern layout, appetizing warm tones, food delivery app style, promotional design",
]

RESTAURANT_STYLES = [
    "Professional restaurant interior photography, {cuisine} dining establishment, warm ambient lighting, elegant table setting with {dish}, inviting atmosphere, wide angle, 8k, photorealistic",
    "Beautiful restaurant exterior at dusk, {cuisine} cuisine signage, warm glow from windows, outdoor seating area, inviting entrance, architectural photography, 8k",
    "Elegant {cuisine} restaurant table setting, professional food photography, {dish} beautifully plated, chopsticks and tea cup, dark wood table, soft bokeh background, 8k",
    "Cozy {cuisine} restaurant atmosphere, steam rising from dishes, {dish} on table, warm lighting, intimate dining, food photography style, ultra realistic",
]

CUISINE_EN = {
    "川菜": "Sichuan", "粤菜": "Cantonese", "湘菜": "Hunan", "火锅": "Hot Pot",
    "日料": "Japanese", "韩餐": "Korean", "烧烤": "BBQ", "西北菜": "Northwestern",
    "快餐": "Fast Casual", "上海菜": "Shanghai", "本帮菜": "Shanghai", "饮品": "Beverages",
    "西餐": "Western",
}

# Representative English dish names per cuisine for ad/restaurant prompts
FEATURED_DISH_EN = {
    "川菜": ["Mapo tofu with Sichuan peppercorns", "Kung Pao chicken with peanuts", "Sichuan hot pot with chili oil"],
    "粤菜": ["Dim sum platter with har gow and siu mai", "Cantonese roast duck", "Steamed fish with scallion and soy"],
    "湘菜": ["Hunan spicy crayfish", "Steamed fish head with chopped chilies", "Stir-fried pork with green chilies"],
    "火锅": ["Sichuan hot pot with bubbling red broth", "Assorted hot pot ingredients on table", "Beef slices dipping in chili oil broth"],
    "日料": ["Assorted sushi platter with salmon and tuna", "Tonkotsu ramen with chashu pork", "Japanese sashimi plate"],
    "韩餐": ["Korean BBQ grilled pork belly with banchan", "Bibimbap in stone bowl with egg", "Korean fried chicken with sauce"],
    "烧烤": ["Grilled lamb skewers with cumin over charcoal", "BBQ meat skewers on grill", "Grilled seafood platter"],
    "西北菜": ["Xinjiang whole roasted lamb", "Lanzhou beef noodle soup", "Xi'an肉夹馍 Chinese burger"],
    "快餐": ["Steamed rice with braised pork ribs", "Fried chicken cutlet rice bowl", "Kung Pao chicken over rice"],
    "上海菜": ["Shanghai xiaolongbao soup dumplings", "Braised pork belly with soy sauce", "Sweet and sour spare ribs"],
    "本帮菜": ["Shanghai xiaolongbao soup dumplings", "Braised pork belly with soy sauce", "Sweet and sour spare ribs"],
    "饮品": ["Boba milk tea with tapioca pearls", "Matcha latte with art", "Fresh fruit smoothie"],
    "西餐": ["Grilled steak with herb butter", "Pasta with seafood in cream sauce", "Margherita pizza from wood-fired oven"],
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
        featured_dishes = FEATURED_DISH_EN.get(cuisine, ["delicious food", "signature dish", "gourmet cuisine"])

        for i in range(ads_per_cuisine):
            template = random.choice(AD_STYLES)
            dish_en = featured_dishes[i % len(featured_dishes)]
            prompt = template.format(
                name=f"{cuisine_en} Kitchen",
                cuisine=cuisine_en,
                dish=dish_en,
            )
            results.append({
                "cuisine": cuisine,
                "cuisine_en": cuisine_en,
                "dish_name": dish_en,
                "prompt": prompt,
                "filename": f"ad_{cuisine_en.lower().replace(' ', '_')}_{i+1}",
            })
    return results


def generate_restaurant_prompts(restaurant_seed_dir: str | Path, images_per_cuisine: int = 3) -> list[dict]:
    """Generate restaurant cover image prompts per cuisine."""
    results = []
    for cuisine, cuisine_en in CUISINE_EN.items():
        featured_dishes = FEATURED_DISH_EN.get(cuisine, ["signature dish"])
        for i in range(images_per_cuisine):
            template = random.choice(RESTAURANT_STYLES)
            dish_en = featured_dishes[i % len(featured_dishes)]
            prompt = template.format(cuisine=cuisine_en, dish=dish_en)
            results.append({
                "cuisine": cuisine,
                "cuisine_en": cuisine_en,
                "prompt": prompt,
                "filename": f"restaurant_{cuisine_en.lower().replace(' ', '_')}_{i+1:02d}",
            })
    return results
