"""Batch generate dish photos, ad banners, and restaurant covers for all cuisines.

Generates 12 images per frontend-mapped cuisine, 6 for others.
Outputs with frontend-compatible filenames: {prefix}-{NN}.png
"""

import argparse
import random
import time
from pathlib import Path

import yaml
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TaskProgressColumn

from comfyui_client import ComfyUIClient
from prompts.dish_prompts import load_dish_seeds, generate_dish_prompt
from prompts.ad_prompts import generate_ad_prompts, generate_restaurant_prompts

console = Console()

# Chinese cuisine -> frontend image prefix
CUISINE_MAP = {
    "川菜": "sichuan",
    "粤菜": "cantonese",
    "湘菜": "hunan",
    "火锅": "hotpot",
    "日料": "japanese",
    "韩餐": "korean",
    "烧烤": "bbq",
    "西北菜": "northwest",
    "快餐": "fastfood",
    "本帮菜": "shanghai",
    "上海菜": "shanghai",
    "饮品": "drinks",
    "西餐": "western",
}

# Cuisines with frontend image slots (sichuan-01..12 etc.)
FRONTEND_CUISINES = {"sichuan", "cantonese", "hotpot", "japanese", "western", "bbq", "fastfood", "drinks"}


def load_config(path="config.yaml"):
    with open(path) as f:
        return yaml.safe_load(f)


def generate_all_dishes(config, per_frontend=12, per_other=6):
    client = ComfyUIClient(
        base_url=config["comfyui"]["url"],
        timeout=config["comfyui"]["timeout"],
        poll_interval=config["comfyui"]["poll_interval"],
    )
    seed_dir = Path(config["paths"]["seed_data"])
    output_dir = Path(config["paths"]["output_dishes"])
    output_dir.mkdir(parents=True, exist_ok=True)

    workflow_path = config["workflows"]["dish_photo"]
    dish_cfg = config["generation"]["dish_photo"]

    # Load and group dishes by cuisine
    all_dishes = load_dish_seeds(seed_dir)
    by_cuisine = {}
    for d in all_dishes:
        c = d.get("_cuisine", "other")
        by_cuisine.setdefault(c, []).append(d)

    # Sort each cuisine by popularity
    for c in by_cuisine:
        by_cuisine[c].sort(key=lambda d: d.get("popularity", 0), reverse=True)

    # Build generation list
    tasks = []
    for cuisine, dishes in by_cuisine.items():
        prefix = CUISINE_MAP.get(cuisine, cuisine)
        is_frontend = prefix in FRONTEND_CUISINES
        count = per_frontend if is_frontend else per_other
        for i, dish in enumerate(dishes[:count], 1):
            prompt = generate_dish_prompt(dish, cuisine)
            filename = f"{prefix}-{i:02d}"
            tasks.append((cuisine, prefix, i, dish, prompt, filename))

    console.print(f"[bold]Total dish images to generate: {len(tasks)}[/bold]")

    results = []
    errors = []
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("Generating dish photos...", total=len(tasks))
        for cuisine, prefix, idx, dish, prompt, filename in tasks:
            seed = random.randint(0, 2**32 - 1)
            try:
                paths = client.generate(
                    workflow_path=workflow_path,
                    prompt=prompt,
                    output_dir=output_dir,
                    seed=seed,
                    width=dish_cfg["width"],
                    height=dish_cfg["height"],
                    filename_prefix=filename,
                )
                out_name = paths[0].name if paths else ""
                results.append({"cuisine": cuisine, "name": dish["name"], "file": out_name, "seed": seed, "prompt": prompt})
            except Exception as e:
                errors.append({"cuisine": cuisine, "name": dish["name"], "error": str(e)})
                console.print(f"[red]Error: {dish['name']} ({cuisine}): {e}[/red]")
            progress.advance(task)

    console.print(f"[green]Generated {len(results)} dish images, {len(errors)} errors[/green]")
    client.close()
    return results, errors


def generate_all_ads(config, ads_per_cuisine=2):
    client = ComfyUIClient(
        base_url=config["comfyui"]["url"],
        timeout=config["comfyui"]["timeout"],
        poll_interval=config["comfyui"]["poll_interval"],
    )
    seed_dir = Path(config["paths"]["seed_data"])
    output_dir = Path(config["paths"]["output_ads"])
    output_dir.mkdir(parents=True, exist_ok=True)

    ad_prompts = generate_ad_prompts(seed_dir, ads_per_cuisine=ads_per_cuisine)
    workflow_path = config["workflows"]["ad_banner"]
    ad_cfg = config["generation"]["ad_banner"]

    console.print(f"[bold]Total ad banners to generate: {len(ad_prompts)}[/bold]")

    results = []
    errors = []
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("Generating ad banners...", total=len(ad_prompts))
        for ad in ad_prompts:
            seed = random.randint(0, 2**32 - 1)
            try:
                paths = client.generate(
                    workflow_path=workflow_path,
                    prompt=ad["prompt"],
                    output_dir=output_dir,
                    seed=seed,
                    width=ad_cfg["width"],
                    height=ad_cfg["height"],
                    filename_prefix=ad["filename"],
                )
                out_name = paths[0].name if paths else ""
                results.append({"cuisine": ad["cuisine"], "file": out_name, "seed": seed})
            except Exception as e:
                errors.append({"cuisine": ad["cuisine"], "error": str(e)})
                console.print(f"[red]Error: {ad['filename']}: {e}[/red]")
            progress.advance(task)

    console.print(f"[green]Generated {len(results)} ad banners, {len(errors)} errors[/green]")
    client.close()
    return results, errors


def generate_all_restaurants(config, images_per_cuisine=3):
    """Generate restaurant cover images for each cuisine."""
    client = ComfyUIClient(
        base_url=config["comfyui"]["url"],
        timeout=config["comfyui"]["timeout"],
        poll_interval=config["comfyui"]["poll_interval"],
    )
    seed_dir = Path(config["paths"]["seed_data"])
    output_dir = Path(config["paths"].get("output_restaurants", "output/restaurants"))
    output_dir.mkdir(parents=True, exist_ok=True)

    restaurant_prompts = generate_restaurant_prompts(seed_dir, images_per_cuisine=images_per_cuisine)
    workflow_path = config["workflows"]["dish_photo"]  # reuse dish workflow (1024x1024)
    dish_cfg = config["generation"]["dish_photo"]

    console.print(f"[bold]Total restaurant images to generate: {len(restaurant_prompts)}[/bold]")

    results = []
    errors = []
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("Generating restaurant covers...", total=len(restaurant_prompts))
        for rp in restaurant_prompts:
            seed = random.randint(0, 2**32 - 1)
            try:
                paths = client.generate(
                    workflow_path=workflow_path,
                    prompt=rp["prompt"],
                    output_dir=output_dir,
                    seed=seed,
                    width=dish_cfg["width"],
                    height=dish_cfg["height"],
                    filename_prefix=rp["filename"],
                )
                out_name = paths[0].name if paths else ""
                results.append({"cuisine": rp["cuisine"], "file": out_name, "seed": seed})
            except Exception as e:
                errors.append({"cuisine": rp["cuisine"], "error": str(e)})
                console.print(f"[red]Error: {rp['filename']}: {e}[/red]")
            progress.advance(task)

    console.print(f"[green]Generated {len(results)} restaurant images, {len(errors)} errors[/green]")
    client.close()
    return results, errors


def main():
    parser = argparse.ArgumentParser(description="Batch generate all food assets")
    parser.add_argument("--config", default="config.yaml")
    parser.add_argument("--skip-dishes", action="store_true", help="Skip dish photo generation")
    parser.add_argument("--skip-ads", action="store_true", help="Skip ad banner generation")
    parser.add_argument("--skip-restaurants", action="store_true", help="Skip restaurant image generation")
    parser.add_argument("--per-frontend", type=int, default=12, help="Images per frontend cuisine")
    parser.add_argument("--per-other", type=int, default=6, help="Images per other cuisine")
    parser.add_argument("--restaurants-per-cuisine", type=int, default=3, help="Restaurant images per cuisine")
    args = parser.parse_args()

    config = load_config(args.config)

    if not args.skip_dishes:
        console.print("[bold blue]=== Generating Dish Photos ===[/bold blue]")
        results, errors = generate_all_dishes(config, args.per_frontend, args.per_other)
        if errors:
            console.print(f"[yellow]{len(errors)} dishes failed, retrying...[/yellow]")
            time.sleep(5)

    if not args.skip_ads:
        console.print("[bold blue]=== Generating Ad Banners ===[/bold blue]")
        generate_all_ads(config, ads_per_cuisine=2)

    if not args.skip_restaurants:
        console.print("[bold blue]=== Generating Restaurant Covers ===[/bold blue]")
        generate_all_restaurants(config, images_per_cuisine=args.restaurants_per_cuisine)

    console.print("[bold green]All done![/bold green]")


if __name__ == "__main__":
    main()
