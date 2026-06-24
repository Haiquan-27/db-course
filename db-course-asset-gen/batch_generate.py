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


def generate_all_dishes(config, uploader=None, limit=None):
    """Generate one dish image per unique image_url path across all 12 cuisines."""
    from asset_paths import dish_filename, dish_s3_key
    from image_convert import convert_file_to_jpg_bytes

    client = ComfyUIClient(
        base_url=config["comfyui"]["url"],
        timeout=config["comfyui"]["timeout"],
        poll_interval=config["comfyui"]["poll_interval"],
    )
    seed_dir = Path(config["paths"]["seed_data"])
    tmp_dir = Path(config["paths"]["output_dishes"])
    tmp_dir.mkdir(parents=True, exist_ok=True)
    workflow_path = config["workflows"]["dish_photo"]
    dish_cfg = config["generation"]["dish_photo"]

    all_dishes = load_dish_seeds(seed_dir)
    seen = set()
    tasks = []
    for d in all_dishes:
        url = d.get("image_url", "")
        if not url or url in seen:
            continue
        seen.add(url)
        tasks.append((d.get("_cuisine", ""), d, url))

    if limit:
        tasks = tasks[:limit]

    console.print(f"[bold]Total dish images to generate: {len(tasks)}[/bold]")
    results, errors = [], []
    with Progress(SpinnerColumn(), TextColumn("[progress.description]{task.description}"),
                  BarColumn(), TaskProgressColumn(), console=console) as progress:
        pt = progress.add_task("Dish photos", total=len(tasks))
        for cuisine, dish, url in tasks:
            stem = dish_filename(url)
            prompt = generate_dish_prompt(dish, cuisine)
            seed = random.randint(0, 2**32 - 1)
            try:
                paths = client.generate(
                    workflow_path=workflow_path, prompt=prompt, output_dir=tmp_dir,
                    seed=seed, width=dish_cfg["width"], height=dish_cfg["height"],
                    filename_prefix=stem, output_name=stem,
                )
                png_path = paths[0]
                jpg = convert_file_to_jpg_bytes(png_path, quality=config.get("jpg_quality", 88))
                if uploader:
                    uploader.put_image(dish_s3_key(url), jpg)
                results.append(stem)
            except Exception as e:
                errors.append({"stem": stem, "error": str(e)})
                console.print(f"[red]ERR {stem}: {e}[/red]")
            progress.advance(pt)
    console.print(f"[green]Dishes: {len(results)} ok, {len(errors)} err[/green]")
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
    parser.add_argument("--limit", type=int, default=None, help="Limit dish images (smoke test)")
    parser.add_argument("--restaurants-per-cuisine", type=int, default=3, help="Restaurant images per cuisine")
    args = parser.parse_args()

    config = load_config(args.config)

    if not args.skip_dishes:
        console.print("[bold blue]=== Generating Dish Photos ===[/bold blue]")
        results, errors = generate_all_dishes(config, uploader=None, limit=args.limit)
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
