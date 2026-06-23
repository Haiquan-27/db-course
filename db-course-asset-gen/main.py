"""Batch-generate dish photos, ad banners, and food video clips using ComfyUI."""

import argparse
import random
import shutil
from pathlib import Path

import yaml
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TaskProgressColumn
from rich.table import Table

from comfyui_client import ComfyUIClient
from prompts.dish_prompts import generate_all_prompts, load_dish_seeds
from prompts.ad_prompts import generate_ad_prompts
from video_maker import create_videos_for_cuisine

console = Console()


def load_config(config_path: str = "config.yaml") -> dict:
    with open(config_path) as f:
        return yaml.safe_load(f)


def generate_dishes(config: dict, limit: int = 0, cuisine: str = ""):
    """Generate dish photos from seed data."""
    client = ComfyUIClient(
        base_url=config["comfyui"]["url"],
        timeout=config["comfyui"]["timeout"],
        poll_interval=config["comfyui"]["poll_interval"],
    )
    seed_dir = Path(config["paths"]["seed_data"])
    output_dir = Path(config["paths"]["output_dishes"])
    output_dir.mkdir(parents=True, exist_ok=True)

    prompts = generate_all_prompts(seed_dir)

    if cuisine:
        prompts = [p for p in prompts if cuisine in p["cuisine"]]
    if limit > 0:
        prompts = prompts[:limit]

    workflow_path = config["workflows"]["dish_photo"]
    dish_cfg = config["generation"]["dish_photo"]

    table = Table(title="Dish Photo Generation")
    table.add_column("Dish", style="cyan")
    table.add_column("Cuisine", style="green")
    table.add_column("Status", style="yellow")
    table.add_column("Output", style="white")

    results = []
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TaskProgressColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("Generating dish photos...", total=len(prompts))

        for i, dish in enumerate(prompts):
            seed = random.randint(0, 2**32 - 1)
            cuisine_name = dish["cuisine"]
            # Build a safe filename from cuisine + dish index
            safe_cuisine = cuisine_name.lower().replace(" ", "_")
            prefix = f"dish_{safe_cuisine}_{i+1:03d}"

            try:
                paths = client.generate(
                    workflow_path=workflow_path,
                    prompt=dish["prompt"],
                    output_dir=output_dir,
                    seed=seed,
                    width=dish_cfg["width"],
                    height=dish_cfg["height"],
                    filename_prefix=prefix,
                )
                status = "OK"
                output = paths[0].name if paths else "none"
                results.append({
                    "name": dish["name"],
                    "cuisine": cuisine_name,
                    "prompt": dish["prompt"],
                    "output": str(paths[0]) if paths else "",
                    "seed": seed,
                })
            except Exception as e:
                status = f"ERROR: {e}"
                output = ""

            table.add_row(dish["name"], cuisine_name, status, output)
            progress.advance(task)

    console.print(table)
    client.close()
    return results


def generate_ads(config: dict, ads_per_cuisine: int = 2):
    """Generate ad banner images."""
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

    results = []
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
                results.append({
                    "cuisine": ad["cuisine"],
                    "prompt": ad["prompt"],
                    "output": str(paths[0]) if paths else "",
                    "seed": seed,
                })
            except Exception as e:
                console.print(f"[red]Error generating {ad['filename']}: {e}[/red]")

            progress.advance(task)

    console.print(f"[green]Generated {len(results)} ad banners[/green]")
    client.close()
    return results


def generate_videos(config: dict):
    """Create food video clips from generated images using ffmpeg."""
    output_dir = Path(config["paths"]["output_videos"])
    dish_dir = Path(config["paths"]["output_dishes"])
    video_cfg = config["video"]

    # Group images by cuisine
    cuisine_images: dict[str, list[Path]] = {}
    for img in sorted(dish_dir.glob("dish_*.png")):
        # Parse cuisine from filename: dish_{cuisine}_{index}.png
        parts = img.stem.split("_")
        if len(parts) >= 3:
            cuisine = parts[1]
        else:
            cuisine = "other"
        cuisine_images.setdefault(cuisine, []).append(img)

    all_videos = []
    for cuisine, images in cuisine_images.items():
        # Take up to 5 images per cuisine for video
        selected = images[:5]
        console.print(f"[cyan]Creating video for {cuisine} with {len(selected)} images[/cyan]")
        videos = create_videos_for_cuisine(
            images=selected,
            output_dir=output_dir,
            cuisine=cuisine,
            fps=video_cfg["fps"],
            duration_per_image=video_cfg["duration_per_image"],
            crossfade=video_cfg["crossfade"],
            resolution=video_cfg["resolution"],
        )
        all_videos.extend(videos)

    console.print(f"[green]Generated {len(all_videos)} videos[/green]")
    return all_videos


def copy_to_frontends(config: dict):
    """Copy generated assets to frontend public directories."""
    mappings = [
        (config["paths"]["output_dishes"], config["paths"]["frontend_dish_images"], "*.png"),
        (config["paths"]["output_ads"], config["paths"]["frontend_ad_images"], "*.png"),
        (config["paths"]["output_videos"], config["paths"]["frontend_videos"], "*.mp4"),
    ]
    for src, dst, pattern in mappings:
        src_path = Path(src)
        dst_path = Path(dst)
        if not src_path.exists():
            console.print(f"[yellow]Source {src} does not exist, skipping[/yellow]")
            continue
        dst_path.mkdir(parents=True, exist_ok=True)
        count = 0
        for f in src_path.glob(pattern):
            shutil.copy2(f, dst_path / f.name)
            count += 1
        console.print(f"[green]Copied {count} files from {src} to {dst}[/green]")


def main():
    parser = argparse.ArgumentParser(description="Generate food assets using ComfyUI")
    parser.add_argument("--mode", choices=["dishes", "ads", "videos", "all", "copy"], default="all",
                        help="What to generate")
    parser.add_argument("--config", default="config.yaml", help="Config file path")
    parser.add_argument("--limit", type=int, default=0, help="Limit number of dishes to generate (0=all)")
    parser.add_argument("--cuisine", default="", help="Filter by cuisine name")
    parser.add_argument("--ads-per-cuisine", type=int, default=2, help="Number of ads per cuisine")
    args = parser.parse_args()

    config = load_config(args.config)

    if args.mode in ("dishes", "all"):
        console.print("[bold blue]=== Generating Dish Photos ===[/bold blue]")
        generate_dishes(config, limit=args.limit, cuisine=args.cuisine)

    if args.mode in ("ads", "all"):
        console.print("[bold blue]=== Generating Ad Banners ===[/bold blue]")
        generate_ads(config, ads_per_cuisine=args.ads_per_cuisine)

    if args.mode in ("videos", "all"):
        console.print("[bold blue]=== Generating Food Videos ===[/bold blue]")
        generate_videos(config)

    if args.mode in ("copy", "all"):
        console.print("[bold blue]=== Copying to Frontends ===[/bold blue]")
        copy_to_frontends(config)

    console.print("[bold green]Done![/bold green]")


if __name__ == "__main__":
    main()
