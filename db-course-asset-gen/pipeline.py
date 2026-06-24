"""Top-level entrypoint for the K8s generation Job.
Order: dishes -> restaurants(upload only) -> ad images -> ad videos.
Each generated asset is converted to JPG and uploaded to S3 in-step."""
import argparse
import os

import yaml
from rich.console import Console

console = Console()


def load_config(path="config.yaml"):
    with open(path) as f:
        return yaml.safe_load(f)


def upload_existing_restaurants(cfg, uploader):
    """Upload the pre-generated restaurant PNGs (converted to JPG) under img/restaurant/."""
    from pathlib import Path
    from asset_paths import restaurant_s3_key
    from image_convert import convert_file_to_jpg_bytes
    d = Path(cfg["paths"]["output_restaurants"])
    if not d.exists():
        console.print("[yellow]No restaurant images dir, skipping[/yellow]")
        return
    n = 0
    for png in sorted(d.glob("*.png")):
        jpg = convert_file_to_jpg_bytes(png, quality=cfg.get("jpg_quality", 88))
        uploader.put_image(restaurant_s3_key(png.name), jpg)
        n += 1
    console.print(f"[green]Uploaded {n} restaurant images[/green]")


def main():
    ap = argparse.ArgumentParser(description="ComfyUI asset generation pipeline")
    ap.add_argument("--config", default="config.yaml")
    ap.add_argument("--only", choices=["dishes", "restaurants", "ads", "videos"], action="append",
                    help="Run only specific stages (default: all)")
    ap.add_argument("--limit", type=int, default=None, help="smoke-test: cap dish count")
    ap.add_argument("--no-upload", action="store_true", help="generate only, skip S3 upload")
    args = ap.parse_args()

    cfg = load_config(args.config)
    do = args.only or ["dishes", "restaurants", "ads", "videos"]

    uploader = None
    if not args.no_upload:
        from s3_uploader import S3Uploader
        uploader = S3Uploader.from_env()
        console.print(f"[green]S3 uploader ready: bucket={uploader.bucket} @ {os.environ.get('S3_ENDPOINT')}[/green]")

    if "dishes" in do:
        from batch_generate import generate_all_dishes
        generate_all_dishes(cfg, uploader=uploader, limit=args.limit)

    if "restaurants" in do:
        upload_existing_restaurants(cfg, uploader)

    if "ads" in do:
        from ad_generate import generate_ad_images
        generate_ad_images(cfg, cfg["paths"]["ad_creatives_jsonl"], uploader=uploader)

    if "videos" in do:
        from video_generate import generate_ad_videos
        generate_ad_videos(cfg, cfg["paths"]["ad_creatives_jsonl"], cfg["paths"]["chains_yml"], uploader=uploader)

    console.print("[bold green]Pipeline complete[/bold green]")


if __name__ == "__main__":
    main()
