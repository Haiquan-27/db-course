"""Generate ad banner images driven by ad_creatives.jsonl (type=image only).
Outputs to S3 key img/ad/{ad_id}_banner.jpg via naming convention."""
import json
import random
from pathlib import Path
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TaskProgressColumn
from comfyui_client import ComfyUIClient
from asset_paths import ad_image_s3_key
from image_convert import convert_file_to_jpg_bytes
from prompts.ad_prompts import AD_STYLES

console = Console()


def load_image_ads(jsonl_path):
    ads = []
    with open(jsonl_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            if d.get("content", {}).get("type") == "image":
                ads.append(d)
    return ads


def ad_prompt(ad):
    title = ad.get("title", "")
    text = ad.get("content", {}).get("text", "")
    tmpl = random.choice(AD_STYLES)
    return tmpl.format(name=title[:40], cuisine="Chinese restaurant", dish=text[:40])


def generate_ad_images(config, jsonl_path, uploader=None):
    client = ComfyUIClient(base_url=config["comfyui"]["url"], timeout=config["comfyui"]["timeout"],
                           poll_interval=config["comfyui"]["poll_interval"])
    tmp_dir = Path(config["paths"]["output_ads"]); tmp_dir.mkdir(parents=True, exist_ok=True)
    workflow_path = config["workflows"]["ad_banner"]
    ad_cfg = config["generation"]["ad_banner"]
    ads = load_image_ads(jsonl_path)
    console.print(f"[bold]Ad banners (image): {len(ads)}[/bold]")
    results, errors = [], []
    with Progress(SpinnerColumn(), TextColumn("{task.description}"), BarColumn(), TaskProgressColumn(), console=console) as prog:
        pt = prog.add_task("Ad banners", total=len(ads))
        for ad in ads:
            ad_id = ad["ad_id"]; prompt = ad_prompt(ad); seed = random.randint(0, 2**32-1)
            stem = f"{ad_id}_banner"
            try:
                paths = client.generate(workflow_path=workflow_path, prompt=prompt, output_dir=tmp_dir,
                    seed=seed, width=ad_cfg["width"], height=ad_cfg["height"],
                    filename_prefix=stem, output_name=stem)
                jpg = convert_file_to_jpg_bytes(paths[0], quality=config.get("jpg_quality", 88))
                if uploader:
                    uploader.put_image(ad_image_s3_key(ad_id), jpg)
                results.append(ad_id)
            except Exception as e:
                errors.append({"ad_id": ad_id, "error": str(e)}); console.print(f"[red]ERR {ad_id}: {e}[/red]")
            prog.advance(pt)
    console.print(f"[green]Ads: {len(results)} ok, {len(errors)} err[/green]"); client.close()
    return results, errors
