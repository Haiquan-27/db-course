"""Generate {ad_id}_promo.mp4 for each type=video ad.
Each video = the ad's representative image xfade with 2-3 dish images of the brand's cuisine."""
import json, random
from pathlib import Path
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TaskProgressColumn
from comfyui_client import ComfyUIClient
from asset_paths import ad_video_s3_key
from video_maker import create_slideshow, create_ken_burns
from advertiser_cuisine import build_map, cuisine_for
from prompts.ad_prompts import AD_STYLES
from batch_generate import CUISINE_MAP  # cuisine -> dish filename prefix (hotpot, northwest, ...)

console = Console()

def load_video_ads(jsonl_path):
    ads = []
    with open(jsonl_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line: continue
            d = json.loads(line)
            if d.get("content", {}).get("type") == "video":
                ads.append(d)
    return ads

def _dish_images_for(cuisine, dish_png_dir, n=3):
    prefix = CUISINE_MAP.get(cuisine)
    cands = sorted(dish_png_dir.glob(f"{prefix}-*.png")) if prefix else []
    return cands[:n] if cands else []

def generate_ad_videos(config, jsonl_path, chains_yml, uploader=None):
    client = ComfyUIClient(base_url=config["comfyui"]["url"], timeout=config["comfyui"]["timeout"],
                           poll_interval=config["comfyui"]["poll_interval"])
    tmp_dir = Path(config["paths"]["output_videos"]); tmp_dir.mkdir(parents=True, exist_ok=True)
    dish_png_dir = Path(config["paths"]["output_dishes"])
    workflow_path = config["workflows"]["ad_banner"]
    ad_cfg = config["generation"]["ad_banner"]
    vcfg = config.get("video", {})
    cmap = build_map(chains_yml)
    ads = load_video_ads(jsonl_path)
    console.print(f"[bold]Ad videos: {len(ads)}[/bold]")
    results, errors = [], []
    with Progress(SpinnerColumn(), TextColumn("{task.description}"), BarColumn(), TaskProgressColumn(), console=console) as prog:
        pt = prog.add_task("Ad videos", total=len(ads))
        for ad in ads:
            ad_id = ad["ad_id"]
            try:
                prompt = random.choice(AD_STYLES).format(name=ad.get("title","")[:40], cuisine="Chinese restaurant",
                                                         dish=ad.get("content",{}).get("text","")[:40])
                seed = random.randint(0, 2**32-1)
                rep_paths = client.generate(workflow_path=workflow_path, prompt=prompt, output_dir=tmp_dir,
                    seed=seed, width=ad_cfg["width"], height=ad_cfg["height"],
                    filename_prefix=f"{ad_id}_rep", output_name=f"{ad_id}_rep")
                rep = rep_paths[0]
                cuisine = cuisine_for(cmap, ad.get("advertiser_id", ""))
                fillers = _dish_images_for(cuisine, dish_png_dir, n=3)
                imgs = [rep] + fillers
                out = tmp_dir / f"{ad_id}_promo.mp4"
                if len(imgs) >= 2:
                    create_slideshow(imgs, out, fps=vcfg.get("fps",24), duration_per_image=vcfg.get("duration_per_image",3.0),
                                     crossfade=vcfg.get("crossfade",0.5), resolution=vcfg.get("resolution","1280x720"))
                else:
                    create_ken_burns(rep, out, duration=vcfg.get("duration_per_image",3.0)*3, resolution=vcfg.get("resolution","1280x720"))
                if uploader:
                    uploader.put_video(ad_video_s3_key(ad_id), out.read_bytes())
                results.append(ad_id)
            except Exception as e:
                errors.append({"ad_id": ad_id, "error": str(e)}); console.print(f"[red]ERR video {ad_id}: {e}[/red]")
            prog.advance(pt)
    console.print(f"[green]Videos: {len(results)} ok, {len(errors)} err[/green]"); client.close()
    return results, errors
