"""Build {ad_id}_promo.mp4 for every homepage ad by STITCHING EXISTING PVC IMAGES.

Why: AdBanner.vue points video-type ads at `/video/ad/<ad_id>_promo.mp4`, and that
file never existed — nginx fell through to index.html (HTTP 200 text/html), so the
player showed a blank box. Generating real video with a model is not needed here:
the assets PVC already holds one distinct banner jpg per ad plus a set of dish
photos per cuisine, so each promo is a short crossfade slideshow:

    <ad_id>_banner.jpg + 2 dishes of the advertiser's cuisine

The cups live on the same assets PVC that assets-server serves as
`/video/` (alias /usr/share/nginx/assets/video/), so the file is live the moment
it lands — no upload, no restart.

Frames are picked deterministically from the ad_id, so a re-run produces the same
clip instead of churning the PVC (the job skips clips that already exist).

Runs in an image that has the ffmpeg binary (db-course-asset-gen's asset-gen image
installs it via apt). No ComfyUI call, no Python packages beyond PyYAML.
"""
import hashlib
import os
import subprocess
import sys
from pathlib import Path

ASSETS = Path(os.environ.get("ASSETS_DIR", "/assets"))
AD_DIR = ASSETS / "img" / "ad"
DISH_DIR = ASSETS / "img" / "dish"
OUT_DIR = ASSETS / "video" / "ad"
CHAINS_YML = Path(os.environ.get("CHAINS_YML", "/scripts/data-generator/seed/restaurants/chains.yml"))

RESOLUTION = os.environ.get("RESOLUTION", "768x432")   # 16:9; the banner slot is small
# ffmpeg 的 scale/pad 过滤器要 "W:H"，只有 zoompan 的 s= 才收 "WxH" —— 直接把 768x432
# 塞进 scale 会得到 rc=234 / "Invalid argument"，且输出是一个 0 字节的文件。
_W, _H = RESOLUTION.lower().split("x")
SCALE_PAD = (f"scale={_W}:{_H}:force_original_aspect_ratio=decrease,"
             f"pad={_W}:{_H}:(ow-iw)/2:(oh-ih)/2,setsar=1")
DURATION = float(os.environ.get("DURATION_PER_IMAGE", "2.5"))
CROSSFADE = float(os.environ.get("CROSSFADE", "0.6"))
FPS = int(os.environ.get("FPS", "24"))
DISHES_PER_CLIP = int(os.environ.get("DISHES_PER_CLIP", "2"))
ONLY = [a for a in os.environ.get("ONLY", "").split(",") if a]

CUISINE_MAP = {
    "川菜": "sichuan", "粤菜": "cantonese", "湘菜": "hunan", "火锅": "hotpot",
    "日料": "japanese", "韩餐": "korean", "烧烤": "bbq", "西北菜": "northwest",
    "快餐": "fastfood", "本帮菜": "shanghai", "上海菜": "shanghai",
    "饮品": "drinks", "西餐": "western",
}


def advertiser_cuisines():
    """{advertiser_id: cuisine} from the seed chains.yml — brands are positional:
    brand i (0-based) -> adv_{i+1:08d}, same convention as ad_creatives.jsonl."""
    try:
        import yaml
    except ImportError:
        print("PyYAML missing; falling back to any dish images", flush=True)
        return {}
    if not CHAINS_YML.exists():
        print(f"no chains.yml at {CHAINS_YML}; falling back to any dish images", flush=True)
        return {}
    data = yaml.safe_load(CHAINS_YML.read_text(encoding="utf-8"))
    brands = data if isinstance(data, list) else (data.get("chains") or data.get("brands") or [])
    out = {}
    for i, b in enumerate(brands):
        if not isinstance(b, dict) or not b.get("cuisine"):
            continue
        out[b.get("advertiser_id") or f"adv_{i + 1:08d}"] = b["cuisine"]
    return out


def advertiser_of(ad_id):
    """ad_adv_00000007_camp_00000013 -> adv_00000007"""
    parts = ad_id.split("_")
    return "_".join(parts[1:3]) if len(parts) >= 3 else ""


def dishes_for(cuisine, seed):
    prefix = CUISINE_MAP.get(cuisine or "")
    pool = sorted(DISH_DIR.glob(f"{prefix}-*.jpg")) if prefix else []
    if not pool:  # unknown cuisine -> any dish photo, still a real image
        pool = sorted(DISH_DIR.glob("*.jpg"))
    if not pool:
        return []
    n = min(DISHES_PER_CLIP, len(pool))
    start = seed % len(pool)
    return [pool[(start + i) % len(pool)] for i in range(n)]


def stitch(frames, out_path):
    """Crossfade slideshow via ffmpeg xfade (N images -> N-1 transitions)."""
    n = len(frames)
    if n == 1:
        # Single frame: slow zoom so the slot still gets a moving picture.
        total = int(DURATION * 3 * FPS)
        vf = (f"{SCALE_PAD},"
              f"zoompan=z='min(1.2+0.001*on,1.5)':d={total}:s={_W}x{_H}:fps={FPS},format=yuv420p")
        subprocess.run(
            ["ffmpeg", "-y", "-loop", "1", "-t", str(DURATION * 3), "-i", str(frames[0]),
             "-vf", vf, "-t", str(DURATION * 3), "-c:v", "libx264", "-preset", "veryfast",
             "-crf", "26", "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(out_path)],
            check=True, capture_output=True)
        return

    parts = [f"[{i}:v]{SCALE_PAD}[v{i}]" for i in range(n)]
    offset = DURATION - CROSSFADE
    prev = "v0"
    for i in range(1, n):
        out = f"xf{i}" if i < n - 1 else "v"
        parts.append(f"[{prev}][v{i}]xfade=transition=fade:duration={CROSSFADE}:offset={offset:.3f}[{out}]")
        prev = out
        offset += DURATION - CROSSFADE

    cmd = ["ffmpeg", "-y"]
    for f in frames:
        cmd += ["-loop", "1", "-t", str(DURATION), "-i", str(f)]
    cmd += ["-filter_complex", ";".join(parts), "-map", "[v]",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "26",
            "-r", str(FPS), "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(out_path)]
    subprocess.run(cmd, check=True, capture_output=True)


def main():
    if not AD_DIR.is_dir():
        print(f"FATAL: {AD_DIR} not mounted", flush=True)
        return 1
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    cmap = advertiser_cuisines()
    banners = sorted(AD_DIR.glob("*_banner.jpg"))
    print(f"ads with a banner: {len(banners)}; cuisine map: {len(cmap)} advertisers", flush=True)

    ok = skip = err = 0
    for banner in banners:
        ad_id = banner.name[: -len("_banner.jpg")]
        if ONLY and ad_id not in ONLY:
            continue
        dest = OUT_DIR / f"{ad_id}_promo.mp4"
        if dest.exists() and dest.stat().st_size > 20000:
            skip += 1
            continue
        seed = int(hashlib.sha1(ad_id.encode()).hexdigest(), 16)
        frames = [banner] + dishes_for(cmap.get(advertiser_of(ad_id)), seed)
        try:
            stitch(frames, dest)
            ok += 1
            print(f"ok {dest.name} frames={len(frames)} {dest.stat().st_size // 1024}KiB", flush=True)
        except subprocess.CalledProcessError as e:
            err += 1
            print(f"ERR {ad_id}: ffmpeg rc={e.returncode}\nCMD={e.cmd}\nSTDERR=\n{e.stderr.decode()[:2000]}", flush=True)
        except Exception as e:
            err += 1
            print(f"ERR {ad_id}: {type(e).__name__}: {e}", flush=True)
    print(f"done ok={ok} skip={skip} err={err} -> {OUT_DIR}", flush=True)
    return 0 if err == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
