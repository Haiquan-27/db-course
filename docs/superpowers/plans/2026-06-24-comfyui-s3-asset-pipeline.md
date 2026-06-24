# ComfyUI S3 资产管线 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Generate all 1577 missing serving assets (1490 dish + 36 restaurant + 23 ad images + 28 ad videos) via ComfyUI, store to S3 (`s3://s3/bigdata-imgs/...`), serve through a SigV4-signing proxy, and wire up the frontend ad-video player. All images JPG.

**Architecture:** A K8s Job runs the `db-course-asset-gen` Python pipeline (extended with boto3/Pillow/JPG-convert/jsonl-driven ad+video generation). ComfyUI runs in-cluster at `comfyui.bbt.sspu.edu.cn`. Output uploads directly to S3 bucket `s3` under prefix `bigdata-imgs/`. The `assets-server` Deployment is replaced by a small Python SigV4-signing proxy (boto3) so the existing front-end nginx (`/img/`,`/video/` → `assets-svc`) works unchanged. Backend derives image/video URLs from `ad_id` by convention. Frontend `AdBanner.vue` renders `<video>` for `content_type=video`.

**Tech Stack:** Python 3.11 (boto3, Pillow, httpx, pyyaml, ffmpeg-python, rich, pytest), ComfyUI (Z-Image-Turbo), ffmpeg, Docker, Kubernetes, Java 21 / Spring Boot 3.2, Vue 3.

**Spec deviations (documented up-front, per诚信原则):**
- **Spec §7 said `nginxinc/nginx-s3-gateway` or OpenResty+lua.** This plan implements the proxy as a **Python (Starlette + boto3) SigV4-signing service** instead. Rationale: boto3 SigV4 is already verified working against this RGW (s3probe test); nginx-lua/perl SigV4 adds fragile dependencies (lua-resty-hmac) and nginx-s3-gateway needs template hacks for the `bigdata-imgs/` prefix. The Python proxy fulfills the user's actual choice ("SigV4 signing, bucket stays private") and is unit-testable. The front-end nginx layer is unchanged, so the request path is still `frontend nginx → assets-svc → (signing proxy) → S3`.
- **Spec §8.2 said "read AdCreative.content".** Simplified to: backend derives URLs from `ad_id` by naming convention (`ad_id` is already returned by `selectActiveCampaignsWithAdvertiser`). No MongoDB cross-query needed.

---

## File Structure

**New (asset-gen):**
- `db-course-asset-gen/asset_paths.py` — pure functions: derive S3 keys & local filenames from ad_id / image_url.
- `db-course-asset-gen/image_convert.py` — PNG→JPG (Pillow, q=88).
- `db-course-asset-gen/s3_uploader.py` — boto3 path-style uploader (SigV4).
- `db-course-asset-gen/ad_generate.py` — generate 23 ad banners driven by `ad_creatives.jsonl`.
- `db-course-asset-gen/video_generate.py` — generate 28 promo videos driven by jsonl.
- `db-course-asset-gen/advertiser_cuisine.py` — advertiser_id → cuisine mapping (from chains.yml).
- `db-course-asset-gen/pipeline.py` — top-level orchestrator (Job entrypoint).
- `db-course-asset-gen/tests/test_*.py` — unit tests for the above.
- `db-course-asset-gen/Dockerfile` — runtime image.

**New (infra):**
- `deploy/k8s/s3-gateway/assets-server-s3.yaml` — Python signing-proxy Deployment+Service+ConfigMap (replaces PVC nginx).
- `deploy/k8s/s3-gateway/Dockerfile.proxy` — proxy image.
- `deploy/k8s/asset-gen-job.yaml` — generation Job.
- `scripts/migrate-menu-image-jpg.sql` — DB suffix migration.

**Modified:**
- `db-course-asset-gen/batch_generate.py` — full-quantity dishes, filename from image_url stem, JPG+upload.
- `db-course-asset-gen/comfyui_client.py` — `download_image` returns bytes option for in-memory convert.
- `db-course-asset-gen/config.yaml` — add s3 section.
- `db-course-asset-gen/pyproject.toml` — add boto3, pillow, starlette, uvicorn, pytest.
- `db-course-dining/src/main/java/.../vo/AdBannerVO.java` — add videoUrl.
- `db-course-dining/src/main/java/.../service/impl/HomePageServiceImpl.java` — derive image_url/video_url.
- `db-course-dining-frontend/src/components/AdBanner.vue` — video player.
- `scripts/data-generator/seed_sql/ad_creatives.jsonl` — `.png`→`.jpg` for image urls.
- `scripts/data-generator/seed/dishes/*.yml` — `.png`→`.jpg` (12 files).

---

## Conventions (referenced by all tasks)

- **S3 endpoint config** (verified working): `endpoint=http://s3.sspucloudstor.com:30480`, `bucket=s3`, `access_key=s3test`, `secret=s3tests3test`, `region=us-east-1`, path-style, SigV4.
- **ad_id format**: `ad_adv_{adv:08d}_camp_{camp:08d}` (e.g. `ad_adv_00000001_camp_00000001`).
- **Key layout under `bigdata-imgs/`**:
  - dish: `img/dish/{stem}.jpg` where stem = `Path(image_url).stem` (e.g. `cantonese-01`)
  - restaurant: `img/restaurant/{stem}.jpg`
  - ad image: `img/ad/{ad_id}_banner.jpg`
  - ad video: `video/ad/{ad_id}_promo.mp4`
- **Local WSL CANNOT reach S3** — every S3-touching verification step runs via `kubectl exec` in-cluster or in the Job.

---

## Phase 1 — asset-gen testable pure modules (TDD)

### Task 1: `asset_paths.py` — S3 key & filename derivation

**Files:**
- Create: `db-course-asset-gen/asset_paths.py`
- Test: `db-course-asset-gen/tests/test_asset_paths.py`

- [ ] **Step 1: Write the failing test**

```python
# db-course-asset-gen/tests/test_asset_paths.py
from asset_paths import (
    dish_s3_key, dish_filename, ad_image_s3_key, ad_video_s3_key,
    restaurant_s3_key, public_url_to_stem,
)

def test_dish_filename_from_image_url():
    assert dish_filename("/img/dish/cantonese-01.png") == "cantonese-01"

def test_dish_s3_key_jpg():
    assert dish_s3_key("/img/dish/cantonese-01.png") == "img/dish/cantonese-01.jpg"

def test_dish_s3_key_already_jpg():
    assert dish_s3_key("/img/dish/cantonese-01.jpg") == "img/dish/cantonese-01.jpg"

def test_ad_image_s3_key():
    aid = "ad_adv_00000001_camp_00000001"
    assert ad_image_s3_key(aid) == "img/ad/ad_adv_00000001_camp_00000001_banner.jpg"

def test_ad_video_s3_key():
    aid = "ad_adv_00000002_camp_00000003"
    assert ad_video_s3_key(aid) == "video/ad/ad_adv_00000002_camp_00000003_promo.mp4"

def test_restaurant_s3_key():
    assert restaurant_s3_key("restaurant_cantonese_01.png") == "img/restaurant/restaurant_cantonese_01.jpg"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd db-course-asset-gen && python -m pytest tests/test_asset_paths.py -v`
Expected: FAIL (ModuleNotFoundError: asset_paths)

- [ ] **Step 3: Implement**

```python
# db-course-asset-gen/asset_paths.py
"""Derive S3 object keys and local filenames from DB paths / ad_ids.

All keys are relative to the bigdata-imgs/ prefix (caller prepends it).
Images are normalized to .jpg; videos stay .mp4.
"""
from pathlib import Path

PREFIX = "bigdata-imgs"


def public_url_to_stem(image_url: str) -> str:
    """'/img/dish/cantonese-01.png' -> 'cantonese-01'."""
    return Path(image_url).stem


def _to_jpg(key: str) -> str:
    p = Path(key)
    return str(p.with_suffix(".jpg")).replace("\\", "/")


def dish_filename(image_url: str) -> str:
    return public_url_to_stem(image_url)


def dish_s3_key(image_url: str) -> str:
    """'/img/dish/cantonese-01.png' -> 'img/dish/cantonese-01.jpg'."""
    stem = public_url_to_stem(image_url)
    return f"img/dish/{stem}.jpg"


def restaurant_s3_key(image_url_or_name: str) -> str:
    """'restaurant_cantonese_01.png' -> 'img/restaurant/restaurant_cantonese_01.jpg'."""
    stem = Path(image_url_or_name).stem
    return f"img/restaurant/{stem}.jpg"


def ad_image_s3_key(ad_id: str) -> str:
    return f"img/ad/{ad_id}_banner.jpg"


def ad_video_s3_key(ad_id: str) -> str:
    return f"video/ad/{ad_id}_promo.mp4"


def full_key(rel_key: str) -> str:
    """Prepend the bigdata-imgs prefix."""
    return f"{PREFIX}/{rel_key}"
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd db-course-asset-gen && python -m pytest tests/test_asset_paths.py -v`
Expected: PASS (6 passed)

- [ ] **Step 5: Commit**

```bash
git add db-course-asset-gen/asset_paths.py db-course-asset-gen/tests/test_asset_paths.py
git commit -m "feat(asset-gen): add asset_paths for S3 key/filename derivation"
```

---

### Task 2: `image_convert.py` — PNG→JPG

**Files:**
- Create: `db-course-asset-gen/image_convert.py`
- Test: `db-course-asset-gen/tests/test_image_convert.py`

- [ ] **Step 1: Write the failing test**

```python
# db-course-asset-gen/tests/test_image_convert.py
from pathlib import Path
from PIL import Image
from image_convert import png_bytes_to_jpg, convert_file_to_jpg_bytes


def _make_png(path: Path):
    Image.new("RGB", (64, 64), (255, 0, 0)).save(path, "PNG")


def test_png_bytes_to_jpg_returns_jpeg(tmp_path):
    src = tmp_path / "x.png"
    _make_png(src)
    jpg = png_bytes_to_jpg(src.read_bytes(), quality=88)
    assert Image.open(__import__("io").BytesIO(jpg)).format == "JPEG"


def test_convert_file_to_jpg_bytes(tmp_path):
    src = tmp_path / "y.png"
    _make_png(src)
    out = convert_file_to_jpg_bytes(src, quality=88)
    assert out[:3] == b"\xff\xd8\xff"  # JPEG SOI magic
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd db-course-asset-gen && python -m pytest tests/test_image_convert.py -v`
Expected: FAIL (ModuleNotFoundError)

- [ ] **Step 3: Implement**

```python
# db-course-asset-gen/image_convert.py
"""Convert ComfyUI PNG output to JPEG for bandwidth savings."""
import io
from pathlib import Path

from PIL import Image


def png_bytes_to_jpg(png_bytes: bytes, quality: int = 88) -> bytes:
    img = Image.open(io.BytesIO(png_bytes))
    if img.mode in ("RGBA", "P"):
        bg = Image.new("RGB", img.size, (255, 255, 255))
        if img.mode == "P":
            img = img.convert("RGBA")
        bg.paste(img, mask=img.split()[-1] if img.mode == "RGBA" else None)
        img = bg
    elif img.mode != "RGB":
        img = img.convert("RGB")
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=quality, optimize=True)
    return buf.getvalue()


def convert_file_to_jpg_bytes(path: str | Path, quality: int = 88) -> bytes:
    return png_bytes_to_jpg(Path(path).read_bytes(), quality=quality)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd db-course-asset-gen && python -m pytest tests/test_image_convert.py -v`
Expected: PASS (2 passed). Add `pillow` to pyproject (Task 8 batch), but install locally now: `pip install pillow`.

- [ ] **Step 5: Commit**

```bash
git add db-course-asset-gen/image_convert.py db-course-asset-gen/tests/test_image_convert.py
git commit -m "feat(asset-gen): add PNG->JPG converter"
```

---

### Task 3: `s3_uploader.py` — boto3 uploader

**Files:**
- Create: `db-course-asset-gen/s3_uploader.py`
- Test: `db-course-asset-gen/tests/test_s3_uploader.py`

- [ ] **Step 1: Write the failing test** (mock boto3; no real S3 needed)

```python
# db-course-asset-gen/tests/test_s3_uploader.py
from unittest.mock import MagicMock, patch
from s3_uploader import S3Uploader


def _cfg():
    return dict(endpoint="http://s3:30480", bucket="s3", access_key="k", secret_key="s", region="us-east-1")


def test_put_jpg_sets_content_type_and_prefix():
    with patch("s3_uploader.boto3") as mboto:
        client = MagicMock()
        mboto.client.return_value = client
        up = S3Uploader(**_cfg())
        up.put_image("img/dish/cantonese-01.jpg", b"\xff\xd8\xffdata")
        args, kwargs = client.put_object.call_args
        assert kwargs["Bucket"] == "s3"
        assert kwargs["Key"] == "bigdata-imgs/img/dish/cantonese-01.jpg"
        assert kwargs["ContentType"] == "image/jpeg"
        assert "immutable" in kwargs["CacheControl"]


def test_put_video_sets_mp4_content_type():
    with patch("s3_uploader.boto3") as mboto:
        client = MagicMock()
        mboto.client.return_value = client
        up = S3Uploader(**_cfg())
        up.put_video("video/ad/ad_adv_00000001_camp_00000001_promo.mp4", b"MP4DATA")
        kwargs = client.put_object.call_args.kwargs
        assert kwargs["ContentType"] == "video/mp4"
        assert kwargs["Key"] == "bigdata-imgs/video/ad/ad_adv_00000001_camp_00000001_promo.mp4"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd db-course-asset-gen && python -m pytest tests/test_s3_uploader.py -v`
Expected: FAIL (ModuleNotFoundError)

- [ ] **Step 3: Implement**

```python
# db-course-asset-gen/s3_uploader.py
"""boto3 path-style S3 uploader (SigV4). Bucket is shared 's3'; prefix 'bigdata-imgs/'."""
import boto3
from botocore.client import Config

from asset_paths import full_key

CACHE = "public, max-age=2592000, immutable"


class S3Uploader:
    def __init__(self, endpoint: str, bucket: str, access_key: str, secret_key: str, region: str = "us-east-1"):
        self.bucket = bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
            region_name=region,
        )

    def _put(self, rel_key: str, data: bytes, content_type: str):
        return self.client.put_object(
            Bucket=self.bucket,
            Key=full_key(rel_key),
            Body=data,
            ContentType=content_type,
            CacheControl=CACHE,
        )

    def put_image(self, rel_key: str, jpg_bytes: bytes):
        return self._put(rel_key, jpg_bytes, "image/jpeg")

    def put_video(self, rel_key: str, mp4_bytes: bytes):
        return self._put(rel_key, mp4_bytes, "video/mp4")

    def exists(self, rel_key: str) -> bool:
        from botocore.exceptions import ClientError
        try:
            self.client.head_object(Bucket=self.bucket, Key=full_key(rel_key))
            return True
        except ClientError:
            return False

    @classmethod
    def from_env(cls):
        import os
        return cls(
            endpoint=os.environ["S3_ENDPOINT"],
            bucket=os.environ.get("S3_BUCKET", "s3"),
            access_key=os.environ["S3_ACCESS_KEY_ID"],
            secret_key=os.environ["S3_SECRET_ACCESS_KEY"],
            region=os.environ.get("S3_REGION", "us-east-1"),
        )
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd db-course-asset-gen && pip install boto3 && python -m pytest tests/test_s3_uploader.py -v`
Expected: PASS (2 passed)

- [ ] **Step 5: Commit**

```bash
git add db-course-asset-gen/s3_uploader.py db-course-asset-gen/tests/test_s3_uploader.py
git commit -m "feat(asset-gen): add boto3 S3 uploader (SigV4, bigdata-imgs prefix)"
```

---

## Phase 2 — asset-gen generation drivers

### Task 4: `batch_generate.py` — full-quantity dishes, JPG+upload

**Files:**
- Modify: `db-course-asset-gen/batch_generate.py` (replace `generate_all_dishes`, lines ~48-116)

- [ ] **Step 1: Refactor `generate_all_dishes`** to (a) iterate ALL dishes (no `[:count]`), (b) filename from `image_url` stem, (c) convert PNG→JPG and upload.

Replace the body of `generate_all_dishes` (and remove the now-unused `per_frontend`/`per_other`/`FRONTEND_CUISINES` usage inside it) with:

```python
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
    # Dedup by image_url so each DB path gets exactly one image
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
```

Also remove the `--per-frontend`/`--per-other` CLI args' usage in `main()` (replace with `--limit` smoke-test flag). Keep `generate_all_ads`/`generate_all_restaurants` for now but they'll be superseded by Task 5/6; leave them in place.

- [ ] **Step 2: Smoke test (1 cuisine, limit 2)** — run in-cluster (S3 reachable). From local WSL you can run the ComfyUI call but NOT the S3 upload. So test generation-only locally first:

Run: `cd db-course-asset-gen && python -c "import batch_generate as b; cfg=b.load_config(); b.generate_all_dishes(cfg, uploader=None, limit=2)"`
Expected: 2 PNGs in `output/dishes/` named by stem (e.g. `sichuan-01.png`), no errors. (Confirms filename-from-stem works.)

- [ ] **Step 3: Commit**

```bash
git add db-course-asset-gen/batch_generate.py
git commit -m "feat(asset-gen): full-quantity dish gen, filename from image_url, JPG+upload"
```

---

### Task 5: `ad_generate.py` — 23 ad banners from jsonl

**Files:**
- Create: `db-course-asset-gen/ad_generate.py`

- [ ] **Step 1: Implement**

```python
# db-course-asset-gen/ad_generate.py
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
from prompts.ad_prompts import AD_STYLES, CUISINE_EN

console = Console()


def load_image_ads(jsonl_path: str | Path) -> list[dict]:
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


def ad_prompt(ad: dict) -> str:
    """Build an English ad-banner prompt from the ad title + text."""
    title = ad.get("title", "")
    text = ad.get("content", {}).get("text", "")
    # Use cuisine_en from advertiser mapping if available; else generic
    tmpl = random.choice(AD_STYLES)
    return tmpl.format(name=title[:40], cuisine="Chinese restaurant", dish=text[:40])


def generate_ad_images(config, jsonl_path, uploader=None):
    client = ComfyUIClient(
        base_url=config["comfyui"]["url"],
        timeout=config["comfyui"]["timeout"],
        poll_interval=config["comfyui"]["poll_interval"],
    )
    tmp_dir = Path(config["paths"]["output_ads"])
    tmp_dir.mkdir(parents=True, exist_ok=True)
    workflow_path = config["workflows"]["ad_banner"]
    ad_cfg = config["generation"]["ad_banner"]

    ads = load_image_ads(jsonl_path)
    console.print(f"[bold]Ad banners (image): {len(ads)}[/bold]")
    results, errors = [], []
    with Progress(SpinnerColumn(), TextColumn("{task.description}"), BarColumn(),
                  TaskProgressColumn(), console=console) as prog:
        pt = prog.add_task("Ad banners", total=len(ads))
        for ad in ads:
            ad_id = ad["ad_id"]
            prompt = ad_prompt(ad)
            seed = random.randint(0, 2**32 - 1)
            stem = f"{ad_id}_banner"
            try:
                paths = client.generate(
                    workflow_path=workflow_path, prompt=prompt, output_dir=tmp_dir,
                    seed=seed, width=ad_cfg["width"], height=ad_cfg["height"],
                    filename_prefix=stem, output_name=stem,
                )
                jpg = convert_file_to_jpg_bytes(paths[0], quality=config.get("jpg_quality", 88))
                if uploader:
                    uploader.put_image(ad_image_s3_key(ad_id), jpg)
                results.append(ad_id)
            except Exception as e:
                errors.append({"ad_id": ad_id, "error": str(e)})
                console.print(f"[red]ERR {ad_id}: {e}[/red]")
            prog.advance(pt)
    console.print(f"[green]Ads: {len(results)} ok, {len(errors)} err[/green]")
    client.close()
    return results, errors
```

- [ ] **Step 2: Smoke test** (ComfyUI call only, no upload):

Run: `cd db-course-asset-gen && python -c "import ad_generate as a, batch_generate as b; cfg=b.load_config(); a.generate_ad_images(cfg, '../scripts/data-generator/seed_sql/ad_creatives.jsonl', uploader=None)"`
Expected: progresses through 23 ad ids, JPG files appear in `output/ads/` named `ad_adv_..._banner.png` (converted in-memory). Confirm count of type=image is 23: `python -c "import ad_generate as a; print(len(a.load_image_ads('../scripts/data-generator/seed_sql/ad_creatives.jsonl')))"` → 23.

- [ ] **Step 3: Commit**

```bash
git add db-course-asset-gen/ad_generate.py
git commit -m "feat(asset-gen): jsonl-driven ad banner generation"
```

---

### Task 6: `advertiser_cuisine.py` — advertiser_id → cuisine

**Files:**
- Create: `db-course-asset-gen/advertiser_cuisine.py`
- Test: `db-course-asset-gen/tests/test_advertiser_cuisine.py`

- [ ] **Step 1: Inspect chains.yml structure**

Run: `cd db-course-asset-gen && head -40 ../scripts/data-generator/seed/restaurants/chains.yml`
Confirm the field names for advertiser_id and cuisine (expected: each brand has an `advertiser_id`-like field and a `cuisine` field — record the exact keys).

- [ ] **Step 2: Write failing test** (adjust field names per Step 1)

```python
# db-course-asset-gen/tests/test_advertiser_cuisine.py
from advertiser_cuisine import build_map, cuisine_for


SAMPLE = """
brands:
  - brand: 海底捞
    advertiser_id: adv_00000001
    cuisine: 火锅
  - brand: 呷哺呷哺
    advertiser_id: adv_00000002
    cuisine: 火锅
"""

def test_build_map_and_lookup(tmp_path):
    f = tmp_path / "chains.yml"
    f.write_text(SAMPLE)
    m = build_map(str(f))
    assert cuisine_for(m, "adv_00000001") == "火锅"
    assert cuisine_for(m, "adv_99999999") is None
```

(Adjust the YAML structure in SAMPLE and the parser to match the real chains.yml field names found in Step 1. If chains.yml uses a different advertiser id mapping, fall back to indexing by order: advertiser N → Nth brand's cuisine.)

- [ ] **Step 3: Run test → FAIL, then implement**

```python
# db-course-asset-gen/advertiser_cuisine.py
"""Map advertiser_id -> cuisine for video material selection."""
import yaml


def build_map(chains_yml_path: str) -> dict[str, str]:
    with open(chains_yml_path, encoding="utf-8") as f:
        data = yaml.safe_load(f)
    m = {}
    # If the file is a dict with a brands list:
    brands = data.get("brands") or data.get("chains") or data if isinstance(data, list) else data.get("brands", [])
    for b in brands:
        aid = b.get("advertiser_id")
        cuisine = b.get("cuisine")
        if aid and cuisine:
            m[aid] = cuisine
    return m


def cuisine_for(mapping: dict[str, str], advertiser_id: str):
    return mapping.get(advertiser_id)
```

Run: `cd db-course-asset-gen && python -m pytest tests/test_advertiser_cuisine.py -v` → PASS.

- [ ] **Step 4: Commit**

```bash
git add db-course-asset-gen/advertiser_cuisine.py db-course-asset-gen/tests/test_advertiser_cuisine.py
git commit -m "feat(asset-gen): advertiser->cuisine mapping"
```

---

### Task 7: `video_generate.py` — 28 promo videos from jsonl

**Files:**
- Create: `db-course-asset-gen/video_generate.py`

- [ ] **Step 1: Implement**

```python
# db-course-asset-gen/video_generate.py
"""Generate {ad_id}_promo.mp4 for each type=video ad.
Each video = the ad's representative image xfade with 2-3 dish images of the brand's cuisine."""
import json
import random
from pathlib import Path

from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn, TaskProgressColumn

from comfyui_client import ComfyUIClient
from asset_paths import ad_video_s3_key
from video_maker import create_slideshow, create_ken_burns
from advertiser_cuisine import build_map, cuisine_for
from prompts.ad_prompts import AD_STYLES, FEATURED_DISH_EN, CUISINE_EN

console = Console()


def load_video_ads(jsonl_path: str | Path) -> list[dict]:
    ads = []
    with open(jsonl_path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            if d.get("content", {}).get("type") == "video":
                ads.append(d)
    return ads


def _dish_images_for(cuisine: str, dish_png_dir: Path, n: int = 3) -> list[Path]:
    """Pick up to n generated dish PNGs of the given cuisine as video filler."""
    # dish files are named {slug}-NN.png; reuse CUISINE_EN lower as a loose match
    slug = CUISINE_EN.get(cuisine, "").lower().replace(" ", "_")
    cands = sorted(dish_png_dir.glob(f"{slug}-*.png")) if slug else []
    # also try english cuisine prefixes already used by batch_generate (sichuan, hotpot, ...)
    return cands[:n] if cands else []


def generate_ad_videos(config, jsonl_path, chains_yml, uploader=None):
    client = ComfyUIClient(
        base_url=config["comfyui"]["url"], timeout=config["comfyui"]["timeout"],
        poll_interval=config["comfyui"]["poll_interval"])
    tmp_dir = Path(config["paths"]["output_videos"])
    tmp_dir.mkdir(parents=True, exist_ok=True)
    dish_png_dir = Path(config["paths"]["output_dishes"])
    workflow_path = config["workflows"]["ad_banner"]
    ad_cfg = config["generation"]["ad_banner"]
    vcfg = config.get("video", {})

    cmap = build_map(chains_yml)
    ads = load_video_ads(jsonl_path)
    console.print(f"[bold]Ad videos: {len(ads)}[/bold]")
    results, errors = [], []
    with Progress(SpinnerColumn(), TextColumn("{task.description}"), BarColumn(),
                  TaskProgressColumn(), console=console) as prog:
        pt = prog.add_task("Ad videos", total=len(ads))
        for ad in ads:
            ad_id = ad["ad_id"]
            try:
                # 1) representative image
                prompt = random.choice(AD_STYLES).format(
                    name=ad.get("title", "")[:40], cuisine="Chinese restaurant",
                    dish=ad.get("content", {}).get("text", "")[:40])
                seed = random.randint(0, 2**32 - 1)
                rep_paths = client.generate(
                    workflow_path=workflow_path, prompt=prompt, output_dir=tmp_dir,
                    seed=seed, width=ad_cfg["width"], height=ad_cfg["height"],
                    filename_prefix=f"{ad_id}_rep", output_name=f"{ad_id}_rep")
                rep = rep_paths[0]
                # 2) gather filler dish images by cuisine
                cuisine = cuisine_for(cmap, ad.get("advertiser_id", ""))
                fillers = _dish_images_for(cuisine, dish_png_dir, n=3)
                imgs = [rep] + fillers
                out = tmp_dir / f"{ad_id}_promo.mp4"
                if len(imgs) >= 2:
                    create_slideshow(imgs, out, fps=vcfg.get("fps", 24),
                                     duration_per_image=vcfg.get("duration_per_image", 3.0),
                                     crossfade=vcfg.get("crossfade", 0.5),
                                     resolution=vcfg.get("resolution", "1280x720"))
                else:
                    create_ken_burns(rep, out, duration=vcfg.get("duration_per_image", 3.0) * 3,
                                     resolution=vcfg.get("resolution", "1280x720"))
                if uploader:
                    uploader.put_video(ad_video_s3_key(ad_id), out.read_bytes())
                results.append(ad_id)
            except Exception as e:
                errors.append({"ad_id": ad_id, "error": str(e)})
                console.print(f"[red]ERR video {ad_id}: {e}[/red]")
            prog.advance(pt)
    console.print(f"[green]Videos: {len(results)} ok, {len(errors)} err[/green]")
    client.close()
    return results, errors
```

- [ ] **Step 2: Smoke test** — ffmpeg must be installed. Run: `which ffmpeg || sudo apt-get install -y ffmpeg` (or in the container image). Then a single-video smoke:

Run: `cd db-course-asset-gen && python -c "import video_generate as v; print(len(v.load_video_ads('../scripts/data-generator/seed_sql/ad_creatives.jsonl')))"` → 28.

- [ ] **Step 3: Commit**

```bash
git add db-course-asset-gen/video_generate.py
git commit -m "feat(asset-gen): jsonl-driven ad promo video generation"
```

---

## Phase 3 — orchestration + image

### Task 8: `pipeline.py` orchestrator + config + deps

**Files:**
- Create: `db-course-asset-gen/pipeline.py`
- Modify: `db-course-asset-gen/config.yaml` (add `s3` + `jpg_quality` + jsonl/chains paths)
- Modify: `db-course-asset-gen/pyproject.toml` (deps)

- [ ] **Step 1: Add config sections**

Append/merge into `db-course-asset-gen/config.yaml`:

```yaml
jpg_quality: 88

s3:
  # Credentials injected via env in K8s; these are local/dev fallbacks (no real access from WSL)
  endpoint: "http://s3.sspucloudstor.com:30480"
  bucket: "s3"
  region: "us-east-1"

paths:
  ad_creatives_jsonl: "../scripts/data-generator/seed_sql/ad_creatives.jsonl"
  chains_yml: "../scripts/data-generator/seed/restaurants/chains.yml"
```

- [ ] **Step 2: Implement pipeline.py**

```python
# db-course-asset-gen/pipeline.py
"""Top-level entrypoint for the K8s generation Job.
Order: dishes -> restaurants(upload only) -> ad images -> ad videos.
Each generated asset is converted to JPG and uploaded to S3 in-step.
"""
import argparse
import os
import sys

import yaml
from rich.console import Console

console = Console()


def load_config(path="config.yaml"):
    with open(path) as f:
        return yaml.safe_load(f)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.yaml")
    ap.add_argument("--only", choices=["dishes", "restaurants", "ads", "videos"], action="append")
    ap.add_argument("--limit", type=int, default=None, help="smoke-test: cap dish count")
    ap.add_argument("--no-upload", action="store_true", help="generate only, skip S3 upload")
    args = ap.parse_args()

    cfg = load_config(args.config)
    do = args.only or ["dishes", "restaurants", "ads", "videos"]

    uploader = None
    if not args.no_upload:
        from s3_uploader import S3Uploader
        uploader = S3Uploader.from_env()
        console.print(f"[green]S3 uploader ready: {uploader.bucket} @ {os.environ.get('S3_ENDPOINT')}[/green]")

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


def upload_existing_restaurants(cfg, uploader):
    """Upload the 36 pre-generated restaurant PNGs (converted to JPG) under img/restaurant/."""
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


if __name__ == "__main__":
    main()
```

- [ ] **Step 3: Update pyproject.toml deps**

```toml
dependencies = [
    "httpx>=0.27",
    "pyyaml>=6.0",
    "ffmpeg-python>=0.2",
    "rich>=13.0",
    "boto3>=1.34",
    "pillow>=10.0",
]

[project.optional-dependencies]
dev = ["pytest>=8.0"]
proxy = ["starlette>=0.37", "uvicorn>=0.30"]
```

- [ ] **Step 4: Run all unit tests**

Run: `cd db-course-asset-gen && python -m pytest -v`
Expected: all tests PASS.

- [ ] **Step 5: Commit**

```bash
git add db-course-asset-gen/pipeline.py db-course-asset-gen/config.yaml db-course-asset-gen/pyproject.toml
git commit -m "feat(asset-gen): pipeline orchestrator + s3 config + deps"
```

---

### Task 9: Dockerfile + build & push image

**Files:**
- Create: `db-course-asset-gen/Dockerfile`

- [ ] **Step 1: Write Dockerfile**

```dockerfile
# db-course-asset-gen/Dockerfile
FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml ./
RUN pip install --no-cache-dir httpx pyyaml ffmpeg-python rich boto3 pillow

COPY . .

ENTRYPOINT ["python", "pipeline.py"]
```

- [ ] **Step 2: Build & push to harbor** (run where docker + harbor creds available)

```bash
cd db-course-asset-gen
docker build -t harbor.bbt.sspu.edu.cn/sspu/asset-gen:1.0.0 .
docker push harbor.bbt.sspu.edu.cn/sspu/asset-gen:1.0.0
```
Expected: image pushed. (If local docker can't reach harbor, build inside a pod or use `docker save | kubectl cp` — record whichever works.)

- [ ] **Step 3: Commit**

```bash
git add db-course-asset-gen/Dockerfile
git commit -m "feat(asset-gen): runtime Dockerfile (ffmpeg + deps)"
```

---

## Phase 4 — DB / seed JPG migration

### Task 10: `t_menu_item` suffix `.png`→`.jpg`

**Files:**
- Create: `scripts/migrate-menu-image-jpg.sql`

- [ ] **Step 1: Count before**

Run (in-cluster via a mysql client pod, or `kubectl exec mysql-0 -- mysql`):
```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk exec mysql-0 -- sh -c \
  'mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE" -e "SELECT COUNT(*) AS png_rows FROM t_menu_item WHERE image_url LIKE '"'"'%.png'"'"';"'
```
Record the count (expected ~100k+).

- [ ] **Step 2: Write migration SQL**

```sql
-- scripts/migrate-menu-image-jpg.sql
-- Idempotent: only rewrites .png suffix to .jpg
UPDATE t_menu_item
SET image_url = CONCAT(SUBSTRING(image_url, 1, CHAR_LENGTH(image_url) - 4), '.jpg')
WHERE image_url LIKE '%.png';
```

- [ ] **Step 3: Run migration + verify**

Run the UPDATE in-cluster, then verify zero `.png` remain and `.jpg` count matches Step 1.
Expected: `SELECT COUNT(*) FROM t_menu_item WHERE image_url LIKE '%.png'` → 0; `.jpg` count == prior `.png` count.

- [ ] **Step 4: Commit**

```bash
git add scripts/migrate-menu-image-jpg.sql
git commit -m "feat(scripts): migrate t_menu_item image_url png->jpg"
```

---

### Task 11: `ad_creatives.jsonl` `.png`→`.jpg` + re-import MongoDB

**Files:**
- Modify: `scripts/data-generator/seed_sql/ad_creatives.jsonl` (image urls only)

- [ ] **Step 1: Rewrite image URLs in jsonl**

Run:
```bash
cd /home/xmg333/db-course
python3 - <<'PY'
import json
p="scripts/data-generator/seed_sql/ad_creatives.jsonl"
out=[]
changed=0
for line in open(p,encoding="utf-8"):
    line=line.strip()
    if not line: continue
    d=json.loads(line)
    for img in d.get("content",{}).get("images",[]) or []:
        u=img.get("url","")
        if u.endswith(".png"):
            img["url"]=u[:-4]+".jpg"; changed+=1
    out.append(json.dumps(d,ensure_ascii=False))
open(p,"w",encoding="utf-8").write("\n".join(out)+"\n")
print("rewrote",changed,"image urls to jpg")
PY
```
Expected: `rewrote 23 image urls to jpg`.

- [ ] **Step 2: Re-import to MongoDB** — the ad_creatives collection needs the new urls. Find the existing import path:

Run: `grep -rl "ad_creatives" scripts/data-generator/*.js | head` to find the loader, then re-run it against MongoDB (in-cluster). If no loader exists, do a direct `mongoimport`:
```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk exec mongodb-0 -- mongoimport --db <dbname> --collection ad_creatives --type json --drop --file /dev/stdin < scripts/data-generator/seed_sql/ad_creatives.jsonl
```
(Confirm db name first via `kubectl exec mongodb-0 -- env | grep MONGO`.)

- [ ] **Step 3: Verify** — query MongoDB for one image ad, confirm `content.images[0].url` ends `.jpg`.

- [ ] **Step 4: Commit**

```bash
git add scripts/data-generator/seed_sql/ad_creatives.jsonl
git commit -m "feat(seed): ad_creatives image urls png->jpg"
```

---

### Task 12: seed yml `.png`→`.jpg`

**Files:**
- Modify: `scripts/data-generator/seed/dishes/*.yml` (12 files)

- [ ] **Step 1: Rewrite**

Run:
```bash
cd /home/xmg333/db-course
python3 - <<'PY'
import glob, re
n=0
for f in glob.glob("scripts/data-generator/seed/dishes/*.yml"):
    s=open(f,encoding="utf-8").read()
    s2=re.sub(r"(image_url:\s*.*?)\.png\b", r"\1.jpg", s)
    if s2!=s:
        open(f,"w",encoding="utf-8").write(s2); n+=1
print("updated",n,"yml files")
PY
```
Expected: `updated 12 yml files`.

- [ ] **Step 2: Verify** — `grep -L "\.png" scripts/data-generator/seed/dishes/*.yml` lists files with no png (should be all 12); sample one: `grep image_url scripts/data-generator/seed/dishes/cantonese.yml | head -3`.

- [ ] **Step 3: Commit**

```bash
git add scripts/data-generator/seed/dishes/*.yml
git commit -m "feat(seed): dish image_url png->jpg across cuisines"
```

---

## Phase 5 — K8s Job: run generation

### Task 13: Secret + Job manifest + run

**Files:**
- Create: `deploy/k8s/asset-gen-job.yaml`

- [ ] **Step 1: Create S3 creds Secret**

```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk create secret generic s3-creds \
  --from-literal=S3_ACCESS_KEY_ID=s3test \
  --from-literal=S3_SECRET_ACCESS_KEY=s3tests3test \
  --from-literal=S3_ENDPOINT=http://s3.sspucloudstor.com:30480 \
  --from-literal=S3_BUCKET=s3 \
  --from-literal=S3_REGION=us-east-1 \
  --dry-run=client -o yaml | kubectl -n bigdata-infra-mxk apply -f -
```

- [ ] **Step 2: Write Job manifest**

```yaml
# deploy/k8s/asset-gen-job.yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: asset-gen
  namespace: bigdata-infra-mxk
spec:
  backoffLimit: 2
  template:
    spec:
      restartPolicy: OnFailure
      containers:
      - name: asset-gen
        image: harbor.bbt.sspu.edu.cn/sspu/asset-gen:1.0.0
        imagePullPolicy: IfNotPresent
        envFrom:
        - secretRef:
            name: s3-creds
        args: ["--config", "config.yaml"]
        resources:
          requests: {cpu: "1", memory: "2Gi"}
          limits: {cpu: "2", memory: "4Gi"}
```

- [ ] **Step 3: Run & stream logs**

```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk apply -f deploy/k8s/asset-gen-job.yaml
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk wait --for=condition=ready pod -l job-name=asset-gen --timeout=120s
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk logs -f job/asset-gen
```
Expected: progress through dishes (1490) → restaurants (36) → ads (23) → videos (28), ~2-3h, ending `Pipeline complete`. If errors, fix and re-apply (Job is idempotent on S3).

- [ ] **Step 4: Commit**

```bash
git add deploy/k8s/asset-gen-job.yaml
git commit -m "feat(deploy): asset-gen K8s Job"
```

---

### Task 14: Verify S3 object inventory

- [ ] **Step 1: Count objects per prefix** (in-cluster python pod, same pattern as s3probe)

```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk run verify --rm -i --restart=Never \
  --image=python:3.11-slim --command -- sh -c \
  'pip install -q -i https://pypi.tuna.tsinghua.edu.cn/simple boto3; python -' <<'PY'
import boto3, os
from botocore.client import Config
s3=boto3.client('s3',endpoint_url='http://s3.sspucloudstor.com:30480',
  aws_access_key_id='s3test',aws_secret_access_key='s3tests3test',
  config=Config(signature_version='s3v4',s3={'addressing_style':'path'}),region_name='us-east-1')
def count(p):
    n=0;k=None
    while True:
        args={'Bucket':'s3','Prefix':'bigdata-imgs/'+p}
        if k: args['ContinuationToken']=k
        r=s3.list_objects_v2(**args); n+=r.get('KeyCount',0)
        if not r.get('IsTruncated'): break
        k=r.get('NextContinuationToken')
    return n
for p in ['img/dish/','img/restaurant/','img/ad/','video/ad/']:
    print(p, count(p))
PY
```
Expected: `img/dish/ ~1490`, `img/restaurant/ 36`, `img/ad/ 23`, `video/ad/ 28`.

- [ ] **Step 2: Sample-download one of each** and confirm formats (JPEG magic / mp4).

---

## Phase 6 — SigV4 signing proxy (replaces assets-server)

### Task 15: Python S3 signing proxy

**Files:**
- Create: `deploy/k8s/s3-gateway/s3_proxy.py`
- Create: `deploy/k8s/s3-gateway/Dockerfile.proxy`
- Create: `deploy/k8s/s3-gateway/assets-server-s3.yaml`

- [ ] **Step 1: Write proxy**

```python
# deploy/k8s/s3-gateway/s3_proxy.py
"""Minimal SigV4 S3 signing proxy. Maps /img/* and /video/* to s3://s3/bigdata-imgs/*.
Run: uvicorn s3_proxy:app --host 0.0.0.0 --port 80"""
import os
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.responses import Response, PlainTextResponse
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

BUCKET = os.environ.get("S3_BUCKET", "s3")
PREFIX = "bigdata-imgs"
CT_MAP = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".mp4": "video/mp4", ".png": "image/png"}

_client = boto3.client("s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    aws_access_key_id=os.environ["S3_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["S3_SECRET_ACCESS_KEY"],
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    region_name=os.environ.get("S3_REGION", "us-east-1"))


async def fetch(request):
    rel = request["path"].lstrip("/")              # e.g. img/dish/cantonese-01.jpg
    key = f"{PREFIX}/{rel}"
    try:
        obj = _client.get_object(Bucket=BUCKET, Key=key)
    except ClientError as e:
        code = e.response["Error"]["Code"]
        status = 404 if code in ("NoSuchKey", "404") else 500
        return PlainTextResponse(f"S3 {code}", status_code=status)
    body = obj["Body"].read()
    ext = "." + key.rsplit(".", 1)[-1].lower() if "." in key else ""
    headers = {
        "Content-Type": CT_MAP.get(ext, obj.get("ContentType", "application/octet-stream")),
        "Cache-Control": "public, max-age=2592000, immutable",
        "Content-Length": str(len(body)),
    }
    return Response(body, status_code=200, headers=headers)


async def health(request):
    return PlainTextResponse("ok")


app = Starlette(routes=[
    Route("/img/{path:path}", fetch),
    Route("/video/{path:path}", fetch),
    Route("/health", health),
])
```

- [ ] **Step 2: Write proxy Dockerfile**

```dockerfile
# deploy/k8s/s3-gateway/Dockerfile.proxy
FROM python:3.11-slim
RUN pip install --no-cache-dir boto3 starlette uvicorn
WORKDIR /app
COPY s3_proxy.py .
EXPOSE 80
CMD ["uvicorn", "s3_proxy:app", "--host", "0.0.0.0", "--port", "80"]
```

- [ ] **Step 3: Build & push proxy image**

```bash
cd deploy/k8s/s3-gateway
docker build -f Dockerfile.proxy -t harbor.bbt.sspu.edu.cn/sspu/assets-s3-proxy:1.0.0 .
docker push harbor.bbt.sspu.edu.cn/sspu/assets-s3-proxy:1.0.0
```

- [ ] **Step 4: Write manifest** (replaces assets-server Deployment/Service; reuses s3-creds Secret)

```yaml
# deploy/k8s/s3-gateway/assets-server-s3.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: assets-server
  namespace: bigdata-infra-mxk
spec:
  replicas: 2
  selector: {matchLabels: {app: assets-server}}
  template:
    metadata: {labels: {app: assets-server}}
    spec:
      containers:
      - name: proxy
        image: harbor.bbt.sspu.edu.cn/sspu/assets-s3-proxy:1.0.0
        ports: [{containerPort: 80}]
        envFrom: [{secretRef: {name: s3-creds}}]
        readinessProbe: {httpGet: {path: /health, port: 80}, initialDelaySeconds: 3}
        livenessProbe: {httpGet: {path: /health, port: 80}, periodSeconds: 30}
        resources: {requests: {cpu: 100m, memory: 128Mi}, limits: {cpu: 500m, memory: 512Mi}}
---
apiVersion: v1
kind: Service
metadata:
  name: assets-svc
  namespace: bigdata-infra-mxk
spec:
  type: ClusterIP
  ports: [{name: http, port: 80, targetPort: 80}]
  selector: {app: assets-server}
```

- [ ] **Step 5: Commit**

```bash
git add deploy/k8s/s3-gateway/
git commit -m "feat(deploy): Python SigV4 S3 signing proxy replaces assets-server PVC"
```

---

### Task 16: Deploy proxy + verify

- [ ] **Step 1: Apply (overwrites helm-managed assets-server)**

```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk apply -f deploy/k8s/s3-gateway/assets-server-s3.yaml
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk rollout status deploy/assets-server
```
Expected: 2/2 ready. (Note: a subsequent `helm upgrade` with infra profile would revert this — sync the change to `assets-server.yaml` helm template as a follow-up if redeployed.)

- [ ] **Step 2: Verify fetch through the proxy** (in-cluster)

```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk exec data-gen -- node -e '
const http=require("http");
http.get("http://assets-svc/img/dish/cantonese-01.jpg",r=>{
  let d=0;r.on("data",c=>d+=c.length);r.on("end",()=>console.log("status",r.statusCode,"ctype",r.headers["content-type"],"bytes",d))
}).on("error",e=>console.log("ERR",e.message))'
```
Expected: `status 200 ctype image/jpeg bytes <200000-400000>`. Also test `/video/ad/ad_adv_00000002_camp_00000003_promo.mp4` → 200 video/mp4.

---

## Phase 7 — backend + frontend video

### Task 17: Backend `AdBannerVO.videoUrl` + derive URLs (TDD)

**Files:**
- Modify: `db-course-dining/src/main/java/com/db/course/dining/vo/AdBannerVO.java`
- Modify: `db-course-dining/src/main/java/com/db/course/dining/service/impl/HomePageServiceImpl.java`
- Test: `db-course-dining/src/test/java/com/db/course/dining/service/AdBannerUrlTest.java`

- [ ] **Step 1: Write failing test**

```java
// db-course-dining/src/test/java/com/db/course/dining/service/AdBannerUrlTest.java
package com.db.course.dining.service;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class AdBannerUrlTest {
    @Test
    void imageUrlDerivedFromAdId() {
        String aid = "ad_adv_00000001_camp_00000001";
        assertEquals("/img/ad/ad_adv_00000001_camp_00000001_banner.jpg",
            HomePageServiceImpl.imageUrlFor(aid));
    }

    @Test
    void videoUrlDerivedFromAdId() {
        String aid = "ad_adv_00000002_camp_00000003";
        assertEquals("/video/ad/ad_adv_00000002_camp_00000003_promo.mp4",
            HomePageServiceImpl.videoUrlFor(aid));
    }
}
```

- [ ] **Step 2: Run → FAIL** (`mvn test -pl db-course-dining -Dtest=AdBannerUrlTest`)

- [ ] **Step 3: Implement** — add to `HomePageServiceImpl`:

```java
public static String imageUrlFor(String adId) {
    return "/img/ad/" + adId + "_banner.jpg";
}
public static String videoUrlFor(String adId) {
    return "/video/ad/" + adId + "_promo.mp4";
}
```

And in `getActiveAds`, replace `vo.setImageUrl("");` with:
```java
String adId = (String) row.get("ad_id");
vo.setImageUrl(imageUrlFor(adId));
if ("video".equals(row.get("content_type"))) {
    vo.setVideoUrl(videoUrlFor(adId));
}
```

Add to `AdBannerVO.java`:
```java
@JsonProperty("video_url")
private String videoUrl;
```

- [ ] **Step 4: Run → PASS** (`mvn test -pl db-course-dining -Dtest=AdBannerUrlTest`)

- [ ] **Step 5: Commit**

```bash
git add db-course-dining/src/main/java/com/db/course/dining/vo/AdBannerVO.java \
        db-course-dining/src/main/java/com/db/course/dining/service/impl/HomePageServiceImpl.java \
        db-course-dining/src/test/java/com/db/course/dining/service/AdBannerUrlTest.java
git commit -m "feat(dining): derive ad image/video urls from ad_id (jpg)"
```

---

### Task 18: Frontend `AdBanner.vue` video player

**Files:**
- Modify: `db-course-dining-frontend/src/components/AdBanner.vue`

- [ ] **Step 1: Replace the `<el-image>` block** with a content_type branch:

Replace lines 14-24 (the `<div class="ad-image">...</div>` block) with:

```html
        <div class="ad-image">
          <video
            v-if="adData?.content_type === 'video'"
            :src="adData?.video_url"
            class="ad-img"
            muted
            autoplay
            loop
            playsinline
            preload="metadata"
          />
          <el-image
            v-else
            :src="adData?.image_url || '/img/ad/default.svg'"
            fit="cover"
            class="ad-img"
          >
            <template #error>
              <div class="ad-img-placeholder">&#127860;</div>
            </template>
          </el-image>
        </div>
```

Add to `<style scoped>` (video should fill like the image):
```css
.ad-image video.ad-img {
  width: 100%;
  height: 100%;
  object-fit: cover;
  border-radius: 8px;
}
```

- [ ] **Step 2: Verify build**

Run: `cd db-course-dining-frontend && npm run build`
Expected: build succeeds.

- [ ] **Step 3: Commit**

```bash
git add db-course-dining-frontend/src/components/AdBanner.vue
git commit -m "feat(dining-frontend): AdBanner renders <video> for video ads"
```

---

### Task 19: Frontend `RestaurantCard.vue` jpg suffix (and dish defaults)

**Files:**
- Modify: `db-course-dining-frontend/src/components/RestaurantCard.vue`
- Modify: `db-course-dining-frontend/src/components/MenuItemCard.vue`

- [ ] **Step 1: Inspect current suffixes**

Run: `grep -n "\.png" db-course-dining-frontend/src/components/RestaurantCard.vue db-course-dining-frontend/src/components/MenuItemCard.vue`

- [ ] **Step 2: Replace `.png` → `.jpg`** for the generated-image path templates (keep `.svg` fallbacks as-is). In RestaurantCard the cuisine-mapped path (e.g. `/img/restaurant/restaurant_hot_pot_${n}.png`) → `.jpg`; in MenuItemCard the `/img/dish/${slug}-${n}.png` → `.jpg`. Use the same regex approach:

```bash
cd /home/xmg333/db-course
sed -i -E 's#(/img/(restaurant|dish)/[^"`'\'']*?)\.png#\1.jpg#g' \
  db-course-dining-frontend/src/components/RestaurantCard.vue \
  db-course-dining-frontend/src/components/MenuItemCard.vue
```
Manually verify the diff (`git diff`) — keep `default.svg` untouched.

- [ ] **Step 3: Verify build** (`cd db-course-dining-frontend && npm run build`)

- [ ] **Step 4: Commit**

```bash
git add db-course-dining-frontend/src/components/RestaurantCard.vue db-course-dining-frontend/src/components/MenuItemCard.vue
git commit -m "feat(dining-frontend): restaurant/dish image paths to jpg"
```

---

## Phase 8 — end-to-end

### Task 20: Deploy backend+frontend and verify E2E

- [ ] **Step 1: Rebuild & roll dining-api + dining-frontend images** (via existing CI or manual `kubectl set image`), then roll:

```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk rollout restart deploy/dining-api deploy/dining-frontend
```

- [ ] **Step 2: Verify the homepage ad API returns image_url + video_url**

```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk exec data-gen -- node -e '
const http=require("http");
http.get("http://dining-api-svc:8080/api/v1/home/ads?limit=5",r=>{
  let b="";r.on("data",c=>b+=c);r.on("end",()=>{
    const ads=JSON.parse(b).data||JSON.parse(b);
    console.log(JSON.stringify(ads.slice(0,2),null,2));
  })}).on("error",e=>console.log("ERR",e.message))'
```
Expected: each ad has `image_url: "/img/ad/ad_adv_..._banner.jpg"`; video-type ads also have `video_url`.

- [ ] **Step 3: Browser check** — open the dining frontend, confirm: dish/restaurant images load (no default fallback), ad banners show, video ads play.

- [ ] **Step 4: nginx access logs** — confirm 200s on `/img/` and `/video/`:
```bash
KUBECONFIG=teacher.yaml kubectl -n bigdata-infra-mxk logs deploy/assets-server | tail -20
```

---

## Self-Review (completed)

- **Spec coverage**: dish gen (T4), restaurant upload (T8/T13), ad images (T5), ad videos (T7), S3 storage (T3/T13), SigV4 proxy (T15/T16, deviates per note), backend URLs (T17), frontend video (T18), jpg migration (T10/T11/T12), dish/restaurant frontend jpg (T19), E2E (T20). All spec sections covered.
- **Placeholder scan**: no TBD/TODO; every code step has real code.
- **Type consistency**: `dish_filename`/`dish_s3_key`/`ad_image_s3_key`/`ad_video_s3_key`/`restaurant_s3_key` used consistently across T4-T8; `S3Uploader.put_image/put_video/exists/from_env` consistent; `imageUrlFor`/`videoUrlFor` consistent T17 test+impl.
- **Open assumptions to confirm during execution**: (a) chains.yml advertiser_id/cuisine field names (T6 Step 1); (b) MongoDB db name for re-import (T11 Step 2); (c) dining-api `/api/v1/home/ads` endpoint shape (T20 Step 2); (d) harbor push capability from build host (T9 Step 2).
