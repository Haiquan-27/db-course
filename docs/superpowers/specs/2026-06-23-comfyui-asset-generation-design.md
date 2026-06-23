# ComfyUI Asset Generation Design

## Overview

Set up ComfyUI (already deployed in K8s `default` namespace at `comfyui.bbt.sspu.edu.cn`) with Z-Image-Turbo model, build image generation workflows, and create a Python sub-project (`db-course-asset-gen/`) to batch-generate dish photos, ad banners, and food video clips for the db-course dining/crowd platform.

## Current State

- ComfyUI 0.25.1 running, RTX 4090 D (24GB VRAM), `--lowvram` mode
- PVC (50Gi NFS) mounted at `/comfyui/models` but ComfyUI reads from `/root/ComfyUI/models/` — mount mismatch
- No models downloaded, no custom nodes
- Built-in blueprints for Z-Image-Turbo and Wan workflows exist in `/default-comfyui-bundle/ComfyUI/blueprints/`
- Seed data: ~200 dishes across 10 cuisines in `scripts/data-generator/seed/dishes/*.yml`

## Step 1: Fix PVC Model Path

Write `/root/ComfyUI/extra_model_paths.yaml` pointing to `/comfyui/models` so ComfyUI discovers models on the PVC without modifying the Deployment's volumeMounts.

```yaml
# /root/ComfyUI/extra_model_paths.yaml
pvc_models:
  base_path: /comfyui/models
  checkpoints: checkpoints
  diffusion_models: diffusion_models
  vae: vae
  text_encoders: text_encoders
  loras: loras
```

This is set via `pre-start.sh` (at `/root/user-scripts/pre-start.sh`) which the entrypoint runs before starting ComfyUI. We `kubectl exec` to write this file and the `extra_model_paths.yaml`. Note: the pre-start.sh is persisted on the pod's overlay FS, not the PVC, so it must be re-applied if the pod restarts. An alternative is to add the `extra_model_paths.yaml` as a ConfigMap mounted into the container.

**Chosen approach**: Write `extra_model_paths.yaml` directly to `/root/ComfyUI/` via `kubectl exec`. Since the pod overlay survives restarts within the same pod lifecycle, and models are on the PVC (persistent), this is sufficient. If the pod is recreated, the entrypoint re-copies ComfyUI from the bundle, and we'll need to re-apply the config — so we also add a `pre-start.sh` that writes the config automatically.

## Step 2: Download Models from ModelScope

Only Z-Image-Turbo (fp4 quantized for 24GB VRAM):

| File | Size | Target Directory |
|------|------|-----------------|
| `z_image_turbo_nvfp4.safetensors` | 4.2 GB | `/comfyui/models/diffusion_models/` |
| `qwen_3_4b_fp4_mixed.safetensors` | 3.2 GB | `/comfyui/models/text_encoders/` |
| `ae.safetensors` | 0.3 GB | `/comfyui/models/vae/` |

Source: `modelscope.cn/Comfy-Org/z_image_turbo`

Download via `kubectl exec` using `modelscope` CLI or `wget` from ModelScope CDN.

## Step 3: ComfyUI Workflows

Two API-format workflows based on built-in templates:

### Dish Photo Workflow (`dish_photo.json`)
- Model: Z-Image-Turbo (nvfp4)
- Text Encoder: Qwen 3 4B (fp4)
- VAE: ae.safetensors
- Resolution: 1024×1024
- Steps: 8, sampler: res_multistep, scheduler: simple
- Prompt template: "Professional food photography of {dish_name}, {description}, {tags}, warm lighting, shallow depth of field, on white plate, restaurant setting, 8k, photorealistic"

### Ad Banner Workflow (`ad_banner.json`)
- Same model config
- Resolution: 1024×512 (landscape banner)
- Prompt template: "Vibrant advertising banner for {restaurant_name} restaurant, {cuisine_type} cuisine, featuring {dish_name}, colorful graphic design, modern layout, appetizing food illustration, warm color palette"

## Step 4: Python Sub-Project `db-course-asset-gen/`

```
db-course-asset-gen/
├── pyproject.toml           # Python 3.11+, deps: httpx, pyyaml, ffmpeg-python
├── config.yaml              # ComfyUI URL, output paths, model filenames
├── workflows/
│   ├── dish_photo.json      # Z-Image-Turbo T2I workflow (API format)
│   └── ad_banner.json       # Z-Image-Turbo T2I ad workflow (API format)
├── prompts/
│   ├── dish_prompts.py      # Seed YAML → food photography prompts
│   └── ad_prompts.py        # Restaurant data → ad banner prompts
├── comfyui_client.py        # ComfyUI API: queue, poll, download output
├── video_maker.py           # ffmpeg frame interpolation / slideshow video
├── main.py                  # CLI entry: batch generate all assets
└── output/                  # Generated assets (gitignored)
    ├── dishes/
    ├── ads/
    └── videos/
```

### ComfyUI Client (`comfyui_client.py`)
- `queue_prompt(workflow, prompt_text, params) → prompt_id`
- `poll_status(prompt_id) → status` (poll `/history/{prompt_id}`)
- `download_output(prompt_id, output_dir) → file_paths` (download from `/view`)
- Supports concurrent requests with rate limiting (1 at a time due to VRAM)

### Prompt Generation (`prompts/`)
- Reads YAML seed files from `../scripts/data-generator/seed/dishes/`
- Generates English food photography prompts from Chinese dish names + descriptions + tags
- Ad prompts from cuisine type + featured dishes

### Video Maker (`video_maker.py`)
- Takes N generated dish images
- Uses ffmpeg to create short video:
  - Option A: Slideshow with crossfade transitions between images
  - Option B: Ken Burns effect (slow zoom/pan) on single image
- Output: MP4, 5-8 seconds per clip, 720p

### Main CLI (`main.py`)
```
python main.py --mode dishes    # Generate dish photos
python main.py --mode ads       # Generate ad banners
python main.py --mode videos    # Generate food videos from images
python main.py --mode all       # Generate everything
```

## Step 5: Frontend Integration

- Copy generated dish images to `db-course-dining-frontend/public/img/dish/` (replace SVG placeholders)
- Copy generated ad images to `db-course-crowd-frontend/public/img/ad/`
- Copy generated videos to `db-course-crowd-frontend/public/video/`
- Update seed data `image_url` fields to point to new files (`.webp`/`.png` instead of `.svg`)
- AdBanner.vue already supports `image_url` — just needs valid image paths

## VRAM Budget (24GB, --lowvram)

| Component | VRAM (approx) |
|-----------|---------------|
| Z-Image-Turbo nvfp4 | ~5 GB |
| Qwen 3 4B fp4 | ~4 GB |
| VAE | ~0.5 GB |
| **Peak during generation** | **~10 GB** |
| **Remaining** | **~14 GB headroom** |

Comfortable fit with --lowvram model offloading.

## Implementation Order

1. Fix PVC path (`extra_model_paths.yaml` via `pre-start.sh`)
2. Download Z-Image-Turbo models to PVC
3. Test workflow via ComfyUI API manually
4. Create `db-course-asset-gen/` project structure
5. Implement `comfyui_client.py`
6. Implement prompt generators
7. Implement `main.py` batch generation
8. Implement `video_maker.py`
9. Run batch generation, validate output
10. Copy assets to frontend public dirs, update seed data
