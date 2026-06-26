# ComfyUI 全量素材生成 + S3 + nginx SigV4 代理 设计

- **日期**: 2026-06-24
- **状态**: Draft（待评审）
- **作者**: Claude (brainstorming with xmg333)
- **分支**: fix/remaining-issues

## 1. 背景与目标

System A（餐饮平台）/ System B（广告平台）的展示层依赖四类视觉素材：菜品图、餐厅图、广告图、广告视频。当前状态断裂严重——数据库/seed 里的图片路径大多指向**不存在的文件**：

- DB `t_menu_item.image_url` 引用 `/img/dish/{cuisine}-{NN}.png` 共 **1490** 个唯一路径，实际只有约 120 张且漏 4 个菜系，前端 `public/` 仅存 `.svg` 占位。
- 前端 `RestaurantCard` 映射的 `/img/restaurant/restaurant_{cuisine}_{NN}.png` 共 36 个路径，`public/` 存的是命名完全不符的 `restaurant-{NN}.svg`。
- MongoDB `ad_creatives` 引用 `/img/ad/{ad_id}_banner.png`（23）和 `/video/ad/{ad_id}_promo.mp4`（28），**视频文件一个都没有**，广告图 asset-gen 已生成 24 张但命名是 `ad_{cuisine}_N.png`，与 DB 路径对不上。

**目标**：用 ComfyUI 一次性生成全部缺失素材（菜品 1490 + 餐厅 36 + 广告图 23 + 广告视频 28 = **1577 个文件**），统一存到 S3，经 nginx（SigV4 签名）反代给前端，并补齐前端广告视频播放器。图片统一使用 **JPG** 格式以节省带宽。

## 2. 关键决策（已与用户确认）

| # | 决策点 | 选定方案 | 理由 |
|---|---|---|---|
| D1 | 判定基准 | 素材全集生成 | 覆盖最全，DB 每条引用都有对应文件 |
| D2 | 存储 | S3 对象存储 | 用户指定，对象存储更适合海量小文件 |
| D3 | 图片格式 | **JPG**（非 PNG） | 省约 6× 带宽；菜品/广告为照片类，JPG 合适 |
| D4 | S3 鉴权 | **nginx 侧 SigV4 签名** | 桶不公开，更安全 |
| D5 | 执行形态 | 新建 K8s Job | 可重跑、有日志、隔离；S3 仅集群内可达 |
| D6 | 广告素材驱动 | 按 `ad_creatives.jsonl` 精确路径重生成 | 与 70 个 campaign 语义对齐 |
| D7 | 视频处理 | 生成 mp4 + 补前端播放器 | 端到端打通广告视频 |
| D8 | ComfyUI 端点 | `http://comfyui.bbt.sspu.edu.cn`（集群已部署，实测 200） | 复用现有 GPU 服务 |

## 3. 现状盘点（已实测）

### 3.1 媒体字段（仅 3 类）
| 类型 | 字段 | 位置 | 路径模板 |
|---|---|---|---|
| 菜品 | `image_url` | MySQL `t_menu_item` | `/img/dish/{cuisine}-{NN}.png` |
| 广告图 | `content.images[].url` | MongoDB `ad_creatives` | `/img/ad/{ad_id}_banner.png` |
| 广告视频 | `content.video` | MongoDB `ad_creatives` | `/video/ad/{ad_id}_promo.mp4` |
| 餐厅图 | 前端 VO `image_url` + `RestaurantCard` 硬编码映射 | 仅前端 | `/img/restaurant/restaurant_{cuisine}_{NN}.png` |

> `t_restaurant` 表/实体**无 image_url 列**——餐厅图纯靠前端按 `cuisine_type` 映射。

### 3.2 需生成的精确数量
| 菜系 | 数量 | 菜系 | 数量 |
|---|---|---|---|
| sichuan | 200 | hotpot | 150 |
| cantonese | 180 | japanese / hunan / northwest / shanghai | 各 120 |
| bbq / drinks / korean / western | 各 100 | fastfood | 80 |
| **菜品合计** | **1490** | | |

- 餐厅图：12 个 distinct 前缀 × 3 = **36**（`restaurant_{bbq,cantonese,drinks,fastfood,hot_pot,hunan,japanese,korean,northwestern,shanghai,sichuan,western}_{01,02,03}.png`）
- 广告图：jsonl 中 `type=image` 共 **23** 条
- 广告视频：jsonl 中 `type=video` 共 **28** 条（`type=text` 19 条无需素材）

### 3.3 asset-gen 项目现状（`/home/xmg333/db-course/db-course-asset-gen/`）
- `comfyui_client.py`：连 `config.yaml` 的 `comfyui.url`（集群 ingress），无认证，`/prompt`+`/history`+`/view` 三接口。
- 工作流：`dish_photo.json`（1024²，菜品/餐厅通用）、`ad_banner.json`（1024×512）；checkpoint 硬编码 `z_image_turbo_nvfp4.safetensors` + `qwen_3_4b_fp4_mixed.safetensors` + `ae.safetensors`；8 steps / cfg 1.0。
- `batch_generate.py`：菜品 `{prefix}-{NN}.png`、广告 `ad_{cuisine}_N.png`、餐厅 `restaurant_{cuisine}_{NN}.png`；`FRONTEND_CUISINES` 只含 8 个菜系（**漏 hunan/korean/northwest/shanghai**）。
- `video_maker.py`：ffmpeg xfade，1280×720/24fps/libx264/crf23；**`output/videos/` 为空**（从未产出）；`main.py` 有 glob 命名 bug（`dish_*.png` 与实际 `{cuisine}-NN.png` 不匹配）。
- **无 S3 上传代码**（现靠 `shutil.copy2` 到前端 public）。
- 依赖：`httpx / pyyaml / ffmpeg-python / rich`（pyproject.toml）。

### 3.4 静态资源服务现状
- `assets-server.yaml`：`nginx:alpine`，4 个 `alias` location 指向 PVC `/usr/share/nginx/assets/{img,video}/`，Service `assets-svc:80`，无 Ingress。
- 前端 nginx：`db-course-dining-frontend` 仅 `/img/` → `assets-svc`；`db-course-crowd-frontend` 有 `/img/`+`/video/` → `assets-svc`。

### 3.5 S3 实测结论（关键）
- 唯一可用 bucket = **`s3`**（共享桶，已有 `myjfs/`、`onlyoffice-files/` 等其他系统前缀）。
- **无法创建新 bucket**（`bigdata-imgs` 建桶 → RGW `NotImplemented`，普通用户无权建桶）。
- **可在 `s3` 桶任意前缀读写**：`s3/bigdata-imgs/_probe/p.txt` 写/读/删全 OK，`s3test` 对 `s3` 桶 `FULL_CONTROL`。
- endpoint `http://s3.sspucloudstor.com:30480`，path-style，SigV4，region `us-east-1`。
- **本地 WSL 访问不到 S3 业务子网**（12.12.12.x），必须从集群内执行——这是 D5（K8s Job）的根本原因。
- ComfyUI ingress 集群内外都可达（200，v0.25.1，1TB RAM + GPU）。

## 4. 存储架构

```
bucket   = s3
prefix   = bigdata-imgs/          ← 用户指定的目录前缀
endpoint = http://s3.sspucloudstor.com:30480   (path-style, SigV4, us-east-1)
creds    = s3test / s3tests3test   ← K8s Secret 注入
```

**对象 key 结构**（注意图片统一 `.jpg`）：

| 用途 | key |
|---|---|
| 菜品图 | `bigdata-imgs/img/dish/{cuisine}-{NN}.jpg` |
| 餐厅图 | `bigdata-imgs/img/restaurant/restaurant_{cuisine}_{NN}.jpg` |
| 广告图 | `bigdata-imgs/img/ad/{ad_id}_banner.jpg` |
| 广告视频 | `bigdata-imgs/video/ad/{ad_id}_promo.mp4` |

凭证经 K8s Secret `s3-creds` 注入 Job 与 assets-server，不进代码/不进 git。

## 5. 生成层设计（改造 `db-course-asset-gen/`）

### 5.1 菜品图（1490 张）
- `prompts/dish_prompts.py`：补全 `hunan / korean / northwest / shanghai` 4 个菜系的中→英菜名字典（每菜系约 100-200 条，从 seed yml 的菜名生成）。
- `batch_generate.py`：改为遍历 12 菜系 seed yml 的**每个唯一 `image_url` 路径**全量生成（而非每菜系取前 12/6）；`FRONTEND_CUISINES` 扩展为全 12 菜系。
- 复用 `dish_photo.json`（1024²）。

### 5.2 餐厅图（36 张，已有）
- asset-gen 已产出 36 张命名正确的图，**跳过生成**，仅转换格式 + 上传。

### 5.3 广告图（23 张，新 `ad_generate.py`）
- 读 `ad_creatives.jsonl` 中 `type=image` 的 23 条。
- prompt 来源：`title`（提取品牌名，如"海底捞"）+ `content.text`（文案）→ 翻译/扩展为英文广告 banner prompt（复用 `ad_prompts.AD_STYLES` 模板）。
- 走 `ad_banner.json`（1024×512），输出 `{ad_id}_banner.jpg`。

### 5.4 广告视频（28 个，新 `video_generate.py`）
- 读 `ad_creatives.jsonl` 中 `type=video` 的 28 条。
- 流程：① 生成该广告代表图（同广告图 prompt）；② `video_maker.py` 把代表图 + 该品牌菜系的 2-3 张菜品图 xfade 成 `{ad_id}_promo.mp4`（1280×720/24fps）。
- **品牌→菜系映射**：从 `seed/restaurants/chains.yml` 按 `advertiser_id` 反查品牌菜系（如 adv_00000001→海底捞→hotpot）。
- 修 `video_maker.py` 命名 bug + 加独立 CLI（`python video_maker.py --images ... --out ...`）。

### 5.5 S3 上传（新 `s3_uploader.py`）
- boto3，path-style，SigV4。
- 每张图/视频生成后即传 `s3://s3/bigdata-imgs/...`，幂等（存在则覆盖）。
- 上传时设 `ContentType`（image/jpeg、video/mp4）+ `CacheControl: public, max-age=2592000, immutable`。

### 5.6 JPG 转换（新 `image_convert.py`）
- ComfyUI `SaveImage` 节点输出 PNG → 下载后用 Pillow 转 JPG（quality=88，RGB）→ 上传。
- 菜品 1024² PNG ~1.5MB → JPG ~250KB（省 ~6×）；广告 1024×512 同理。
- Pillow 加入依赖。

## 6. 执行层设计（K8s Job）

### 6.1 镜像
自建 `harbor.bbt.sspu.edu.cn/sspu/asset-gen:1.0.0`：
- base `python:3.11-slim`
- apt 装 `ffmpeg`
- pip 装 `boto3 httpx pyyaml ffmpeg-python rich pillow`
- COPY asset-gen 代码 + workflows + prompts

### 6.2 Job 规格（新 `deploy/k8s/asset-gen-job.yaml`）
- 从 `s3-creds` Secret 注入 `S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY / S3_ENDPOINT / S3_BUCKET`。
- `config.yaml` 的 `comfyui.url` = `http://comfyui.bbt.sspu.edu.cn`。
- 入口：依次跑 菜品 → 餐厅上传 → 广告图 → 广告视频。
- `restartPolicy: OnFailure`；资源：cpu 1/mem 2Gi（不需 GPU，GPU 在 ComfyUI 侧）。
- namespace `bigdata-infra-mxk`（与 ComfyUI/S3 网络互通）。
- rich 进度条 + `kubectl logs -f` 可查实时进度。

### 6.3 耗时估算
- 单图 Z-Image-Turbo 8 步约 3-6s；1490+36+23 张串行约 **1.5-3 小时**；视频 28 个 ffmpeg 合成约 10-20 分钟。总计约 **2-3 小时**。

## 7. 代理层设计（assets-server：PVC alias → S3 SigV4 反代）

### 7.1 镜像
`nginxinc/nginx-s3-gateway`（nginx 官方 S3 SigV4 签名网关）。

### 7.2 配置（环境变量）
```
S3_BUCKET_NAME=s3
S3_SERVER=s3.sspucloudstor.com
S3_SERVER_PORT=30480
S3_SERVER_PROTO=http
S3_REGION=us-east-1
S3_STYLE=path
AWS_SIGS_VERSION=4
S3_ACCESS_KEY_ID=<from Secret>
S3_SECRET_ACCESS_KEY=<from Secret>
ALLOW_DIRECTORY_LIST=false
```

### 7.3 路径映射
前端请求 `/img/dish/cantonese-01.jpg` → nginx rewrite 加 `bigdata-imgs/` 前缀 → 取 `s3://s3/bigdata-imgs/img/dish/cantonese-01.jpg`。
- `/img/` → key `bigdata-imgs/img/{rest}`
- `/video/` → key `bigdata-imgs/video/{rest}`

通过覆盖 nginx-s3-gateway 的 server 模板（ConfigMap 挂载）加 `rewrite ^(/.*)$ /bigdata-imgs$1` 实现。

### 7.4 缓存
加 `proxy_cache`（path `/tmp/nginxcache`，图片 immutable，key 含 uri，缓存 30d）。

### 7.5 备选
若 `nginxinc/nginx-s3-gateway` 在 harbor 不可用或与 RGW 不兼容 → 退回 **OpenResty + lua 手写 SigV4**（HMAC-SHA256 via `resty.hmac`，约 100 行，完全可控）。

### 7.6 清理
删除原 `assets-pvc`（10Gi）依赖（不再需要本地存储）。

## 8. 前端 / 后端层设计

### 8.1 前端 AdBanner 视频播放器（`db-course-dining-frontend`）
- `AdBanner.vue`：按 `content_type` 分支——`video` 渲染 `<video controls autoplay muted loop :src="adData.video_url">`，`image` 渲染 `<img>`。
- `RestaurantCard.vue` / `MenuItemCard.vue` / `HomePage.vue`：默认兜底图路径后缀 `.svg`/`.png` → `.jpg`（或保留本地 svg 兜底，主图全走 S3 jpg）。

### 8.2 后端广告接口透出 video_url
- `HomePageServiceImpl.getActiveAds()` 当前把 imageUrl 硬编码为 `""`，需改为从 `AdCreative.content` 透出 `image_url` / `video_url` / `content_type`。
- `AdBannerVO` 增字段 `videoUrl`、`contentType`。
- dining-api 需能读到 ad_creatives（跨系统，通过现有广告查询接口或 crowd-api 联动——实现时确认现有数据通路）。

## 9. JPG 全链路迁移

图片统一 `.jpg`，需同步改 DB / seed / 前端后缀：

| 位置 | 改动 |
|---|---|
| **MySQL `t_menu_item`** | `UPDATE t_menu_item SET image_url = REPLACE(image_url, '.png', '.jpg') WHERE image_url LIKE '%.png';`（约 10 万+ 行，仅后缀） |
| **MongoDB `ad_creatives`** | 23 条 image 广告的 `content.images[].url` 后缀 `.png`→`.jpg`；改 jsonl 后重导或脚本 update |
| **seed yml** | 12 菜系 yml 的 `image_url` 后缀 `.png`→`.jpg`（保证重新生成 seed 时一致） |
| **前端 RestaurantCard** | 菜系映射路径后缀 `.png`→`.jpg` |

视频（mp4）不受影响。

## 10. 文件改动清单

**新增**：
- `db-course-asset-gen/ad_generate.py`、`video_generate.py`、`s3_uploader.py`、`image_convert.py`
- `db-course-asset-gen/Dockerfile`
- `deploy/k8s/asset-gen-job.yaml`
- `deploy/k8s/s3-gateway/`（assets-server 改造后的 manifest，或改 `deploy/helm/db-course/templates/tenant/assets-server.yaml`）

**修改**：
- `db-course-asset-gen/batch_generate.py`（全 12 菜系全量 + 输出 jpg）
- `db-course-asset-gen/prompts/dish_prompts.py`（补 4 菜系字典）、`ad_prompts.py`（按 jsonl 驱动）
- `db-course-asset-gen/video_maker.py`（修 bug + CLI）、`config.yaml`（comfyui.url 确认）、`pyproject.toml`（+boto3/pillow）
- `deploy/helm/db-course/templates/tenant/assets-server.yaml`（镜像/ConfigMap/Secret，alias→proxy_pass）
- `db-course-dining-frontend/src/components/AdBanner.vue`（视频播放器）、`RestaurantCard.vue`（后缀 jpg）
- `db-course-dining/src/.../HomePageServiceImpl.java` + `AdBannerVO.java`（透出 video_url/content_type）
- `scripts/data-generator/seed/dishes/*.yml`（image_url 后缀 jpg）

## 11. 实施步骤

1. **asset-gen 改造**：补菜系 prompt、新增 ad/video/s3/convert 模块、改 batch_generate 输出 jpg。
2. **Dockerfile + 镜像**：构建 `asset-gen:1.0.0` 推 harbor。
3. **DB/seed 迁移**：跑 `t_menu_item` 后缀 UPDATE；改 jsonl 重导 MongoDB；改 seed yml。
4. **K8s Job + Secret**：部署并运行生成（2-3h）。
5. **验证 S3**：list 计数（应 1490+36+23+28）+ 抽样下载确认 jpg/mp4 可用。
6. **assets-server 改造**：换 nginx-s3-gateway 镜像 + ConfigMap + Secret。
7. **前端 + 后端**：AdBanner 视频播放器 + 广告接口透出。
8. **端到端验证**：前端三类图加载 + 广告视频播放。

## 12. 验收标准

- S3 `bigdata-imgs/` 下：菜品图 1490、餐厅图 36、广告图 23（均 jpg）、广告视频 28（mp4）。
- DB `t_menu_item.image_url` 全部 `.jpg`，MongoDB ad_creatives image url 全部 `.jpg`。
- 前端菜品/餐厅/广告图加载返回 200，无 default 兜底触发。
- 广告视频可播放（`<video>` 正常）。
- assets-server nginx 访问日志显示 SigV4 签名成功、S3 返回 200。
- 单张菜品图传输体积 < 400KB（jpg 压缩生效）。

## 13. 风险与缓解

| 风险 | 缓解 |
|---|---|
| ComfyUI 工作流/模型在集群未就绪（checkpoint 未上传） | 实施前先 `/object_info` + 小样生成验证；模型缺则上传到 comfyui-pvc |
| 1490 张串行耗时长 / 中途失败 | Job `OnFailure` 可重跑；S3 幂等覆盖；分菜系 checkpoint 续跑 |
| `nginxinc/nginx-s3-gateway` 与 RGW 不兼容 | 备选 OpenResty+lua 自写 SigV4（7.5） |
| `advertiser→菜系` 映射不全 | 视频素材 fallback：用通用美食图（不依赖精确菜系） |
| DB 后缀 UPDATE 误伤 | 先 `SELECT COUNT(*) WHERE image_url LIKE '%.png'` 核对，备份后再 UPDATE |
| S3 共享桶被其他系统读到 bigdata-imgs/ | 仅前缀隔离；S3 无公开读（SigV4）；可后续加 bucket policy 限制前缀 |
| ComfyUI 单 GPU 排队 | 提交间隔控制；错峰运行 |
