# 教程 5: 数据生成器 — 海量真实感数据生成

> 目标: 理解数据生成器的设计原理 (种子数据 + 马尔可夫链 + 浏览器回放), 掌握各生成模式的用法, 确保数据既有真实性又有大数据量。

---

## 1. 数据生成哲学

### 1.1 为什么需要"真实感"数据

教学项目的数据如果全是随机字符串（"用户A1B2C3"、"菜品X001"），学生无法建立直觉，中间件性能对比也缺乏说服力。

| 维度 | 随机数据 (不可取) | 真实数据 (目标) |
|------|-----------------|-----------------|
| 餐厅名 | "Restaurant_00001" | "海底捞火锅(朝阳大悦城店)" |
| 菜品名 | "Dish_12345" | "招牌虾滑"、"秘制酸梅汤" |
| 用户名 | "User_A1B2C3" | "张伟"、"李娜" (百家姓) |
| 城市 | 均匀分布 | 按真实人口比例: 一线15%, 新一线28%... |
| 价格 | 随机 1-999 | 火锅人均 80-150, 快餐 15-35 |
| 行为序列 | 随机跳转 | 搜索→浏览→点详情→下单 (马尔可夫链) |
| 口味偏好 | 独立随机 | 爱辣→川菜+火锅; 爱甜→粤菜+本帮菜 |

### 1.2 三层生成流程

```
阶段1: 种子数据导入 (Fast, ~10分钟)
  seed/*.yml + seed/*.csv
    │ generate-seed-sql.js 将种子文件转为批量 SQL (输出到 seed_sql/)
    │ inject-data.js 装载器把 SQL 灌入 MySQL (package.json 的 inject 脚本,
    │   也是 Dockerfile ENTRYPOINT: node inject-data.js)
    ▼
  MySQL 中预置:
    5000万用户 + 8000万设备 + 10万餐厅 + 200万菜品
    + 500广告主 + 5000广告创意

阶段2: 用户注册模拟 (Playwright → API, ~2小时)
  读取 MySQL 预置用户
  → 调用 POST /api/v1/auth/register
  → 生成最终 user_id + JWT token
  → 更新 ID-Mapping

阶段3: 埋点事件回放 (最核心, ~4-8小时)
  master-coordinator.js
    → 每个用户按马尔可夫链生成行为序列
    → Playwright Worker 回放到 API
    → 30天 × ~1亿事件/天 = ~30亿事件
```

---

## 2. 种子数据系统

### 2.1 目录结构

```
scripts/data-generator/seed/
├── restaurants/
│   ├── chains.yml              # 连锁品牌 500个 (海底捞, 西贝, 太二...)
│   ├── independent.yml         # 独立餐厅模板
│   └── city_distribution.csv   # 各城市餐厅密度
├── dishes/
│   ├── hotpot.yml              # 火锅菜品 150道
│   ├── sichuan.yml             # 川菜菜品 200道
│   ├── cantonese.yml           # 粤菜菜品 180道
│   ├── japanese.yml            # 日料菜品 120道
│   ├── western.yml             # 西餐菜品 100道
│   ├── fastfood.yml            # 快餐菜品 80道
│   ├── bbq.yml                 # 烧烤菜品 100道
│   ├── drinks.yml              # 酒水饮品 100种
│   ├── hunan.yml               # 湘菜菜品
│   ├── korean.yml              # 韩料菜品
│   ├── northwest.yml           # 西北菜菜品
│   └── shanghai.yml            # 本帮菜菜品
├── users/
│   ├── surnames.txt            # 百家姓 504个 + 频率
│   ├── given_names_male.txt    # 男性常用名 5000个
│   ├── given_names_female.txt  # 女性常用名 5000个
│   └── phone_prefix.csv        # 各城市手机号段
├── geo/
│   ├── cities.csv              # 338个城市 + 人口 + 人均GDP
│   ├── districts.csv           # 各区县 + 商圈名
│   └── city_cuisine_affinity.csv  # 城市-菜系亲和度矩阵
└── behavior/
    ├── meal_time_weights.csv       # 各城市用餐时段分布
    ├── user_journey_templates.json # 马尔可夫链行为模板
    └── price_sensitivity.csv       # 价格敏感度分布
```

### 2.2 种子文件示例

```yaml
# seed/dishes/hotpot.yml
cuisine: 火锅
dishes:
  - name: "招牌毛肚"
    category: "荤菜"
    price: [38, 68]          # [min, max] 按城市浮动
    popularity: 0.95
    tags: ["招牌", "辣"]
    description: "新鲜空运毛肚，七上八下15秒"

  - name: "鲜鸭血"
    category: "荤菜"
    price: [18, 32]
    popularity: 0.82
    tags: ["鲜", "嫩"]
    description: "当日新鲜鸭血，入口即化"

  - name: "虾滑"
    category: "海鲜"
    price: [32, 58]
    popularity: 0.88
    tags: ["招牌", "鲜"]
    description: "手打虾滑，Q弹爽滑"
```

```yaml
# seed/restaurants/chains.yml
chains:
  - brand: "海底捞"
    cuisine: "火锅"
    price_level: 3           # 人均 80-150
    cities: [北京,上海,深圳,广州,成都,杭州,...]
    store_count_per_city: [8,12,6,5,5,4,...]
    avg_rating: 4.6
    scene_tags: [family, business, date]
    meal_tags: [lunch, dinner, latenight]
    signature_dishes: ["招牌虾滑", "捞派毛肚", "番茄锅底"]
```

---

## 3. 用户画像生成逻辑

### 3.1 生成约束

```python
def generate_user():
    # 1. 城市 (按真实人口比例)
    city = weighted_sample(cities, weights=city_population)
    # 一线15% → 新一线28% → 二线22% → 三四线35%

    # 2. 姓名 (百家姓 × 常用名)
    gender = "男" if random() < 0.51 else "女"
    surname = weighted_sample(surnames, weights=surname_freq)
    given_name = weighted_sample(male_names if male else female_names)

    # 3. 口味偏好 (城市菜系亲和度 + 个人变异)
    city_affinity = load_city_cuisine_affinity(city)
    personal_variation = gaussian(0, 0.1)
    cuisine_prefs = softmax(city_affinity + personal_variation)

    # 4. 价格敏感度 (与城市人均GDP相关)
    price_level = clamp(round(gaussian(city_gdp_rank / 60, 1)), 1, 5)

    # 5. 活跃餐段 (城市文化影响)
    meal_weights = load_meal_time_weights(city)
    # 广州: 早茶8%, 午餐28%, 下午茶15%, 晚餐32%, 夜宵17%
    # 北京: 早餐6%, 午餐35%, 下午茶5%, 晚餐40%, 夜宵14%

    return User(city, name, gender, age, cuisine_prefs,
                price_level, meal_weights, ...)
```

### 3.2 5000万用户分布特征

| 属性 | 分布 | 说明 |
|------|------|------|
| 城市人口 | 一线15% → 新一线28% → 二线22% → 三四线35% | 基于七普数据 |
| 性别 | 男51% / 女49% | 自然比例 |
| 年龄 | 18-25:25%, 26-35:35%, 36-45:22%, 46-55:12%, 55+:6% | 外卖主力年轻化 |
| 活跃度 | 幂律分布 (Pareto α≈1.2) | 5%头部用户贡献40%事件 |
| 口味 | 辣系35% > 鲜香系25% > 清淡系20% > 甜系12% | 餐饮大数据报告 |
| 设备 | iOS 32% / Android 68% | 一线城市iOS比例更高 |

---

## 4. 马尔可夫链行为序列

### 4.1 行为模板 (4种旅程)

用户行为不是独立随机事件，而是**有内在逻辑的行为序列**:

```
旅程1: 搜索式点餐 (权重: 35%)
  首页 → 搜索 → 搜索结果 → 餐厅详情 → 菜单浏览 → 下单 → 成功

旅程2: 推荐式点餐 (权重: 30%)
  首页 → 点击推荐卡片 → 餐厅详情 → 菜单浏览 → 下单

旅程3: 重复点餐 (权重: 20%)
  首页 → 订单历史 → 再来一单 → 下单 → 成功

旅程4: 浏览式闲逛 (权重: 15%)
  首页 → 滚动 → 菜系导航 → 餐厅列表 → 详情 → 无下单
```

### 4.2 马尔可夫转移矩阵

```json
{
  "name": "搜索式点餐",
  "weight": 0.35,
  "states": [
    {"state": "home",         "next": {"search": 0.6, "scroll": 0.3, "click_banner": 0.1}},
    {"state": "search",       "next": {"search_result_view": 0.85, "search_again": 0.15}},
    {"state": "search_result","next": {"restaurant_detail": 0.5, "scroll": 0.3, "search_again": 0.2}},
    {"state": "restaurant_detail","next": {"menu_view": 0.4, "click_coupon": 0.1, "order": 0.1}},
    {"state": "menu_view",    "next": {"order": 0.15, "click_dish": 0.15, "scroll": 0.4}},
    {"state": "order",        "next": {"form_submit": 0.6, "back_to_menu": 0.4}},
    {"state": "form_submit",  "next": {"order_success": 0.85, "cancel": 0.15}}
  ]
}
```

### 4.3 时间分布

```json
{
  "event_time_distribution": {
    "breakfast":  {"start_hour":6, "peak_hour":8,  "weight":0.08},
    "lunch":      {"start_hour":11,"peak_hour":12, "weight":0.28},
    "afternoon":  {"start_hour":14,"peak_hour":15, "weight":0.10},
    "dinner":     {"start_hour":17,"peak_hour":19, "weight":0.38},
    "latenight":  {"start_hour":21,"peak_hour":22, "weight":0.16}
  },
  "weekday_weekend_ratio": {
    "weekday_daily_pct": 0.12,
    "weekend_daily_pct": 0.20
  }
}
```

---

## 5. 如何使用数据生成器

### 5.1 启动方式

```bash
cd scripts/data-generator

# 安装依赖
npm install

# 预览模式 (只生成不发送, 验证数据)
node master-coordinator.js --profile demo --dry-run

# 实际运行
node master-coordinator.js --profile lab
```

### 5.2 运行 Profile (profiles.yml)

| Profile | 参数 | 用户数 | 天数 | workers | max_qps | 用途 |
|---------|------|--------|------|---------|---------|------|
| `demo` | `--profile demo` | 1,000 | 3 | 1 | 5 | 快速验证数据流 |
| `lab` | `--profile lab` | 500,000 | 7 | 4 | 500 | 教学实验, 性能观察 |
| `inject` | `--profile inject` | 1,000,000 | 30 | 8 | 5,000 | 高吞吐历史回放 (Kafka 模式) |
| `production` | `--profile production` | 10,000,000 | 30 | 16 | 10,000 | 生产级全量数据 |
| `full_day` | `--profile full_day` | 50,000,000 | 1 | 16 | 10,000 | 单日全量 |
| `realtime` | `--profile realtime` | 100,000 DAU | — | (concurrency 200) | 500 | 实时模拟 |

> workers / qps / 天数等参数**写在 `profiles.yml` 里**, 不是 CLI flag。要改并发请编辑 profile, 见 §9 FAQ。

### 5.3 Master Coordinator 参数

```bash
node master-coordinator.js --help

# 参数说明 (来自 master-coordinator.js 的 commander 定义):
--profile       <name>            # 【必填】运行模式: demo / lab / inject / production / full_day / realtime
--mode          http|playwright|kafka   # Worker 回放方式 (默认 http; playwright 需另装浏览器)
--api-base      <url>             # 点餐平台 API 地址 (默认 http://localhost:8080)
--start-date    <YYYY-MM-DD>      # 起始日期
--kafka-brokers <brokers>         # Kafka 地址 (仅 --mode kafka)
--kafka-topic   <topic>           # Kafka topic (仅 --mode kafka, 默认 track-raw)
--mysql-host    <host>            # MySQL host (默认 mysql-svc)
--mysql-user    <user>            # MySQL user (默认 root)
--mysql-password <pass>           # MySQL password
--no-mysql                          # 跳过 MySQL 事件写入 (kafka 模式常用)
--dry-run                           # 只算统计, 不实际发送事件
```

> 注: `--workers` / `--days` / `--qps` / `max_qps` / `batch_size` 都不是 CLI flag, 它们定义在 `profiles.yml` 中对应 profile 下; `--city-focus` 不存在。

---

## 6. 数据验证 (6 项检查)

生成完成后自动执行 6 项验证，确保数据质量:

```javascript
// scripts/data-generator/validate-data.js
// 6 项检查 (英文名, 直接对应代码里 result.name):
const checks = [
  { name: "City-restaurant density",          // 餐厅最多的城市应是一线城市
    detail: "top cities should be tier-1" },
  { name: "Dish price-cuisine consistency",   // 火锅均价 > 快餐均价 * 1.5
    detail: "hotpot avg > fastfood avg * 1.5" },
  { name: "Taste-cuisine correlation",        // 偏好辣的用户 >40% 订单在辣系餐厅
    detail: "spicy users >40% orders in spicy restaurants" },
  { name: "Time-meal matching",               // 午餐订单 > 夜宵订单
    detail: "lunch orders > late-night orders" },
  { name: "Power-law distribution",           // 5%头部用户贡献 30%-50% 事件
    detail: "top 5% users contribute 30-50% events" },
  { name: "Name authenticity",                // 所有姓名应为2-4个中文字符
    detail: "all names 2-4 Chinese characters" }
];
```

```bash
# 手动运行验证
node scripts/data-generator/validate-data.js \
  --host 127.0.0.1 --user root --password '' --database db_course

# 依赖: 必须本机已安装 mysql CLI (脚本通过 mysql --batch --raw --silent 跑 SQL)
# 连接参数默认值: localhost:3306 / root / '' / db_course
#   --host --port --user --password --database 可覆盖

# 预期输出 (成功时):
#   [PASS]  City-restaurant density       ...
#   [PASS]  Dish price-cuisine consistency ...
#   [PASS]  Taste-cuisine correlation     ...
#   [PASS]  Time-meal matching            ...
#   [PASS]  Power-law distribution        ...
#   [PASS]  Name authenticity             ...
#   All checks passed. Data is valid.
```

---

## 7. 各模式数据量与运行时

| 实体 | demo (100用户) | lab (10万用户) | full_day (5000万用户) |
|------|--------------|---------------|---------------------|
| 注册用户 | 100 | 10万 | 5000万 |
| 设备 | 200 | 15万 | 8000万 |
| 餐厅 | 50 | 5000 | 10万 |
| 菜品 | 1000 | 10万 | 200万 |
| 日事件 | ~2000 | ~200万 | ~1亿 |
| 月事件 | ~6万 | ~6000万 | ~30亿 |
| 运行时 (阶段1) | 10秒 | ~2分钟 | ~10分钟 |
| 运行时 (阶段2) | 5秒 | ~5分钟 | ~2小时 |
| 运行时 (阶段3) | 30秒 | ~30分钟 | ~8小时 |
| HDFS 存储 | ~1MB | ~500MB | ~5TB |
| HBase 存储 | ~1MB | ~200MB | ~500GB |

---

## 8. Playwright Worker 工作原理

```javascript
// worker.js — 示意代码 (实际类名为 Worker, 见 worker.js: export class Worker)
// 注意: 默认 mode 是 http (用 axios POST 批量事件), 不是 playwright。
//       要用浏览器回放需在 master-coordinator.js 加 --mode playwright, 此时才启动 chromium。
class Worker {
  constructor(options) {
    this.workerId = options.workerId;
    this.mode = options.mode || 'http';        // 默认 http
    this.apiBase = options.apiBase || 'http://localhost:8080';
    // browser/context 仅在 --mode playwright 时惰性初始化
  }

  async ensurePlaywright() {
    // 仅 playwright 模式: this.mode === 'playwright'
    const { chromium } = await import('playwright');
    this.browser = await chromium.launch();
    this.context = await this.browser.newContext({
      viewport: { width: 375, height: 812 },   // 模拟手机
      userAgent: 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15'
    });
    this.page = await this.context.newPage();
  }

  async runUserJourney(user, date) {
    // 1. 生成行为序列 (UserJourneyGenerator 马尔可夫链)
    const events = journey.generateDayJourney(date);

    // 2. 回放: http 模式直接批量 POST; playwright 模式才走浏览器
    for (const event of events) {
      if (this.mode === 'playwright') {
        await this.page.goto(`${this.apiBase}${event.pageUrl}`);
        // 埋点SDK自动捕获 page_view; 手动触发 click/form_submit
        if (event.eventType === 'click') {
          await this.page.click(`[data-track="${event.elementId}"]`);
        }
      } else {
        await axios.post(`${this.apiBase}/api/v1/track/batch`, [event]);
      }
      await this.sleep(event.interval);  // 控制 QPS
    }
  }
}
```

---

## 9. 常见问题

| 问题 | 原因 | 解决 |
|------|------|------|
| 数据生成慢 | Worker 数太少 | 在 `profiles.yml` 中调大对应 profile 的 `workers` (lab 默认 4) |
| MySQL 连接断开 | 数据量过大导致超时 | 增大 `max_allowed_packet` |
| Playwright 报错 | 无头浏览器依赖缺失 | `npx playwright install chromium` (并加 `--mode playwright`) |
| 验证失败 | 数据分布不合理 | 检查种子文件中的权重配置 |
| Flume 跟不上 | QPS 太高 | 在 profiles.yml 中降低 `max_qps` |
| HBase 写入慢 | BulkLoad 流程未走 | 走 Spark HFile 生成 + `completebulkload` 流程 (无单一开关项) |

---

## 10. 验证数据流端到端

```bash
# 生成 demo 数据后, 验证各组件:
echo "=== 1. MySQL 订单数 ==="
mysql -h127.0.0.1 -uroot -proot -e "SELECT COUNT(*) FROM db_course.t_order;"

echo "=== 2. Redis 计数 ==="
docker exec db-course-redis redis-cli GET "track:counter:page_view:$(date +%Y%m%d)"

echo "=== 3. Kafka 消息 ==="
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic track-raw --max-messages 3 --timeout-ms 5000

echo "=== 4. HDFS 文件 ==="
hdfs dfs -ls /warehouse/ods/track_event/dt=$(date +%Y%m%d)/
```

---

## 下一步

完成数据生成后，回到 [教程 11: 环境搭建](11-environment-setup.md) 确认所有组件正常运行，然后依次体验各个系统模块。
