# 定向广告投放与存储策略对比

> 本页讲清两件事:(1) 广告主投的广告怎么**真正定向投放**给食客并计费;
> (2) 怎么用 **polyglot(HBase+Neo4j+MongoDB)** vs **mysql-only(全 MySQL)** 两种存储策略
> 跑同一条投放链路,压测对比存储差异 —— 这是"对比 12 种中间件"教学目标的核心演示。

---

## 1. 为什么有这个特性(背景)

早期版本广告投放链路是**空壳**:dining-api `/api/v1/homepage/ads` 只按 `budget DESC`
返回 Top-N,不收 userId、不读 targeting、不回写 stats;所有食客看同一份广告;
crowd-api 的 HBase/Neo4j/Mongo 三个库只服务运营后台,没接进投放。结果:
- 广告"定向投放"造假(stats 是 seed 写死的死数据)。
- 压测只压单个后端的孤立查询,不反映真实投放工作负载下 MySQL vs NoSQL 的区别。

本特性补全"**用户 → 人群成员判定 → 图扩展找相似 → 定向匹配广告 → 展示 → 计费**"
全链路,并做成两种存储策略可对比。

---

## 2. 投放工作负载(一次 serveAd 的 5 步)

```
serveAd(userId, city, mealTime):
  ① findActiveByContext(city, mealTime)    找候选广告(创意库)
       status=active 且 targeting.cities 含 city、targeting.meal_times 含 mealTime
  ② isMember(userId, crowdId)              成员判定(人群库)
       该 user 是否在候选广告 targeting.crowd_ids 的某个人群里
       → 命中:取 bid_price 最高的,跳到 ⑤
  ③ similarUsers(userId, depth=2)          不命中 → 图扩展找相似(图库)
       再对相似用户跑一遍 ② 的成员判定 → lookalike 命中
  ④ 都没命中 → fallback 返回出价最高的候选(标记 fallback,不计 impression)
  ⑤ recordImpression(adId)                 计费(创意 stats.impressions +1)
  → 返回 ServedAdVO(ad_id, matched_crowd_id, lookalike, backend, fallback)
```

点击另走 `POST /api/ad/click`:clicks +1、spend += bid_price、
campaign.budget 与 advertiser.balance 各扣 bid_price。

---

## 3. 两种存储策略(对比核心)

两种 `TargetedAdService` 实现跑**同一套 5 步逻辑**、读**同样数据**,只是打的库不同。
通过 `X-Targeting-Backend` 请求头切换,默认 polyglot。

| 步骤 | polyglot (`@StorageBackend("polyglot")`) | mysql (`@StorageBackend("mysql")`) |
|------|------------------------------------------|------------------------------------|
| ① 创意 findActiveByContext | **MongoDB** `Filters.in("targeting.cities", ...)` 嵌套字段查询 | **MySQL** `JSON_OVERLAPS(JSON_EXTRACT(targeting,'$.cities'), ...)` |
| ② 成员 isMember | **HBase** 行键点查 `Get(reverse(crowdId)+sep+userId)` | **MySQL** `SELECT EXISTS(... t_crowd_user WHERE crowd_id=? AND user_id=?)`(走 `(crowd_id,user_id)` 索引) |
| ③ 图扩展 similarUsers | **Neo4j** Cypher `MATCH (u)-[:CO_VISIT\|CO_TASTE*1..2]-(sim)` 变长遍历 | **MySQL** `WITH RECURSIVE` 递归 CTE |
| ⑤ 计费 recordImpression | **MongoDB** `$inc stats.impressions` | **MySQL** `t_ad_stats` 计数表 `INSERT ... ON DUPLICATE KEY UPDATE` |

**教学要点**(压测时直观可见):
- **图扩展**:Neo4j 的变长遍历 `*1..N` 每跳沿边走,深度+1 几乎不增成本;
  MySQL 递归 CTE 每层自乘 join,深度≥3 指数退化。实测 **Neo4j ~1ms vs MySQL CTE ~26ms**。
- **成员判定**:HBase 行键点查 O(1) 微秒级;MySQL 走 B-tree 索引也快,但百万级人群 ×
  高频判定时 HBase 的宽表扫描优势凸显。
- **创意嵌套读**:Mongo 一次 `find` 拿全整棵子树(content/targeting/stats);
  MySQL 要 `JSON_EXTRACT` 逐字段拆。

成员判定刻意用**正向点查**(HBase `Get(reverse(crowdId)+sep+userId)`),避开"用户→人群"
反向查 —— HBase 行键是 `reverse(crowdId)+sep+userId`,反向查用户要全表扫,不可用。
MySQL 侧靠 onboard 建的 `t_crowd_user (crowd_id,user_id)` 索引。

---

## 4. 关键代码位置

| 组件 | 文件 |
|------|------|
| 接口 + 编排骨架 | `db-course-crowd/.../service/TargetedAdService.java`、`AbstractTargetedAdService.java` |
| polyglot 实现 | `.../service/targeting/TargetedAdServicePolyglotImpl.java`(`@Qualifier` 注入 crowd-hbase/graph-neo4j/ad-mongo/billing-mongo) |
| mysql 实现 | `.../service/targeting/TargetedAdServiceMysqlImpl.java`(crowd-mysql/graph-mysql/ad-mysql-json/billing-mysql) |
| 路由 | `.../service/TargetedAdRouter.java`(`@Primary`,读 `StorageContext.getTargetingBackend()`) |
| 成员判定 | `CrowdQueryService.isMember`(HBase impl 用 `Bytes.add` 拼 0x00/0x20 两种 sep;MySQL impl 走 `selectMembership`) |
| 创意按上下文查 | `AdCreativeReadService.findActiveByContext` |
| 计费 | `AdBillingService` + `AdBillingRouter` + Mongo/MySQL 两个 impl |
| 端点 | `AdController` `GET /api/ad/serve/{userId}`、`POST /api/ad/click` |
| 请求头解析 | `StorageBenchmarkInterceptor` 读 `X-Targeting-Backend` → `StorageContext.setTargetingBackend` |
| 食客闭环 | `dining-api HomePageController.getAds`:userId 非空 → RestTemplate 调 crowd-api serve |
| 压测 | `BenchmarkStressServiceImpl` 加 `targeted-ad-polyglot`/`targeted-ad-mysql` backend |
| 数据准备 | `scripts/reseed-ad-targeting.py`(把 targeting.crowd_ids 指向真实 crowd_id) |

---

## 5. 数据准备(关键:让定向真能命中)

seed 广告的 `targeting.crowd_ids` 是占位名(`crowd_breakfast_lover`),但实际算出的人群
id 带 日期+hash 后缀(`crowd_breakfast_lover_20260705_35bd`),直接匹配不上。
部署后跑一次:

```bash
python3 scripts/reseed-ad-targeting.py --top 5
# 从 t_crowd_meta 拉 5 个真实 crowd_id,写进 ad creatives 的 targeting.crowd_ids
# (同时更新 MySQL t_ad_creative 和 Mongo ad_creatives)
```

不跑这步,定向投放永远 fallback(命中不了)。

---

## 6. 压测 + Grafana 对比

### 压测两条策略

```bash
# polyglot 全链路
curl -X POST -H "X-Storage-Backend: targeted-ad-polyglot" -H "X-Student-Id: sim01" \
  -d '{"user_id":"u_xxx","city":"上海","meal_time":"dinner","iterations":200}' \
  http://ad.cdp.bbt.sspu.edu.cn/api/benchmark/stress

# mysql-only 全链路
curl -X POST -H "X-Storage-Backend: targeted-ad-mysql" -H "X-Student-Id: sim01" \
  -d '{"user_id":"u_xxx","city":"上海","meal_time":"dinner","iterations":200}' \
  http://ad.cdp.bbt.sspu.edu.cn/api/benchmark/stress
```

### Grafana(`cdp-storage-benchmark` dashboard)

新增 4 个面板(在原 11 个之后):
- **定向投放 p95: polyglot vs mysql** — `histogram_quantile(0.95, ...{operation="serve_targeted_ad"}) by (backend)`。核心对比,mysql 明显高于 polyglot(图扩展段)。
- **定向投放分阶段延迟** — `sum by (operation)(rate(...{operation=~"serve_targeted_ad_.*"}[1m]))`。看哪段是瓶颈(通常 graph 段 mysql 远高于 polyglot)。
- **计费速率** — `sum by (backend, type)(rate(ad_billing_total[1m]))`。
- **polyglot vs mysql speedup** — mysql p95 / polyglot p95 比值。

### 食客侧闭环验证

```bash
# 不同用户看到不同广告(按各自人群定向)
curl "http://ad.cdp.bbt.sspu.edu.cn/api/v1/homepage/ads?userId=A&city=上海&mealTime=dinner"
curl "http://ad.cdp.bbt.sspu.edu.cn/api/v1/homepage/ads?userId=B&city=上海&mealTime=dinner"
# 不带 userId → 通用 Top-N fallback
curl "http://ad.cdp.bbt.sspu.edu.cn/api/v1/homepage/ads?limit=5"
```

---

## 7. 计费的真实性

- **展示**:每次 serveAd 命中(非 fallback)→ `recordImpression`:
  Mongo `$inc stats.impressions` / MySQL `t_ad_stats.impressions +1`。
- **点击**:`POST /api/ad/click` → `recordClick`:clicks +1、spend += bid_price、
  `t_ad_campaign.budget -= bid_price`、`t_advertiser.balance -= bid_price`。
- 不做竞价排名(GSP/RTB)与超支防护(balance 可为负)—— 教学简化。
- 计费 metric:`ad_billing_total{type=impression|click, backend}` Counter。
