# 设计规格说明书

> 完整设计规格文档 · v1.0 · 2026-06-05（截至 2026-06-26，后续 ALS / 模拟支付 / Helm 多租户等新增内容可能未全部反映在原 v1.0 规格）

## 📄 文档信息

| 项目 | 内容 |
|------|------|
| 文件 | `docs/superpowers/specs/2026-06-05-crowd-packet-system-design.md` |
| 版本 | v1.0（截至 2026-06-26） |
| 日期 | 2026-06-05 |
| 行数 | 3,353 行 |
| 章节 | 14 个主章节 + 附录 |

## 📑 章节索引

### §1 项目概述

- 两大系统架构图 (点餐平台 + 人群包平台)
- 教学目标与中间件覆盖范围
- 各系统技术栈总览表

### §2 系统A — 餐饮点餐平台

- 用户旅程与埋点覆盖
- 菜单数据模型 (t_menu_category / t_menu_item / t_menu_sku)
- 订单数据模型 (t_order / t_order_item)
- 12+ API 端点设计
- 页面路由与埋点覆盖矩阵
- dine-tracker.js SDK 嵌入方案

### §3 ID 设计方案

- 双 ID 体系 (device_id + user_id)
- 雪花算法 ID 生成规则
- Crowd ID 格式: `crowd_<category>_<YYYYMMDD>_<hash>`
- Ad ID 格式: `ad_<advertiser>_<campaign>_<seq>`
- ID-Mapping 表设计

### §4 数据库表结构设计

- **MySQL**: 8 张业务表 (t_user, t_id_mapping, t_restaurant, t_advertiser, t_ad_campaign, t_crowd_meta, t_track_event 等)
- **Hive**: ODS/DWD/DWS/ADS 四层外部表 (Parquet + ORC)
- **HBase**: crowd:crowd_packet (反转 RowKey 设计)
- **Neo4j**: 图节点与关系模型 (User/Restaurant/Cuisine/Taste/Scene)
- **MongoDB**: ad_creatives + user_behavior_snapshots 文档模型
- **Redis**: 5 种 Key 模式 (计数器/在线设备/导出缓存/热门人群包/频控)

### §5 接口定义

- 埋点 API (POST /api/track/event, POST /api/track/batch)
- 人群包查询 API (GET /api/crowd/{id}, POST /api/crowd/export)
- 图关系扩展 API (POST /api/crowd/graph/expand)
- 性能对比 API (GET /api/benchmark/crowd-query)

### §6 Vue 前端设计

- 页面结构 (点餐平台 + 广告后台 + 数据看板)
- 埋点 SDK 完整实现 (dine-tracker.js: 自动埋点 + 批量上报)
- 技术选型 (Vue 3 + Element Plus + ECharts + Pinia + Vite)

### §7 Flume → Kafka → Flink → HDFS 数据管道

- 管道总览 (5 阶段架构)
- Flume 配置 (Spooldir → KafkaSink, File Channel)
- Kafka 主题设计 (16 分区, YYYYMMDDHH 分区键)
- Flink ETL Job (KafkaSource → EnrichmentFunction → StreamingFileSink Parquet)
- Hive 外部表映射
- SpringBoot Logback 配置

### §8 DolphinScheduler 批处理任务调度

- DAG 设计: check_ods → spark_tag + neo4j_build → spark_crowd → redis_warm + neo4j_expand
- 完整 YAML DAG 定义 (6 个任务, 依赖关系, 资源配置)
- Web UI 教学视角

### §9 @Profile 切换机制设计

- 3 个接口 + 6 个实现类的完整架构
- application-{profile}.yml 配置文件 (6 种组合)
- StorageBenchmarkInterceptor 性能记录

### §10 数据生成方案

- 数据真实性原则 (6 个维度的对比)
- 种子数据体系: 连锁品牌(500)、菜品(1030)、姓名(10000+)、地理(338城市)
- 餐厅与菜单生成算法 (品牌→菜系→商圈→定价)
- 用户画像生成 (人口统计 + 偏好关联 + 城市亲和度)
- 马尔可夫链行为序列模型 (4 种模板, 转移概率矩阵)
- 数据规模与 QPS 分布
- 分层生成流程 (种子SQL → 注册模拟 → 事件回放)
- 6 项数据验证规则

### §11 项目模块结构

- 完整目录树 (10 个模块, 200+ 文件)
- 每个模块的详细类清单

### §12 教学实验设计

- 5 组对比实验矩阵
- 实验操作方式 (@Profile 切换)

### §13 Dashboard 实时看板

- 看板布局 (统计卡片 + 趋势图 + 分布图 + 性能对比)
- ECharts 图表规格

### §14 K8s 教学部署

- 单 Namespace 模型 (`bigdata-infra-mxk`)
- 共享 Infra vs 学生 Workspace
- 两层 Nginx (Ingress Controller + 策略 Nginx)
- 域名体系 (8 个子域名)
- 资源划分与部署清单
- YARN on K8s (ResourceManager + NodeManager DaemonSet)
- 教师部署脚本 + 学生部署脚本
- RBAC 权限隔离

### 附录A

- 12 中间件对比总结表

---

!!! info "完整文档"
    设计规格说明书的完整内容请查看：
    [`docs/superpowers/specs/2026-06-05-crowd-packet-system-design.md`](superpowers/specs/2026-06-05-crowd-packet-system-design.md)
