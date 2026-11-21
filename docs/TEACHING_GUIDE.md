# 从零看懂并跑通这个项目 —— 学生实操指南

> **给谁看**：第一次接触大数据项目、会敲几条 Linux 命令、但对 Kafka/Flink/Hive 不熟的同学。
> **怎么用**：先看第 1、2 节建立直觉，再按第 5 节动手；卡住了直接翻第 7 节排查表。
> **版本说明**：本文描述的是**当前版本**（单实例、3 台 VM、无 Docker/K8s）。`docs/tutorial/` 下的“实验 1~8”是上一版方案的历史资料，概念可参考，具体命令以本文和根目录 `README.md` 为准。

---

## 1. 先建立直觉：这个项目到底在做什么？

想象你是一家“美食点餐 App”的数据负责人。老板问你三个问题：

1. **用户在页面上点了哪里？** —— 页面哪里没人点？按钮放错位置了？
2. **哪些人值得投广告？** —— 比如“经常点外卖但最近 7 天没下单的人”。
3. **给这些人推荐什么菜？** —— 不能给所有人发同一张优惠券。

要回答这三个问题，光靠点餐 App 自己的数据库不够，因为：

- 用户行为是**一条一条、源源不断**来的（点击、浏览、加购、下单）；
- 数据量大，一台普通 MySQL 算不动；
- 算出来的结果要**马上能给别的系统用**。

所以这个项目把系统拆成了两半，中间用一条“数据流水线”连起来：

| 角色 | 系统 | 访问地址 | 干什么 |
|------|------|----------|--------|
| **系统 A：点餐平台** | dining 前端 + dining-api | `http://192.168.122.31:8082` / `:8080` | **制造数据**：用户浏览餐厅、点菜、下单，前端埋点记录行为 |
| **系统 B：广告后台** | crowd 前端 + crowd-api | `http://192.168.122.31:8083` / `:8081` | **消费数据**：看热力图、看人群包、看投放报表 |
| **中间：大数据管道** | Kafka / Flink / Spark / Hive / HDFS | 见第 2 节 | **加工数据**：把原始行为变成人能看懂的统计和人群包 |

一句话概括：

> **模拟一个点餐平台产生用户行为 → 用大数据管道加工 → 把结果放进几种数据库 → 在广告后台可视化出来。**

---

## 2. 一张图看懂数据流向

```
   ┌─────────────────────────── 系统 A：点餐平台 ───────────────────────────┐
   │  用户浏览 / 点击 / 下单                                                 │
   │        │                                                               │
   │        │ 前端埋点（点击带 click_x / click_y 坐标）                       │
   │        ▼                                                               │
   │  数据生成器（Node.js，模拟 1000 个用户的行为，--qps 500）                 │
   └────────┬────────────────────────────────────────────────────────────────┘
            │ 直写
            ▼
      Kafka 主题 track-raw（消息队列：先攒着，谁要谁来取）
        │                 │
        │ 实时             │ 离线
        ▼                 ▼
   Flink 流处理       Spark + Hive 批处理（跑在 HDFS/YARN 上）
   按网格聚合点击       ODS → DWD → DWS → ADS（逐层加工）
        │                 │
        ▼                 ▼
   MySQL 热力图表      人群包 / 标签 / 推荐结果
   (t_heatmap_*)          │
        │                 ├──► HBase（人群包、推荐）
        │                 ├──► Neo4j（用户关系图）
        │                 └──► MongoDB（广告素材、计费）
        ▼                 │
   ┌─────────────────────────── 系统 B：广告后台 ───────────────────────────┐
   │  8083 页面热力图  ◄─── crowd-api(8081) ◄─── 上面的各种数据库              │
   │  8083 投放报表 / 人群包 / 实时看板                                        │
   └──────────────────────────────────────────────────────────────────────────┘
```

记住两条主线就够了：

- **实时线**：埋点 → Kafka → Flink → MySQL 热力图表 → 8083 热力图页面。
- **离线线**：埋点 → Kafka → Spark/Hive 分层加工 → HBase/Neo4j/MongoDB → crowd-api → 8083 看板。

> 注意：热力图按设计**只画带坐标的点击事件**。下单、支付这些数据会进订单表和统计，但不会变成热力点。

---

## 3. 几个名词，用到再回来看

| 名词 | 大白话 | 在本项目里做什么 |
|------|--------|------------------|
| **埋点** | App 里“偷偷记一笔”：用户点了哪、什么时间、坐标多少 | 数据生成器模拟这些记录 |
| **Kafka** | 一个“传送带”：生产者往上放消息，消费者按顺序取 | 主题 `track-raw`，N2 上 |
| **Flink** | 边来边算的“实时计算器” | 统计点击落在哪个网格 → 写 MySQL 热力图表 |
| **Spark** | 攒一批再算的“批处理计算器” | 把 Kafka/MySQL 数据加工成标签、人群包 |
| **HDFS** | 超大硬盘，把文件分散存在多台机器上 | 存中间数据；地址固定 `hdfs://n1:9000` |
| **Hive** | 给 HDFS 上的文件套一层“表格外衣”，可以写 SQL 查 | 数仓分层 ODS/DWD/DWS/ADS |
| **ODS / DWD / DWS / ADS** | 数据的四个加工阶段：原始数据 → 清洗明细 → 汇总标签 → 应用结果 | 越往后越“能直接用” |
| **人群包** | 一份用户名单，例如“高价值但流失的用户” | 广告投放的目标名单 |
| **幂等** | 同一个操作跑多次，结果和跑一次一样 | `boot.sh`、建表脚本都设计成可重复运行 |

---

## 4. 三台机器怎么分工

三台 Ubuntu 虚拟机，**每台 4 vCPU / 6 GiB 内存**，服务直接装在机器上（没有 Docker）。

| 机器 | 内网 IP | 跑什么 |
|------|---------|--------|
| **N1** | `192.168.122.31` | MySQL、ZooKeeper、HDFS NameNode/DataNode、YARN、Hive Metastore、dining-api(8080)、crowd-api(8081)、nginx(8082/8083) |
| **N2** | `192.168.122.32` | ZooKeeper、Kafka(9092)、Redis(6379)、HBase Master + RegionServer、Flink JobManager/TaskManager(8081) |
| **N3** | `192.168.122.33` | ZooKeeper、HBase RegionServer、Neo4j(7474/7687)、MongoDB(27017) |

两条访问规则非常重要：

- **集群内部**（VM 之间）用主机名 `n1` / `n2` / `n3`，VM 的 `/etc/hosts` 已配好。
- **你自己的电脑（本地 Fedora）**只用 `192.168.122.*`，**不要**改本地 `/etc/hosts`。
  - 浏览器访问前，给 `192.168.122.*` 设置**代理例外**，否则会被代理拦掉。
  - 本地命令行测试用 `curl --noproxy '*' http://192.168.122.31:8080/actuator/health`。

---

## 5. 动手：从启动到看到数据

### 第 0 步：登录 N1，加载配置

用老师给的方式 SSH 到 `192.168.122.31`（用户 `admin1`）。所有命令都在 **N1** 上执行，除非特别说明。

```bash
cd /home/admin1/db-course
source .env          # 数据库账号密码从这里读，.env 不进 Git
```

> 密码只放在 gitignored 的 `.env` 里；**任何文档、源码、提交记录里都不要写明文密码**。

### 第 1 步：一键启动所有服务

```bash
cd /home/admin1/db-course && bash deploy/native/boot.sh
```

它会按顺序做这些事：

1. 启动 MySQL、ZooKeeper、HDFS/YARN、Hive Metastore、Kafka、Redis、HBase、Flink、Neo4j、MongoDB；
2. 启动两个后端 API 和 nginx；
3. 幂等初始化 MySQL / Hive / HBase 的表（**不存在就建，已存在就跳过**）；
4. 取消旧的 Flink 作业，重新提交当前版本的 ETL 作业。

看到最后一行 `=== boot complete ===` 就成功了。

> **为什么服务是 disable 的？** 这是有意设计：VM 重启后**不会**自动起服务，由你手动跑 `boot.sh`，保证启动顺序可控。不要改成 `systemctl enable`。
> `boot.sh` 可以反复跑；它**不会**重置 Kafka 消费位点，所以不会把数据重复累计。

### 第 2 步：生成数据并跑完整管道

```bash
cd /home/admin1/db-course && bash scripts/run-all.sh
```

脚本按依赖顺序串行执行全部作业，关键顺序是：

```
注入业务数据(1000 用户 / 3 天)  ← 必须最先，否则后面同步维度时表是空的
  → 建 Hive 表 → 建 HBase 表
  → MySQL 同步到 ODS 维度
  → 提交 Flink ETL
  → 生成埋点事件(直写 Kafka，同时写入 MySQL t_track_event，--qps 500)
  → Kafka 到 ODS → DWD → DWS → 人群包 → 图谱 → 推荐 → 图扩展 → Redis 缓存
```

每一步都会打印 `>>> 作业名`，全部结束后显示 `=== Pipeline complete ===`。某一步失败会明确报错，按第 7 节排查。

### 第 3 步：打开页面看效果

| 看什么 | 地址 | 你能看到 |
|--------|------|----------|
| 点餐平台首页 | `http://192.168.122.31:8082/#/` | 搜索餐厅、餐厅详情、菜品详情、购物车、下单、登录注册 |
| 广告后台 | `http://192.168.122.31:8083/#/admin/campaigns` | 广告投放管理、创建投放、投放报表 |
| **页面热力图** | `http://192.168.122.31:8083/#/dashboard/heatmap` | 用户点击热点与元素排行（本项目最直观的成果） |
| 实时看板 | `http://192.168.122.31:8083/#/dashboard` | 实时数据概览 |

> 前端用 hash 路由，所以 URL 里要有 `#/`，别写成 `/dashboard/heatmap`。

### 第 4 步：用命令验证数据真的进去了

```bash
# 1) 四个 Web 服务都活着（返回 HTTP 200）
curl --noproxy '*' -s -o /dev/null -w '%{http_code}\n' http://192.168.122.31:8080/actuator/health
curl --noproxy '*' -s -o /dev/null -w '%{http_code}\n' http://192.168.122.31:8081/api/health
curl --noproxy '*' -s -o /dev/null -w '%{http_code}\n' http://192.168.122.31:8082/
curl --noproxy '*' -s -o /dev/null -w '%{http_code}\n' http://192.168.122.31:8083/

# 2) 热力图数据（在 N1 上，凭据来自 .env）
mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_dining \
  -e 'SELECT COUNT(*) FROM t_heatmap_grid; SELECT COUNT(*) FROM t_heatmap_element;'

# 3) 人群包
mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" db_course_crowd \
  -e 'SELECT COUNT(*) FROM t_crowd_meta;'

# 4) Flink 作业状态：浏览器打开 http://192.168.122.32:8081
```

一次典型运行的量级参考（**你跑的次数不同，数字会不同**）：

| 检查点 | 参考量级 |
|--------|----------|
| Hive ODS / DWD | 各约 10 万条 |
| Hive DWS 标签 | 约 700 条 |
| `t_crowd_meta` | 几十行 |
| 热力图网格 / 元素 | 上百 / 几十行 |

---

## 6. 核心数据表速查

**点餐库 `db_course_dining`**（数据从哪来）

| 表 | 一句话 |
|----|--------|
| `t_restaurant` / `t_menu_category` / `t_menu_item` / `t_menu_sku` | 餐厅、菜单分类、菜品、SKU |
| `t_user` / `t_order` / `t_order_item` | 用户、订单、订单明细 |
| `t_track_event` | 原始埋点事件（点击、浏览等） |
| `t_heatmap_grid` / `t_heatmap_element` | 热力图的网格统计和元素排行 ← 页面直接读它 |
| `t_track_stats_daily` | 按天汇总的行为统计 |
| `t_id_mapping` | 点餐用户 ID 与广告侧 ID 的对应关系 |

**人群库 `db_course_crowd`**（数据用到哪去）

| 表 | 一句话 |
|----|--------|
| `t_crowd_meta` / `t_crowd_user` | 人群包定义和包内用户名单 |
| `t_user_graph_edge` / `t_user_graph_score` | 用户关系图的边和打分 |
| `t_advertiser` / `t_ad_campaign` / `t_ad_creative` | 广告主、投放计划、广告素材 |
| `t_ad_stats` / `t_campaign_report_daily` / `t_campaign_report_hourly` | 投放效果统计与报表 |
| `t_job_run_stats` | 每次管道作业的运行记录 |

---

## 7. 卡住了怎么办：排查清单

| 现象 | 先查什么 |
|------|----------|
| 页面打不开 / 一直转圈 | 本地代理是否给 `192.168.122.*` 加了例外；`curl --noproxy '*' …` 是否能通 |
| 四个端口有不通的 | 在 N1 重跑 `bash deploy/native/boot.sh`；看 `systemctl status mysql nginx dining-api crowd-api` |
| 8083 热力图全是 0 | ① 8083 是否配置了 `/dining-api/` 反向代理；② Flink 是否有 TaskManager（N2 `http://192.168.122.32:8081/overview`）；③ 埋点里是否有带坐标的 `click`；④ 重跑一次生成器和管道 |
| 8080 健康检查很慢或 500 | MySQL 没起来，或 dining-api 的 `.env` 没生效 → 重跑 `boot.sh` |
| Hive 报“表不存在” | `bash scripts/jobs/init-hive-tables-init_hive.sh` |
| HBase 报“表不存在” | `bash scripts/jobs/init-hbase-tables-init_hbase.sh` |
| Kafka 里没数据 | 数据生成器是否跑了（`run-all.sh` 里含生成步骤）；`--qps 500` 约 1 分钟跑完 |
| VM 重启后服务全没了 | **正常现象**，设计如此；重新跑 `boot.sh` |
| 注册用户报跨域错误 | dining-api 的 CORS 白名单要包含 `http(s)://192.168.122.*`，当前版本已修 |

> **红线**：不要重新格式化 HDFS（`hdfs namenode -format`），会丢掉集群数据；不要在本地改 `/etc/hosts`。

---

## 8. 代码放在哪里

```
db-course-common/             公共实体 / DTO / 工具
db-course-dining/             点餐后端 API（8080）
db-course-crowd/              人群包与广告后端 API（8081）
db-course-flink/              Flink 实时作业（Java）：热力图聚合、ETL
db-course-spark/              Spark 离线作业（Scala）：ODS/DWD/DWS/ADS、推荐
db-course-neo4j/              图谱构建与扩展作业
db-course-*-frontend/         两个 Vue 3 前端
scripts/data-generator/       Node.js 数据生成器（用户旅程模拟）
scripts/jobs/                 管道里的每个作业脚本（.sh）
scripts/run-all.sh            按依赖顺序串行跑完整管道
deploy/native/                部署脚本、systemd 单元、nginx 配置、建表 SQL
deploy/native/boot.sh         一键启动脚本（本文第 5 节用）
deploy/native/schema/         两张库的建表 SQL
docs/                         文档（superpowers 是历史设计稿，别当当前实现）
```

想改前端页面，看 `db-course-*-frontend/src/views/`；想改热力图算法，看
`db-course-flink/src/main/java/com/db/course/flink/HeatmapAggregator.java` 和 `MysqlHeatmapSink.java`。
