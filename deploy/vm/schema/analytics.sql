-- =============================================================================
-- db_course_analytics —— ADS 汇总层 + 实时层 DDL
-- =============================================================================
--
-- 这个库存**与具体用户无关**的统计量，由 Spark 批处理（AdsToMySQLJob）提前聚合好
-- 写进来，前端查它 + 前面一层 Redis 缓存。
-- **与单个用户相关**的问题（"这个用户这一年干了什么"）不在这里，走 Spark Thrift
-- Server 对 Hive 里的 DWS/DWD 现算。
--
-- 时间口径：数据集全程 UTC。所有 *_date / dt 都是 UTC 日期；MySQL 连接串上带
-- serverTimezone=UTC（见 application-prod.yml），否则会整体偏 8 小时。
--
-- 分区键：ADS 表都用 dt（DATE）当主键首列 —— Spark 侧 df.write 按 dt 覆盖写，
-- 前端按 dt 范围查。没有外键，全是宽表。
--
-- 幂等：全部 CREATE TABLE IF NOT EXISTS。hooks/mysql-init.yaml 每次 helm upgrade
-- 都会重跑这个文件。**改列定义必须同时改 Spark 侧的写入 schema**。
--
-- 数据集规模（manifest.json，dataset=dining-user-behavior v1，CC-BY-4.0，
-- 2025-11-26 ~ 2026-11-25 共 365 天）：
--   events          1,692,021,160     ad_clicks           31,918,629
--   ad_impressions  1,161,395,367     reviews             16,987,444
--   order_items       148,523,988     orders              59,408,526
--   menu_items            418,975     restaurants             20,945
--   users               1,000,000
-- 九张表合计 31.1 亿行。
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. 总览：一天一行的平台级指标
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ads_overview_daily (
  dt              DATE          NOT NULL COMMENT 'UTC 日期',
  pv              BIGINT        NOT NULL DEFAULT 0 COMMENT '页面浏览事件数 (event_name=page_view)',
  sessions        BIGINT        NOT NULL DEFAULT 0 COMMENT '去重会话数 (session_id)',
  dau             BIGINT        NOT NULL DEFAULT 0 COMMENT '当日活跃用户数 = 当日有会话的去重用户 —— 这就是"今天登录的用户"口径，与 dwd_event 里 event_name=login 的 uv 等价',
  new_users       BIGINT        NOT NULL DEFAULT 0 COMMENT '当日注册用户数 (users.register_time 落在该日)',
  order_users     BIGINT        NOT NULL DEFAULT 0 COMMENT '当日下单的去重用户数',
  order_cnt       BIGINT        NOT NULL DEFAULT 0 COMMENT '当日订单数',
  pay_users       BIGINT        NOT NULL DEFAULT 0 COMMENT '当日支付的去重用户数',
  pay_cnt         BIGINT        NOT NULL DEFAULT 0 COMMENT '当日支付订单数',
  gmv             DECIMAL(18,2) NOT NULL DEFAULT 0 COMMENT '当日支付订单金额合计',
  arpu            DECIMAL(12,2) NOT NULL DEFAULT 0 COMMENT 'gmv / dau',
  aov             DECIMAL(12,2) NOT NULL DEFAULT 0 COMMENT '客单价 = gmv / pay_cnt',
  refund_cnt      BIGINT        NOT NULL DEFAULT 0 COMMENT '当日退款事件数',
  updated_at      TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (dt),
  KEY idx_pay_users (pay_users)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 总览（一天一行）';

-- -----------------------------------------------------------------------------
-- 2. 事件分析：dt × 事件名
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ads_event_daily (
  dt              DATE          NOT NULL,
  event_name      VARCHAR(64)   NOT NULL COMMENT 'page_view/click/scroll/search/filter_change/add_to_cart/form_submit/pay/refund/js_error + 派生的 login/order（共 12 类）',
  pv              BIGINT        NOT NULL DEFAULT 0 COMMENT '事件发生次数',
  uv              BIGINT        NOT NULL DEFAULT 0 COMMENT '触达该事件的去重用户数',
  device_uv       BIGINT        NOT NULL DEFAULT 0 COMMENT '去重设备数 (device_id)',
  sessions        BIGINT        NOT NULL DEFAULT 0 COMMENT '去重会话数',
  events_per_user DECIMAL(12,4) NOT NULL DEFAULT 0 COMMENT 'pv / uv，衡量人均触发强度',
  PRIMARY KEY (dt, event_name),
  KEY idx_event_name (event_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 事件分析（dt × 事件名）';

-- -----------------------------------------------------------------------------
-- 3. 漏斗分析：注册 → 登录 → 浏览 → 下单 → 支付
-- -----------------------------------------------------------------------------
-- 每一步都是"截至该步累计完成的去重用户数"，所以 users 沿 step_no 单调不增。
-- overall_rate 的分母是第 1 步；step_rate 的分母是上一步 —— 前端画漏斗用 overall_rate，
-- 画"这一步流失了多少"用相邻两步之差。
CREATE TABLE IF NOT EXISTS ads_funnel_daily (
  dt            DATE          NOT NULL,
  window_days   INT           NOT NULL DEFAULT 1 COMMENT '统计窗口天数：1=当日，7/30=滚动窗口。同一 dt 只保留一份口径',
  step_no       TINYINT       NOT NULL COMMENT '1=注册 2=登录 3=浏览 4=下单 5=支付',
  step_name     VARCHAR(32)   NOT NULL COMMENT '注册/登录/浏览/下单/支付',
  users         BIGINT        NOT NULL DEFAULT 0 COMMENT '完成该步的去重用户数',
  step_rate     DECIMAL(9,6)  NOT NULL DEFAULT 0 COMMENT 'users / 上一步 users',
  overall_rate  DECIMAL(9,6)  NOT NULL DEFAULT 0 COMMENT 'users / 第 1 步 users',
  PRIMARY KEY (dt, window_days, step_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 漏斗分析（注册→登录→浏览→下单→支付）';

-- -----------------------------------------------------------------------------
-- 4. 分布分析：主体 × 维度 × 区间
-- -----------------------------------------------------------------------------
-- 例："上个月内不同登录天数区间的用户占比" ⇒ subject=user, dimension=active_days,
-- bucket='7-14天', users=…, ratio=…。同一 (dt, subject, dimension) 下 ratio 之和 ≈ 1。
-- bucket_order 给前端排序用 —— '1-3天'/'4-7天'/'8-14天' 这种字符串排序是错的。
CREATE TABLE IF NOT EXISTS ads_distribution (
  dt            DATE          NOT NULL,
  window_days   INT           NOT NULL DEFAULT 1 COMMENT '统计窗口天数',
  subject       VARCHAR(32)   NOT NULL COMMENT '分析主体：user / order / event',
  dimension     VARCHAR(64)   NOT NULL COMMENT '分析维度：active_days / event_cnt / amount / active_hour / device_type / city / register_channel / age_band',
  dimension_cn  VARCHAR(64)   NOT NULL COMMENT '维度中文名，前端直接显示',
  bucket        VARCHAR(64)   NOT NULL COMMENT '区间标签，如 7-14天 / 100-500元 / 华东',
  bucket_order  INT           NOT NULL DEFAULT 0 COMMENT '区间展示顺序（升序）',
  users         BIGINT        NOT NULL DEFAULT 0 COMMENT '落在该区间的用户数',
  ratio         DECIMAL(9,6)  NOT NULL DEFAULT 0 COMMENT 'users / 该 (dt,window,subject,dimension) 的总用户数',
  PRIMARY KEY (dt, window_days, subject, dimension, bucket),
  KEY idx_dim (subject, dimension)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 分布分析（主体 × 维度 × 区间）';

-- -----------------------------------------------------------------------------
-- 5. 排行榜：dt × 榜单 × 维度项
-- -----------------------------------------------------------------------------
-- rank_delta = prev_rank - rank，正数=名次上升（前端显示 ↑）。上一期不存在时
-- prev_rank 为 NULL，前端显示 "new"。
--
-- `rank` 必须加反引号：MySQL 8.0 把 RANK 列进了**保留字**（窗口函数），
-- 裸写 `rank INT` 直接语法错误。这不是风格问题，不加就是建不出表。
-- 同步作业（AdsToMySQLJob）里所有列名也一律反引号，理由同上。
CREATE TABLE IF NOT EXISTS ads_leaderboard (
  dt           DATE          NOT NULL COMMENT '榜单统计日；period=week 时取该周周一，month 取 1 号',
  period       VARCHAR(16)   NOT NULL DEFAULT 'day' COMMENT '榜单周期：day / week / month',
  board        VARCHAR(64)   NOT NULL COMMENT '榜单：user_amount(大R) / user_order_cnt / restaurant_gmv / city_gmv / item_sales',
  board_cn     VARCHAR(64)   NOT NULL COMMENT '榜单中文名',
  dim_key      VARCHAR(128)  NOT NULL COMMENT '维度项 id（user_id / restaurant_id / city / item_id）',
  dim_name     VARCHAR(255)  NOT NULL COMMENT '维度项展示名（昵称 / 店名 / 菜名），前端直接显示不用再查',
  metric_value DECIMAL(20,4) NOT NULL DEFAULT 0 COMMENT '指标值，含义由 board 决定',
  metric_unit  VARCHAR(16)   NOT NULL DEFAULT '' COMMENT '指标单位：元 / 单 / 份',
  `rank`       INT           NOT NULL COMMENT '本期名次，从 1 开始',
  prev_rank    INT           NULL COMMENT '上期名次，NULL=新上榜',
  rank_delta   INT           NULL COMMENT 'prev_rank - `rank`，正=上升',
  PRIMARY KEY (dt, period, board, dim_key),
  KEY idx_board_rank (board, dt, `rank`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 排行榜（含名次变化）';

-- -----------------------------------------------------------------------------
-- 6. 留存分析：队列 × 第 N 日
-- -----------------------------------------------------------------------------
-- 队列的"第 0 日"是用户首次活跃日（first_active_date），不是注册日 —— 数据集里
-- 首活与注册可能有间隔，用首活才能保证 day_0 = cohort_size。
CREATE TABLE IF NOT EXISTS ads_retention_cohort (
  cohort_date    DATE         NOT NULL COMMENT '队列日期 = 用户首次活跃日',
  day_n          INT          NOT NULL COMMENT '第 N 日（0=当日）',
  cohort_size    BIGINT       NOT NULL DEFAULT 0 COMMENT '队列规模（该日首活的用户数）',
  retained_users BIGINT       NOT NULL DEFAULT 0 COMMENT '第 N 日仍活跃的用户数，恒 <= cohort_size',
  retention_rate DECIMAL(9,6) NOT NULL DEFAULT 0 COMMENT 'retained_users / cohort_size',
  PRIMARY KEY (cohort_date, day_n),
  KEY idx_day_n (day_n)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 留存队列（首活日为第 0 日）';

-- -----------------------------------------------------------------------------
-- 7. 点击热力：广告位 × 网格
-- -----------------------------------------------------------------------------
-- 数据源是数据集的 ad_clicks（click_x/click_y/viewport_width/viewport_height）。
-- 坐标先归一化到 0-1 再分桶 —— 不同屏幕尺寸的直接原始坐标不可比：同一个
-- (1200, 800) 在 1920×1080 上是中间偏上，在 1280×800 上已经出屏了。
--
-- 维度列叫 placement 而不是 page_name：ad_clicks 里只有广告位
-- （home_banner/home_recommend/search_top/order_success），没有"页面"这个概念。
-- 早先这里是 page_name，是照搬 events 表的形状留下的错 —— 数据源里根本没有那一列。
CREATE TABLE IF NOT EXISTS ads_click_grid (
  dt         DATE        NOT NULL,
  placement  VARCHAR(64) NOT NULL COMMENT '广告位：home_banner/home_recommend/search_top/order_success',
  grid_x     INT         NOT NULL COMMENT '横向网格序号 0..grid_size-1',
  grid_y     INT         NOT NULL COMMENT '纵向网格序号 0..grid_size-1',
  grid_size  INT         NOT NULL DEFAULT 20 COMMENT '网格分辨率（每边格数）',
  clicks     BIGINT      NOT NULL DEFAULT 0,
  users      BIGINT      NOT NULL DEFAULT 0 COMMENT '去重用户数；匿名会话为空，故可能小于 clicks',
  PRIMARY KEY (dt, placement, grid_x, grid_y)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 点击热力网格（已归一化）';

-- -----------------------------------------------------------------------------
-- 8. 元数据：告诉前端"有哪些分析维度可选"
-- -----------------------------------------------------------------------------
-- 前端不该硬编码维度清单 —— 加一个维度要同时改 Spark、DDL、前端三处，必然漂移。
CREATE TABLE IF NOT EXISTS ads_dimension_meta (
  subject       VARCHAR(32)  NOT NULL,
  dimension     VARCHAR(64)  NOT NULL,
  dimension_cn  VARCHAR(64)  NOT NULL,
  bucket_unit   VARCHAR(16)  NOT NULL DEFAULT '' COMMENT '区间单位：天/元/次/时',
  remark        VARCHAR(255) NOT NULL DEFAULT '',
  PRIMARY KEY (subject, dimension)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='分布分析可选维度（前端下拉用）';

CREATE TABLE IF NOT EXISTS ads_board_meta (
  board        VARCHAR(64)  NOT NULL,
  board_cn     VARCHAR(64)  NOT NULL,
  metric_unit  VARCHAR(16)  NOT NULL DEFAULT '',
  sort_desc    TINYINT      NOT NULL DEFAULT 1 COMMENT '1=指标越大名次越前',
  PRIMARY KEY (board)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='排行榜可选榜单（前端下拉用）';

-- -----------------------------------------------------------------------------
-- 9. 实时层：Flink 直写（不是 T+1，是"正在发生"）
-- -----------------------------------------------------------------------------
-- 上面的 ADS 表是 Spark 批处理算出来的、T+1；这几张是 Flink 消费 Kafka 时
-- 按**处理时间**窗口滚出来的，延迟以秒计。
-- 注意是处理时间不是事件时间：源端 parallelism=1 且 Kafka 有空闲分区时，
-- 事件时间水位线会被冻住，窗口永远不触发。
CREATE TABLE IF NOT EXISTS t_rt_event_stats_daily (
  dt         DATE        NOT NULL,
  event_name VARCHAR(64) NOT NULL,
  cnt        BIGINT      NOT NULL DEFAULT 0,
  updated_at TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (dt, event_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='实时：当日各事件计数（Flink 5min 滚动）';

CREATE TABLE IF NOT EXISTS t_rt_event_stats_hourly (
  dt         DATE        NOT NULL,
  hour_of_day TINYINT    NOT NULL COMMENT '0-23，UTC',
  event_name VARCHAR(64) NOT NULL,
  cnt        BIGINT      NOT NULL DEFAULT 0,
  updated_at TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (dt, hour_of_day, event_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='实时：逐小时事件计数（Flink 5min 滚动）';

-- 实时在线设备数（Flink 分钟窗口内精确去重，每个事件分钟落一行）
CREATE TABLE IF NOT EXISTS t_rt_online_devices (
  dt          DATE        NOT NULL,
  minute_of_day INT       NOT NULL COMMENT '0-1439，UTC',
  online_uv   BIGINT      NOT NULL DEFAULT 0 COMMENT '该分钟窗口内去重设备数',
  updated_at  TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (dt, minute_of_day)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='实时：分钟级在线设备数';

-- -----------------------------------------------------------------------------
-- 10. 维表落 MySQL：ADS 作业 join 用
-- -----------------------------------------------------------------------------
-- DWD 作业把 Hive 里的 ods.users / ods.restaurants / ods.menu_items 规整后写这里，
-- Spark SQL 里直接 join，避免每次回数据集重扫维表。
-- 维表是全量覆盖写（truncate + insert），没有 dt。
--
-- ⚠️ 主键是**字符串**不是数字：数据集里 id 是带前缀的定长文本
--    （u_000000000001 / r_00000001 / dish_00000065）。写成 BIGINT 会在装载时
--    静默变成 NULL 或 0，然后所有 join 都匹配不上。
-- 规模：users 1,000,000 / restaurants 20,945 / menu_items 418,975（manifest.json）。
CREATE TABLE IF NOT EXISTS dim_user (
  user_id          VARCHAR(64)  NOT NULL COMMENT 'u_xxxxxxxxxxxx',
  register_time    DATETIME     NULL COMMENT '注册时间（UTC）',
  register_dt      DATE         NULL COMMENT '注册日期（衍生，用于"窗口内新增"口径）',
  register_channel VARCHAR(32)  NULL COMMENT 'app_store/wechat_mini/h5/web/friend_invite',
  gender           VARCHAR(8)   NULL COMMENT 'male/female',
  birth_year       SMALLINT     NULL COMMENT '约 8% 为空',
  age_band         VARCHAR(16)  NULL COMMENT '衍生：<18/18-24/25-34/35-44/45-54/55+/未知',
  city             VARCHAR(32)  NULL,
  province         VARCHAR(32)  NULL,
  district         VARCHAR(32)  NULL,
  device_type      VARCHAR(16)  NULL COMMENT 'mobile/desktop/tablet',
  os_type          VARCHAR(16)  NULL COMMENT 'android/ios/windows/mac',
  price_level      TINYINT      NULL COMMENT '习惯消费档位 1(低)-5(高)',
  cuisine_pref_top VARCHAR(32)  NULL COMMENT '最偏好菜系',
  activity_tier    VARCHAR(16)  NULL COMMENT 'very_active/active/casual/dormant',
  is_anonymous     TINYINT      NOT NULL DEFAULT 0 COMMENT '游客账号（未绑手机）',
  last_active_time DATETIME     NULL,
  updated_at       TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (user_id),
  KEY idx_register_dt (register_dt),
  KEY idx_city (city),
  KEY idx_activity_tier (activity_tier)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='维表：用户属性（全量覆盖）';

CREATE TABLE IF NOT EXISTS dim_restaurant (
  restaurant_id  VARCHAR(64)   NOT NULL COMMENT 'r_xxxxxxxx',
  restaurant_name VARCHAR(255) NULL,
  brand_name     VARCHAR(128)  NULL COMMENT '连锁品牌；独立店为空',
  is_chain       TINYINT       NOT NULL DEFAULT 0,
  cuisine        VARCHAR(64)   NULL COMMENT '菜系',
  price_level    TINYINT       NULL COMMENT '价格档位 1-5',
  price_band     VARCHAR(16)   NULL COMMENT '衍生：由 price_level 转成可读档位',
  city           VARCHAR(32)   NULL,
  province       VARCHAR(32)   NULL,
  district       VARCHAR(32)   NULL,
  avg_rating     DECIMAL(3,2)  NULL COMMENT '约 3% 为空',
  rating_count   INT           NULL,
  monthly_sales  INT           NULL COMMENT '近 30 天订单量',
  delivery_fee   DECIMAL(10,2) NULL,
  min_order_amount DECIMAL(10,2) NULL,
  open_date      DATE          NULL,
  meal_tags      VARCHAR(128)  NULL COMMENT '逗号分隔的供餐时段',
  scene_tags     VARCHAR(128)  NULL COMMENT '逗号分隔的用餐场景',
  status         VARCHAR(16)   NULL COMMENT 'open/paused/closed',
  updated_at     TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (restaurant_id),
  KEY idx_city (city),
  KEY idx_cuisine (cuisine)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='维表：餐厅属性（全量覆盖）';

CREATE TABLE IF NOT EXISTS dim_menu_item (
  item_id        VARCHAR(64)   NOT NULL COMMENT 'dish_xxxxxxxx',
  restaurant_id  VARCHAR(64)   NULL,
  cuisine        VARCHAR(64)   NULL COMMENT '菜系（数据集里冗余了一份）',
  category       VARCHAR(64)   NULL COMMENT '菜品分类',
  item_name      VARCHAR(255)  NULL,
  price          DECIMAL(10,2) NULL COMMENT '标价',
  original_price DECIMAL(10,2) NULL COMMENT '折前价',
  is_signature   TINYINT       NOT NULL DEFAULT 0 COMMENT '招牌菜',
  is_available   TINYINT       NOT NULL DEFAULT 1 COMMENT '在售',
  sales_count    INT           NULL COMMENT '累计销量',
  taste_tags     VARCHAR(128)  NULL,
  meal_time_tag  VARCHAR(128)  NULL,
  scene_tag      VARCHAR(128)  NULL,
  sort_order     INT           NULL COMMENT '在该分类内的排序',
  updated_at     TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (item_id),
  KEY idx_restaurant (restaurant_id),
  KEY idx_category (category)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='维表：菜品属性（全量覆盖）';

-- -----------------------------------------------------------------------------
-- 11. 运维：作业运行流水
-- -----------------------------------------------------------------------------
-- 每个 Spark 作业跑完写一行（JobRunStatsWriter）。它回答的是数仓里最难查的一类
-- 问题 —— "这张表是空的，是没跑、跑失败了、还是跑了但读到 0 行？"
-- in=1352700 out=0 和"没有这一行"是两回事，后者是作业根本没起来。
--
-- 写在同一个库（而不是单独建一个 meta 库）是刻意的：出事的时候人只想连一个
-- 数据源。写失败**不会**让作业失败（见 JobRunStatsWriter 的 catch）——
-- 统计表不该有能力搞挂一个已经算完的作业。
--
-- dt 是作业**处理**的业务日期（yyyy-MM-dd），不是运行日期：补跑 11-01 的数据
-- 时 dt=2026-11-01，run_time 才是"什么时候跑的"。两者分开才能看出一段分区
-- 是当天跑出来的还是三天后补的。
CREATE TABLE IF NOT EXISTS t_job_run_stats (
  id           BIGINT       NOT NULL AUTO_INCREMENT,
  job_name     VARCHAR(64)  NOT NULL COMMENT '作业类名，如 DwdBuildJob',
  dt           DATE         NULL COMMENT '处理的业务日期（UTC）；无日期概念的作业为 NULL',
  input_rows   BIGINT       NOT NULL DEFAULT 0,
  output_rows  BIGINT       NOT NULL DEFAULT 0,
  target_store VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '产物落在哪：hive / mysql / hbase / redis',
  duration_ms  BIGINT       NOT NULL DEFAULT 0,
  summary_json TEXT         NULL COMMENT '自由格式摘要，各作业自己拼',
  run_time     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '实际运行时刻',
  PRIMARY KEY (id),
  KEY idx_job_run (job_name, run_time),
  KEY idx_dt (dt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='作业运行流水（每次 Spark 作业一行）';

-- -----------------------------------------------------------------------------
-- 12. 分块回填 checkpoint
-- -----------------------------------------------------------------------------
-- 365 天不能一次跑完：ODS/DWD 只做 7 天 staging，ADS 入 MySQL 后立即删。
-- 这张表记录每个 chunk 是否成功，runner 启动时跳过 status=success 的 chunk。
-- `row_count` 不用 `rows`：MySQL 8.0 把 ROWS 列进了保留字。
CREATE TABLE IF NOT EXISTS etl_checkpoint (
  job_name     VARCHAR(64)  NOT NULL COMMENT '回填任务名，如 events-365d',
  chunk_start  DATE         NOT NULL COMMENT 'chunk 起始 dt（含）',
  chunk_end    DATE         NOT NULL COMMENT 'chunk 结束 dt（含）',
  status       VARCHAR(16)  NOT NULL DEFAULT 'pending' COMMENT 'pending/running/success/failed',
  row_count    BIGINT       NOT NULL DEFAULT 0 COMMENT 'chunk 产出的 dwd_event 行数',
  attempts     INT          NOT NULL DEFAULT 0 COMMENT '已尝试次数',
  note         VARCHAR(512) NOT NULL DEFAULT '' COMMENT '失败原因/备注',
  started_at   TIMESTAMP    NULL,
  finished_at  TIMESTAMP    NULL,
  updated_at   TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (job_name, chunk_start, chunk_end),
  KEY idx_status (job_name, status),
  KEY idx_end (job_name, chunk_end)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='365 天分块回填 checkpoint（每 chunk 一行）';
