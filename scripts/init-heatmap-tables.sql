-- Heatmap & stats aggregation tables (written by Flink, read by dining-api)
-- Execute on db_course_dining database

CREATE TABLE IF NOT EXISTS t_heatmap_grid (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATE NOT NULL COMMENT '日期分区',
    page_url VARCHAR(1024) NOT NULL COMMENT '页面URL',
    grid_x SMALLINT NOT NULL COMMENT '网格X坐标 (0-19)',
    grid_y SMALLINT NOT NULL COMMENT '网格Y坐标 (0-19)',
    click_count INT NOT NULL DEFAULT 0 COMMENT '点击次数',
    UNIQUE KEY uk_grid (dt, page_url(255), grid_x, grid_y),
    KEY idx_dt_page (dt, page_url(255))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='热力图网格聚合表(Flink写入)';

CREATE TABLE IF NOT EXISTS t_heatmap_element (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATE NOT NULL COMMENT '日期分区',
    page_url VARCHAR(1024) NOT NULL COMMENT '页面URL',
    element_id VARCHAR(128) COMMENT '元素ID',
    element_xpath VARCHAR(512) COMMENT '元素XPath',
    click_count INT NOT NULL DEFAULT 0 COMMENT '点击次数',
    UNIQUE KEY uk_element (dt, page_url(255), element_id(64), element_xpath(191)),
    KEY idx_dt_page (dt, page_url(255))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='元素点击排行表(Flink写入)';

CREATE TABLE IF NOT EXISTS t_track_stats_daily (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATE NOT NULL COMMENT '日期分区',
    page_url VARCHAR(1024) NOT NULL COMMENT '页面URL',
    event_type VARCHAR(64) NOT NULL COMMENT '事件类型',
    event_count BIGINT NOT NULL DEFAULT 0 COMMENT '事件总数',
    unique_devices INT NOT NULL DEFAULT 0 COMMENT '去重设备数',
    avg_duration_ms INT COMMENT '平均停留时长(ms)',
    UNIQUE KEY uk_stats (dt, page_url(255), event_type),
    KEY idx_dt (dt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='每日事件统计汇总表(Flink写入)';

CREATE TABLE IF NOT EXISTS t_track_stats_hourly (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATE NOT NULL COMMENT '日期分区',
    stat_hour TINYINT NOT NULL COMMENT '小时 0-23',
    page_url VARCHAR(1024) NOT NULL COMMENT '页面URL',
    event_type VARCHAR(64) NOT NULL COMMENT '事件类型',
    event_count BIGINT NOT NULL DEFAULT 0 COMMENT '事件总数',
    unique_devices INT NOT NULL DEFAULT 0 COMMENT '去重设备数',
    avg_duration_ms INT COMMENT '平均停留时长(ms)',
    UNIQUE KEY uk_stats_hourly (dt, stat_hour, page_url(255), event_type),
    KEY idx_dt_hour (dt, stat_hour)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='小时级事件统计汇总表(Flink 实时写 + Spark 批量回填，看板今日小时趋势用)';
