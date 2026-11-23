-- Canonical MySQL schema for db_course_crowd (native 3-VM deployment).
-- Mirrors db-course-crowd/src/test/resources/schema.sql (MySQL 8 compatible).
-- The benchmark/stress comparison table is intentionally not created.

CREATE TABLE IF NOT EXISTS t_crowd_meta (
    crowd_id VARCHAR(128) PRIMARY KEY,
    name VARCHAR(256),
    description VARCHAR(2048),
    dimensions VARCHAR(1024),
    user_count BIGINT DEFAULT 0,
    gen_time DATETIME,
    expire_time DATETIME,
    storage_type VARCHAR(32),
    freshness_score DOUBLE DEFAULT NULL
);

CREATE TABLE IF NOT EXISTS t_crowd_user (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    crowd_id VARCHAR(128) NOT NULL,
    user_id VARCHAR(64) NOT NULL,
    device_id VARCHAR(64),
    tags VARCHAR(1024),
    add_time DATETIME
);

CREATE TABLE IF NOT EXISTS t_user_graph_edge (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_a VARCHAR(64) NOT NULL,
    user_b VARCHAR(64) NOT NULL,
    relationship_type VARCHAR(32),
    weight DECIMAL(5,2) DEFAULT 1.0
);

CREATE TABLE IF NOT EXISTS t_ad_creative (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    ad_id VARCHAR(64) NOT NULL UNIQUE,
    advertiser_id VARCHAR(64),
    campaign_id VARCHAR(64),
    title VARCHAR(512),
    content TEXT,
    targeting TEXT,
    stats TEXT,
    status VARCHAR(32),
    create_time DATETIME,
    update_time DATETIME
);

CREATE TABLE IF NOT EXISTS t_ad_stats (
    ad_id VARCHAR(64) NOT NULL PRIMARY KEY,
    impressions BIGINT NOT NULL DEFAULT 0,
    clicks BIGINT NOT NULL DEFAULT 0,
    spend DECIMAL(14,2) NOT NULL DEFAULT 0.00,
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS t_user (
    user_id VARCHAR(64) PRIMARY KEY,
    phone VARCHAR(20) NOT NULL UNIQUE,
    nickname VARCHAR(128),
    avatar_url VARCHAR(512),
    city VARCHAR(64),
    district VARCHAR(64),
    register_time DATETIME,
    password_hash VARCHAR(128)
);

CREATE TABLE IF NOT EXISTS t_advertiser (
    advertiser_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(256),
    brand VARCHAR(128),
    restaurant_ids TEXT,
    balance DECIMAL(12,2),
    status INT DEFAULT 1
);

CREATE TABLE IF NOT EXISTS t_ad_campaign (
    campaign_id VARCHAR(64) PRIMARY KEY,
    advertiser_id VARCHAR(64),
    ad_id VARCHAR(64),
    crowd_id VARCHAR(128),
    title VARCHAR(512),
    content_type VARCHAR(32),
    budget DECIMAL(12,2),
    start_time DATETIME,
    end_time DATETIME,
    status INT DEFAULT 1
);

-- One row per Spark/Flink job execution; source for the data-volume trend view.
CREATE TABLE IF NOT EXISTS t_job_run_stats (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    job_name VARCHAR(128) NOT NULL,
    dt VARCHAR(8),
    input_rows BIGINT DEFAULT 0,
    output_rows BIGINT DEFAULT 0,
    target_store VARCHAR(32),
    duration_ms BIGINT,
    summary_json TEXT,
    run_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_job_dt (job_name, dt),
    INDEX idx_run_time (run_time)
);

CREATE TABLE IF NOT EXISTS t_campaign_report_daily (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    campaign_id VARCHAR(64) NOT NULL,
    stat_date DATE NOT NULL,
    impressions BIGINT DEFAULT 0,
    clicks BIGINT DEFAULT 0,
    orders INT DEFAULT 0,
    spend DECIMAL(12,2) DEFAULT 0,
    conversions INT DEFAULT 0,
    UNIQUE KEY uk_campaign_date (campaign_id, stat_date)
);

CREATE TABLE IF NOT EXISTS t_campaign_report_hourly (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    campaign_id VARCHAR(64) NOT NULL,
    stat_hour VARCHAR(16) NOT NULL,
    impressions BIGINT DEFAULT 0,
    clicks BIGINT DEFAULT 0,
    UNIQUE KEY uk_campaign_hour (campaign_id, stat_hour)
);
