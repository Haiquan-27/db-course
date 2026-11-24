-- Canonical MySQL schema for db_course_dining (native 3-VM deployment).
-- Mirrors db-course-dining/src/test/resources/schema.sql (MySQL 8 compatible).

CREATE TABLE IF NOT EXISTS t_restaurant (
    restaurant_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    cuisine_type VARCHAR(64),
    price_level INT,
    city VARCHAR(64),
    district VARCHAR(64),
    address VARCHAR(512),
    tags VARCHAR(1024),
    avg_rating DECIMAL(3,2),
    latitude DECIMAL(10,7),
    longitude DECIMAL(10,7),
    is_open TINYINT DEFAULT 1,
    create_time DATETIME,
    sales_count INT DEFAULT 0,
    sort_order INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS t_menu_category (
    category_id VARCHAR(64) PRIMARY KEY,
    restaurant_id VARCHAR(64) NOT NULL,
    name VARCHAR(255) NOT NULL,
    sort_order INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS t_menu_item (
    dish_id VARCHAR(64) PRIMARY KEY,
    restaurant_id VARCHAR(64) NOT NULL,
    category_id VARCHAR(64),
    name VARCHAR(255) NOT NULL,
    image_url VARCHAR(512),
    price DECIMAL(10,2) NOT NULL,
    original_price DECIMAL(10,2),
    description VARCHAR(2048),
    tags VARCHAR(1024),
    taste_tags VARCHAR(512),
    cuisine_tag VARCHAR(64),
    meal_time_tag VARCHAR(64),
    scene_tag VARCHAR(64),
    sales_count INT DEFAULT 0,
    like_count INT DEFAULT 0,
    is_recommended TINYINT DEFAULT 0,
    is_available TINYINT DEFAULT 1,
    sort_order INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS t_menu_sku (
    sku_id VARCHAR(64) PRIMARY KEY,
    dish_id VARCHAR(64) NOT NULL,
    spec_name VARCHAR(128),
    price_delta DECIMAL(10,2) DEFAULT 0
);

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

CREATE TABLE IF NOT EXISTS t_order (
    order_id VARCHAR(64) PRIMARY KEY,
    user_id VARCHAR(64),
    device_id VARCHAR(64),
    restaurant_id VARCHAR(64),
    total_amount DECIMAL(10,2),
    discount_amount DECIMAL(10,2) DEFAULT 0,
    actual_amount DECIMAL(10,2),
    status VARCHAR(32) DEFAULT 'pending',
    remark VARCHAR(512),
    create_time DATETIME,
    pay_time DATETIME,
    complete_time DATETIME
);

CREATE TABLE IF NOT EXISTS t_order_item (
    item_id VARCHAR(64) PRIMARY KEY,
    order_id VARCHAR(64) NOT NULL,
    dish_id VARCHAR(64),
    dish_name VARCHAR(255),
    sku_id VARCHAR(64),
    spec_desc VARCHAR(128),
    quantity INT DEFAULT 1,
    unit_price DECIMAL(10,2)
);

CREATE TABLE IF NOT EXISTS t_track_event (
    event_id VARCHAR(64) PRIMARY KEY,
    device_id VARCHAR(64),
    user_id VARCHAR(64),
    session_id VARCHAR(128),
    event_type VARCHAR(64),
    page_url VARCHAR(1024),
    element_id VARCHAR(128),
    restaurant_id VARCHAR(64),
    duration_ms INT,
    city VARCHAR(64),
    district VARCHAR(64),
    device_type VARCHAR(32),
    os_type VARCHAR(32),
    extra_data TEXT,
    event_time DATETIME,
    ip VARCHAR(64),
    user_agent VARCHAR(1024),
    referrer VARCHAR(1024),
    utm_source VARCHAR(128),
    utm_medium VARCHAR(128),
    utm_campaign VARCHAR(128)
);

CREATE TABLE IF NOT EXISTS t_heatmap_grid (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATE NOT NULL,
    page_url VARCHAR(1024) NOT NULL,
    grid_x SMALLINT NOT NULL,
    grid_y SMALLINT NOT NULL,
    click_count INT NOT NULL DEFAULT 0,
    UNIQUE KEY uk_grid (dt, page_url(255), grid_x, grid_y),
    KEY idx_dt_page (dt, page_url(255))
);

CREATE TABLE IF NOT EXISTS t_heatmap_element (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATE NOT NULL,
    page_url VARCHAR(1024) NOT NULL,
    element_id VARCHAR(128),
    element_xpath VARCHAR(512),
    click_count INT NOT NULL DEFAULT 0,
    UNIQUE KEY uk_element (dt, page_url(255), element_id(64), element_xpath(191)),
    KEY idx_dt_page (dt, page_url(255))
);

CREATE TABLE IF NOT EXISTS t_track_stats_daily (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATE NOT NULL,
    page_url VARCHAR(1024) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    event_count BIGINT NOT NULL DEFAULT 0,
    unique_devices INT NOT NULL DEFAULT 0,
    avg_duration_ms INT,
    UNIQUE KEY uk_stats (dt, page_url(255), event_type),
    KEY idx_dt (dt)
);

CREATE TABLE IF NOT EXISTS t_track_stats_hourly (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATE NOT NULL,
    stat_hour TINYINT NOT NULL,
    page_url VARCHAR(1024) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    event_count BIGINT NOT NULL DEFAULT 0,
    unique_devices INT NOT NULL DEFAULT 0,
    avg_duration_ms INT,
    UNIQUE KEY uk_stats_hourly (dt, stat_hour, page_url(255), event_type),
    KEY idx_dt_hour (dt, stat_hour)
);

CREATE TABLE IF NOT EXISTS t_id_mapping (
    device_id VARCHAR(64) PRIMARY KEY,
    user_id VARCHAR(64),
    first_seen DATETIME,
    first_login_time DATETIME,
    last_active_time DATETIME
);

CREATE TABLE IF NOT EXISTS t_crowd_meta (
    crowd_id VARCHAR(128) PRIMARY KEY,
    name VARCHAR(256),
    description VARCHAR(2048),
    dimensions VARCHAR(1024),
    user_count BIGINT DEFAULT 0,
    gen_time DATETIME,
    expire_time DATETIME,
    storage_type VARCHAR(32),
    freshness_score DOUBLE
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
    ad_id VARCHAR(64) NOT NULL,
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

CREATE TABLE IF NOT EXISTS t_ad_campaign (
    campaign_id VARCHAR(64) PRIMARY KEY,
    advertiser_id VARCHAR(64) NOT NULL,
    ad_id VARCHAR(64),
    crowd_id VARCHAR(128),
    title VARCHAR(512),
    content_type VARCHAR(32),
    budget DECIMAL(12,2),
    start_time DATETIME,
    end_time DATETIME,
    status INT DEFAULT 0
);

CREATE TABLE IF NOT EXISTS t_advertiser (
    advertiser_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(255),
    brand VARCHAR(128),
    restaurant_ids TEXT,
    balance DECIMAL(12,2) DEFAULT 0,
    status INT DEFAULT 1
);

CREATE TABLE IF NOT EXISTS t_user_graph_score (
    user_id VARCHAR(64) PRIMARY KEY,
    neighbor_count INT DEFAULT 0,
    max_similarity DOUBLE DEFAULT 0,
    edge_count INT DEFAULT 0,
    influence_score DOUBLE DEFAULT 0,
    graph_segment VARCHAR(32),
    updated_at DATETIME
);
