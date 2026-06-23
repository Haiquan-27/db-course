-- Test data for crowd packet platform integration tests

-- Crowd meta
INSERT INTO t_crowd_meta (crowd_id, name, user_count, gen_time, storage_type) VALUES
('crowd_dinner_spicy_20260605_a3f2', '晚餐辣味偏好人群', 3800000, '2026-06-05 02:00:00', 'hbase'),
('crowd_lunch_light_20260605_b4e1', '午餐清淡偏好人群', 1200000, '2026-06-05 02:00:00', 'hbase'),
('crowd_benchmark_test', '基准测试人群包', 5000000, '2026-06-05 02:00:00', 'hbase');

-- Crowd users
INSERT INTO t_crowd_user (crowd_id, user_id, device_id, tags, add_time) VALUES
('crowd_dinner_spicy_20260605_a3f2', 'u_B4E3A1D02C05', 'd_A3F2B9C01D04', 'dinner,spicy,hotpot', '2026-06-05 02:00:00'),
('crowd_dinner_spicy_20260605_a3f2', 'u_C5F4B2E03D06', 'd_B4G3C0D02E05', 'dinner,spicy,sichuan', '2026-06-05 02:00:01'),
('crowd_dinner_spicy_20260605_a3f2', 'u_D6G5C3F04E07', 'd_C5H4D1E03F06', 'dinner,spicy,hotpot', '2026-06-05 02:00:02'),
('crowd_dinner_spicy_20260605_a3f2', 'u_E7H6D4G05F08', 'd_D6I5E2F04G07', 'dinner,spicy,mala', '2026-06-05 02:00:03'),
('crowd_lunch_light_20260605_b4e1', 'u_F8I7E5H06G09', 'd_E7J6F3G05H08', 'lunch,light,salad', '2026-06-05 02:00:00'),
('crowd_lunch_light_20260605_b4e1', 'u_G9J8F6I07H10', 'd_F8K7G4H06I09', 'lunch,light,soup', '2026-06-05 02:00:01'),
('crowd_benchmark_test', 'u_H10K9G7J08I11', 'd_G9L8H5I07J10', 'benchmark,test', '2026-06-05 02:00:00'),
('crowd_benchmark_test', 'u_I11L10H8K09J12', 'd_H10M9I6J08K11', 'benchmark,test', '2026-06-05 02:00:01');

-- User graph edges
INSERT INTO t_user_graph_edge (user_a, user_b, relationship_type, weight) VALUES
('u_B4E3A1D02C05', 'u_C5F4B2E03D06', 'co_visit', 0.85),
('u_C5F4B2E03D06', 'u_D6G5C3F04E07', 'co_visit', 0.72),
('u_B4E3A1D02C05', 'u_D6G5C3F04E07', 'co_taste', 0.65),
('u_E7H6D4G05F08', 'u_F8I7E5H06G09', 'co_visit', 0.90),
('u_F8I7E5H06G09', 'u_G9J8F6I07H10', 'co_visit', 0.78),
('u_B4E3A1D02C05', 'u_H10K9G7J08I11', 'co_visit', 0.45),
('u_H10K9G7J08I11', 'u_I11L10H8K09J12', 'co_taste', 0.88);

-- Users
INSERT INTO t_user (user_id, phone, nickname, city, district, register_time, password_hash) VALUES
('u_test_001', '13800138001', '测试用户A', '北京', '朝阳区', '2026-01-15 10:30:00', 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');

-- Test advertisers
INSERT INTO t_advertiser (advertiser_id, name, brand, restaurant_ids, balance, status) VALUES
    ('adv_test_001', '海底捞', '海底捞', 'r001,r002', 500000.00, 1),
    ('adv_test_002', '西贝莜面村', '西贝', 'r003,r004', 300000.00, 1),
    ('adv_test_003', '太二酸菜鱼', '太二', 'r005', 200000.00, 1);

-- Test campaigns
INSERT INTO t_ad_campaign (campaign_id, advertiser_id, ad_id, crowd_id, title, content_type, budget, start_time, end_time, status) VALUES
    ('camp_test_001', 'adv_test_001', 'ad_test_001', 'crowd_dinner_spicy_20260605_a3f2', '火锅季满200减50', 'image', 500000.00, '2026-06-01 00:00:00', '2026-06-30 23:59:59', 1),
    ('camp_test_002', 'adv_test_002', 'ad_test_002', 'crowd_lunch_light_20260605_b4e1', '家庭套餐8折优惠', 'image', 300000.00, '2026-06-01 00:00:00', '2026-06-25 23:59:59', 1);

-- Campaign report daily data
INSERT INTO t_campaign_report_daily (campaign_id, stat_date, impressions, clicks, orders, spend, conversions) VALUES
    ('camp_test_001', '2026-06-11', 155000, 5180, 144, 2918.00, 86),
    ('camp_test_001', '2026-06-12', 206000, 5830, 161, 2186.00, 146),
    ('camp_test_001', '2026-06-13', 198000, 4185, 114, 1807.00, 75),
    ('camp_test_001', '2026-06-14', 259000, 7358, 333, 6003.00, 179),
    ('camp_test_001', '2026-06-15', 116000, 4251, 144, 2679.00, 104),
    ('camp_test_001', '2026-06-16', 83000, 1293, 64, 1216.00, 57),
    ('camp_test_001', '2026-06-17', 195000, 5680, 189, 3400.00, 112),
    ('camp_test_002', '2026-06-11', 88000, 2100, 52, 1260.00, 31),
    ('camp_test_002', '2026-06-12', 102000, 2890, 78, 1734.00, 47),
    ('camp_test_002', '2026-06-13', 95000, 2450, 66, 1470.00, 40),
    ('camp_test_002', '2026-06-14', 131000, 3720, 95, 2232.00, 57),
    ('camp_test_002', '2026-06-15', 74000, 1830, 49, 1098.00, 29),
    ('camp_test_002', '2026-06-16', 56000, 1290, 35, 774.00, 21),
    ('camp_test_002', '2026-06-17', 98000, 2760, 73, 1656.00, 44);

-- Campaign report hourly data
INSERT INTO t_campaign_report_hourly (campaign_id, stat_hour, impressions, clicks) VALUES
    ('camp_test_001', '2026-06-17 00', 1200, 38),
    ('camp_test_001', '2026-06-17 01', 800, 25),
    ('camp_test_001', '2026-06-17 02', 500, 15),
    ('camp_test_001', '2026-06-17 03', 400, 12),
    ('camp_test_001', '2026-06-17 04', 350, 10),
    ('camp_test_001', '2026-06-17 05', 600, 18),
    ('camp_test_001', '2026-06-17 06', 2500, 75),
    ('camp_test_001', '2026-06-17 07', 4000, 120),
    ('camp_test_001', '2026-06-17 08', 5500, 165),
    ('camp_test_001', '2026-06-17 09', 6000, 180),
    ('camp_test_001', '2026-06-17 10', 7000, 210),
    ('camp_test_001', '2026-06-17 11', 9500, 285),
    ('camp_test_001', '2026-06-17 12', 12000, 360),
    ('camp_test_001', '2026-06-17 13', 11000, 330),
    ('camp_test_001', '2026-06-17 14', 7500, 225),
    ('camp_test_001', '2026-06-17 15', 6500, 195),
    ('camp_test_001', '2026-06-17 16', 7000, 210),
    ('camp_test_001', '2026-06-17 17', 9500, 285),
    ('camp_test_001', '2026-06-17 18', 13000, 390),
    ('camp_test_001', '2026-06-17 19', 15000, 450),
    ('camp_test_001', '2026-06-17 20', 14000, 420),
    ('camp_test_001', '2026-06-17 21', 11000, 330),
    ('camp_test_001', '2026-06-17 22', 7000, 210),
    ('camp_test_001', '2026-06-17 23', 3500, 105);

-- Track events for dashboard stats
INSERT INTO t_track_event (event_id, device_id, user_id, event_type, page_url, restaurant_id, city, event_time) VALUES
    ('evt_d001', 'd_test_001', 'u_test_001', 'page_view', '/home', NULL, '北京', '2026-06-17 10:30:00'),
    ('evt_d002', 'd_test_001', 'u_test_001', 'click', '/home', 'r_00000001', '北京', '2026-06-17 10:31:00'),
    ('evt_d003', 'd_test_001', 'u_test_001', 'search', '/search', NULL, '北京', '2026-06-17 10:32:00'),
    ('evt_d004', 'd_test_001', 'u_test_001', 'order', '/order', 'r_00000001', '北京', '2026-06-17 10:35:00'),
    ('evt_d005', 'd_test_002', 'u_test_002', 'page_view', '/home', NULL, '上海', '2026-06-17 11:00:00'),
    ('evt_d006', 'd_test_002', 'u_test_002', 'click', '/restaurant/r_00000002', 'r_00000002', '上海', '2026-06-17 11:02:00'),
    ('evt_d007', 'd_test_003', NULL, 'page_view', '/home', NULL, '广州', '2026-06-17 12:00:00'),
    ('evt_d008', 'd_test_003', NULL, 'search', '/search', NULL, '广州', '2026-06-17 12:05:00');
