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
