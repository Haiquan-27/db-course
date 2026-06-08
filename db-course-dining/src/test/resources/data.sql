-- Test data for dining platform integration tests

-- Restaurants (5)
INSERT INTO t_restaurant (restaurant_id, name, cuisine_type, price_level, city, district, address, tags, avg_rating, is_open, sales_count, sort_order) VALUES
('r_001', '老北京炸酱面馆', 'zhongcan', 2, '北京', '朝阳区', '朝阳区建国路88号', '面食,老字号,实惠', 4.5, 1, 12800, 1),
('r_002', '川味火锅城', 'zhongcan', 3, '北京', '海淀区', '海淀区中关村大街66号', '火锅,川菜,辣味', 4.7, 1, 25600, 2),
('r_003', '寿司之神的传承', 'japanese', 4, '上海', '浦东新区', '浦东新区陆家嘴环路100号', '日料,寿司,高端', 4.9, 1, 8900, 3),
('r_004', '意大利披萨屋', 'xican', 2, '上海', '静安区', '静安区南京西路200号', '披萨,意面,西餐', 4.3, 1, 15200, 4),
('r_005', '湘味小馆', 'zhongcan', 1, '深圳', '南山区', '南山区科技园路50号', '湘菜,辣味,快餐', 4.1, 0, 3200, 5);

-- Menu categories
INSERT INTO t_menu_category (category_id, restaurant_id, name, sort_order) VALUES
('cat_001', 'r_001', '招牌面食', 1),
('cat_002', 'r_001', '凉菜', 2),
('cat_003', 'r_001', '饮品', 3),
('cat_004', 'r_002', '锅底', 1),
('cat_005', 'r_002', '荤菜', 2),
('cat_006', 'r_002', '素菜', 3),
('cat_007', 'r_003', '握寿司', 1),
('cat_008', 'r_003', '刺身', 2),
('cat_009', 'r_004', '披萨', 1),
('cat_010', 'r_004', '意面', 2);

-- Menu items (20 dishes)
INSERT INTO t_menu_item (dish_id, restaurant_id, category_id, name, price, original_price, description, tags, sales_count, like_count, is_recommended, is_available) VALUES
-- r_001: 老北京炸酱面馆
('dish_001', 'r_001', 'cat_001', '招牌炸酱面', 22.00, 25.00, '传统老北京炸酱面，黄酱配五花肉丁', '招牌,面食,经典', 5200, 3200, 1, 1),
('dish_002', 'r_001', 'cat_001', '牛肉拉面', 28.00, NULL, '手工拉面配秘制牛肉汤', '面食,牛肉,汤面', 3800, 2100, 0, 1),
('dish_003', 'r_001', 'cat_001', '打卤面', 18.00, NULL, '木耳黄花打卤', '面食,传统', 2100, 1500, 0, 1),
('dish_004', 'r_001', 'cat_002', '拍黄瓜', 8.00, NULL, '蒜泥拍黄瓜', '凉菜,清爽', 4500, 2800, 0, 1),
('dish_005', 'r_001', 'cat_003', '老北京酸梅汤', 6.00, NULL, '冰镇酸梅汤', '饮品,解暑', 6100, 3900, 1, 1),
-- r_002: 川味火锅城
('dish_006', 'r_002', 'cat_004', '麻辣红油锅底', 58.00, 68.00, '正宗四川麻辣锅底', '火锅,锅底,辣味', 8900, 5600, 1, 1),
('dish_007', 'r_002', 'cat_004', '番茄锅底', 48.00, NULL, '酸甜番茄锅底', '火锅,锅底,不辣', 4500, 3200, 0, 1),
('dish_008', 'r_002', 'cat_005', '精品肥牛', 68.00, NULL, '澳洲肥牛卷', '荤菜,牛肉', 12000, 7800, 1, 1),
('dish_009', 'r_002', 'cat_005', '鲜毛肚', 58.00, NULL, '新鲜黄牛毛肚', '荤菜,内脏', 9800, 6500, 1, 1),
('dish_010', 'r_002', 'cat_006', '土豆片', 12.00, NULL, '新鲜土豆片', '素菜,蔬菜', 6500, 2800, 0, 1),
-- r_003: 寿司之神的传承
('dish_011', 'r_003', 'cat_007', '三文鱼握寿司', 38.00, NULL, '挪威三文鱼配醋饭', '寿司,三文鱼,生鱼', 3200, 2900, 1, 1),
('dish_012', 'r_003', 'cat_007', '金枪鱼中腹握寿司', 68.00, 78.00, '蓝鳍金枪鱼中腹', '寿司,金枪鱼,高端', 1800, 1500, 1, 1),
('dish_013', 'r_003', 'cat_008', '三文鱼刺身', 88.00, NULL, '新鲜三文鱼切片', '刺身,三文鱼', 2800, 2400, 1, 1),
('dish_014', 'r_003', 'cat_008', '甜虾刺身', 68.00, NULL, '北海道甜虾', '刺身,甜虾,虾', 2100, 1900, 0, 1),
-- r_004: 意大利披萨屋
('dish_015', 'r_004', 'cat_009', '玛格丽特披萨', 48.00, NULL, '经典番茄芝士披萨', '披萨,经典,芝士', 4200, 3100, 1, 1),
('dish_016', 'r_004', 'cat_009', '火腿蘑菇披萨', 58.00, NULL, '意式火腿配蘑菇', '披萨,火腿,蘑菇', 3500, 2600, 0, 1),
('dish_017', 'r_004', 'cat_010', '肉酱意面', 38.00, NULL, '经典博洛尼亚肉酱面', '意面,肉酱,经典', 3800, 2800, 1, 1),
('dish_018', 'r_004', 'cat_010', '奶油培根意面', 42.00, NULL, '奶油培根配蛋黄', '意面,奶油,培根', 2900, 2200, 0, 1),
-- Uncategorized / general dishes
('dish_019', 'r_001', NULL, '每日例汤', 12.00, NULL, '当日现熬例汤', '汤,每日', 1500, 800, 0, 1),
('dish_020', 'r_005', NULL, '辣椒炒肉', 32.00, NULL, '湖南特色辣椒炒肉', '湘菜,辣味,经典', 1800, 1200, 1, 1);

-- Menu SKUs
INSERT INTO t_menu_sku (sku_id, dish_id, spec_name, price_delta) VALUES
('sku_001', 'dish_001', '大份', 5.00),
('sku_002', 'dish_001', '小份', -4.00),
('sku_003', 'dish_006', '微辣', 0),
('sku_004', 'dish_006', '中辣', 0),
('sku_005', 'dish_006', '特辣', 0);

-- Users (3)
INSERT INTO t_user (user_id, phone, nickname, city, district, register_time, password_hash) VALUES
('u_test_001', '13800138001', '张三', '北京', '朝阳区', '2026-01-15 10:30:00', 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'),
('u_test_002', '13800138002', '李四', '上海', '浦东新区', '2026-02-20 14:00:00', 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'),
('u_test_003', '13800138003', '王五', '深圳', '南山区', '2026-03-10 09:00:00', 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');

-- Orders (2 for testing)
INSERT INTO t_order (order_id, user_id, device_id, restaurant_id, total_amount, discount_amount, actual_amount, status, create_time) VALUES
('o_test_001', 'u_test_001', 'd_test_001', 'r_001', 50.00, 0, 50.00, 'pending', '2026-06-01 12:00:00'),
('o_test_002', 'u_test_002', 'd_test_002', 'r_002', 200.00, 20.00, 180.00, 'paid', '2026-06-02 18:30:00');

-- Order items
INSERT INTO t_order_item (item_id, order_id, dish_id, dish_name, quantity, unit_price) VALUES
('oi_test_001', 'o_test_001', 'dish_001', '招牌炸酱面', 2, 22.00),
('oi_test_002', 'o_test_001', 'dish_005', '老北京酸梅汤', 1, 6.00),
('oi_test_003', 'o_test_002', 'dish_006', '麻辣红油锅底', 1, 58.00),
('oi_test_004', 'o_test_002', 'dish_008', '精品肥牛', 2, 68.00);

-- Track events (10)
INSERT INTO t_track_event (event_id, device_id, user_id, event_type, page_url, restaurant_id, city, event_time) VALUES
('e_test_001', 'd_test_001', 'u_test_001', 'page_view', '/restaurant/list', NULL, '北京', '2026-06-01 10:00:00'),
('e_test_002', 'd_test_001', 'u_test_001', 'click', '/restaurant/detail?id=r_001', 'r_001', '北京', '2026-06-01 10:05:00'),
('e_test_003', 'd_test_001', 'u_test_001', 'search', '/search?keyword=炸酱面', NULL, '北京', '2026-06-01 10:10:00'),
('e_test_004', 'd_test_001', 'u_test_001', 'order', '/order/create', 'r_001', '北京', '2026-06-01 12:00:00'),
('e_test_005', 'd_test_002', 'u_test_002', 'page_view', '/restaurant/list', NULL, '上海', '2026-06-02 18:00:00'),
('e_test_006', 'd_test_002', 'u_test_002', 'click', '/restaurant/detail?id=r_002', 'r_002', '上海', '2026-06-02 18:10:00'),
('e_test_007', 'd_test_002', 'u_test_002', 'order', '/order/create', 'r_002', '上海', '2026-06-02 18:30:00'),
('e_test_008', 'd_test_003', 'u_test_003', 'page_view', '/restaurant/list', NULL, '深圳', '2026-06-03 09:00:00'),
('e_test_009', 'd_test_003', 'u_test_003', 'click', '/restaurant/detail?id=r_005', 'r_005', '深圳', '2026-06-03 09:05:00'),
('e_test_010', 'd_test_003', NULL, 'page_view', '/restaurant/list', NULL, '深圳', '2026-06-03 09:30:00');

-- Crowd meta (for crowd module MySQL tests)
INSERT INTO t_crowd_meta (crowd_id, name, user_count, gen_time, storage_type) VALUES
('crowd_dinner_spicy_20260605_a3f2', '晚餐辣味偏好人群', 3800000, '2026-06-05 02:00:00', 'hbase'),
('crowd_lunch_light_20260605_b4e1', '午餐清淡偏好人群', 1200000, '2026-06-05 02:00:00', 'hbase');

-- Crowd users (for crowd module MySQL tests)
INSERT INTO t_crowd_user (crowd_id, user_id, device_id, tags, add_time) VALUES
('crowd_dinner_spicy_20260605_a3f2', 'u_B4E3A1D02C05', 'd_A3F2B9C01D04', 'dinner,spicy,hotpot', '2026-06-05 02:00:00'),
('crowd_dinner_spicy_20260605_a3f2', 'u_C5F4B2E03D06', 'd_B4G3C0D02E05', 'dinner,spicy,sichuan', '2026-06-05 02:00:01'),
('crowd_dinner_spicy_20260605_a3f2', 'u_D6G5C3F04E07', 'd_C5H4D1E03F06', 'dinner,spicy,hotpot', '2026-06-05 02:00:02'),
('crowd_lunch_light_20260605_b4e1', 'u_E7H6D4G05F08', 'd_D6I5E2F04G07', 'lunch,light,salad', '2026-06-05 02:00:00'),
('crowd_lunch_light_20260605_b4e1', 'u_F8I7E5H06G09', 'd_E7J6F3G05H08', 'lunch,light,soup', '2026-06-05 02:00:01');

-- User graph edges (for crowd module MySQL graph tests)
INSERT INTO t_user_graph_edge (user_a, user_b, relationship_type, weight) VALUES
('u_B4E3A1D02C05', 'u_C5F4B2E03D06', 'co_visit', 0.85),
('u_C5F4B2E03D06', 'u_D6G5C3F04E07', 'co_visit', 0.72),
('u_B4E3A1D02C05', 'u_D6G5C3F04E07', 'co_taste', 0.65),
('u_E7H6D4G05F08', 'u_F8I7E5H06G09', 'co_visit', 0.90);
