-- Seed data for Spark Pipeline ODS tables
-- Used by: spark-pipeline kafka-to-ods Job
-- Source: scripts/data-generator (synthetic data generator)

DROP TABLE IF EXISTS ods.ods_track_event;
CREATE TABLE ods.ods_track_event (
    event_id STRING, device_id STRING, user_id STRING, event_type STRING,
    page_url STRING, element_id STRING, restaurant_id STRING,
    duration_ms INT, city STRING, district STRING,
    device_type STRING, os_type STRING, extra_data STRING,
    event_time STRING, ip STRING, user_agent STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS ORC;

DROP TABLE IF EXISTS ods.t_restaurant;
CREATE TABLE ods.t_restaurant (
    restaurant_id STRING, name STRING, cuisine_type STRING,
    price_level INT, city STRING, district STRING,
    tags STRING, avg_rating DOUBLE
) STORED AS ORC;

INSERT INTO ods.t_restaurant VALUES
('r001','川味火锅店','火锅',3,'上海','浦东新区','family,date',4.5),
('r002','精致日料','日料',5,'上海','黄浦区','date,business',4.8),
('r003','街边烧烤','烧烤',1,'上海','松江区','family,solo',3.9),
('r004','粤式早餐店','粤菜',2,'上海','徐汇区','family,business',4.2),
('r005','西餐牛排馆','西餐',5,'上海','静安区','date,business',4.7),
('r006','川味小吃','川菜',2,'上海','杨浦区','solo,family',4.0),
('r007','湘菜馆','湘菜',3,'上海','闵行区','family',4.3),
('r008','韩式烤肉','韩料',4,'上海','虹口区','date',4.6),
('r009','东北饺子馆','东北菜',2,'上海','普陀区','solo,family',4.1),
('r010','海鲜大酒楼','海鲜',5,'上海','长宁区','business,date',4.9);

DROP TABLE IF EXISTS ods.t_menu_item;
CREATE TABLE ods.t_menu_item (
    dish_id STRING, restaurant_id STRING, name STRING,
    taste_tags STRING, cuisine_tag STRING, meal_time_tag STRING,
    scene_tag STRING, tags STRING, price DOUBLE
) STORED AS ORC;

INSERT INTO ods.t_menu_item VALUES
('d001','r001','麻辣锅底','辣,麻','火锅','晚餐','family','spicy',88.0),
('d002','r001','毛肚','辣','火锅','晚餐','family','spicy',48.0),
('d003','r002','三文鱼刺身','清淡,鲜','日料','午餐','date','fresh',128.0),
('d004','r002','天妇罗','清淡,香','日料','午餐','date','fried',68.0),
('d005','r003','羊肉串','辣,香','烧烤','夜宵','solo','spicy',5.0),
('d006','r004','肠粉','清淡','粤菜','早餐','business','rice',15.0),
('d007','r005','菲力牛排','香','西餐','晚餐','date','beef',258.0),
('d008','r006','麻婆豆腐','辣,麻','川菜','午餐','solo','spicy',28.0),
('d009','r007','剁椒鱼头','辣,鲜','湘菜','晚餐','family','spicy',68.0),
('d010','r007','小炒肉','辣,香','湘菜','午餐','solo','spicy',32.0),
('d011','r008','烤五花肉','香','韩料','晚餐','date','bbq',98.0),
('d012','r008','石锅拌饭','清淡','韩料','午餐','solo','rice',35.0),
('d013','r009','猪肉白菜饺子','清淡','东北菜','午餐','family','dumpling',22.0),
('d014','r009','锅包肉','香,甜','东北菜','晚餐','family','meat',42.0),
('d015','r010','清蒸石斑鱼','鲜,清淡','海鲜','晚餐','business','steamed',188.0),
('d016','r010','避风塘炒蟹','香,鲜','海鲜','晚餐','date','fried',168.0);

DROP TABLE IF EXISTS ods.t_order;
CREATE TABLE ods.t_order (
    order_id STRING, user_id STRING, device_id STRING,
    restaurant_id STRING, total_amount DOUBLE, actual_amount DOUBLE,
    status STRING, create_time STRING
) STORED AS ORC;

INSERT INTO ods.t_order VALUES
('o001','u001','dev_001','r001',150,136,'completed','20260611'),
('o002','u001','dev_001','r004',25,25,'completed','20260611'),
('o003','u002','dev_002','r002',200,196,'completed','20260611'),
('o004','u002','dev_002','r005',300,258,'completed','20260611'),
('o005','u003','dev_003','r001',200,188,'completed','20260611'),
('o006','u004','dev_004','r004',20,20,'completed','20260611'),
('o007','u004','dev_004','r006',60,56,'completed','20260611'),
('o008','u005','dev_005','r001',120,100,'completed','20260611'),
('o009','u005','dev_005','r005',280,258,'completed','20260611'),
('o010','u002','dev_002','r003',30,30,'completed','20260611'),
('o011','u006','dev_006','r007',100,90,'completed','20260611'),
('o012','u006','dev_006','r009',30,28,'completed','20260611'),
('o013','u007','dev_007','r008',150,133,'completed','20260611'),
('o014','u008','dev_008','r010',350,320,'completed','20260611'),
('o015','u008','dev_008','r002',180,168,'completed','20260611'),
('o016','u009','dev_009','r005',300,280,'completed','20260611'),
('o017','u009','dev_009','r001',130,110,'completed','20260611'),
('o018','u010','dev_010','r003',40,40,'completed','20260611'),
('o019','u010','dev_010','r006',50,45,'completed','20260611'),
('o020','u010','dev_010','r007',120,105,'completed','20260611');
