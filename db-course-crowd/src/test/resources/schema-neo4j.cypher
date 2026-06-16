// 创建约束（幂等）
CREATE CONSTRAINT user_unique IF NOT EXISTS FOR (u:User) REQUIRE u.user_id IS UNIQUE;
CREATE CONSTRAINT restaurant_unique IF NOT EXISTS FOR (r:Restaurant) REQUIRE r.restaurant_id IS UNIQUE;

// 创建测试用户和餐厅节点
UNWIND [
  {uid: 'u_test_001', name: 'TestUser1'},
  {uid: 'u_test_002', name: 'TestUser2'},
  {uid: 'u_test_003', name: 'TestUser3'}
] AS u
MERGE (user:User {user_id: u.uid}) SET user.name = u.name;

UNWIND [
  {rid: 'r_test_001', name: 'TestRestaurant1', cuisine: '火锅'},
  {rid: 'r_test_002', name: 'TestRestaurant2', cuisine: '川菜'},
  {rid: 'r_test_003', name: 'TestRestaurant3', cuisine: '日料'}
] AS r
MERGE (rest:Restaurant {restaurant_id: r.rid}) SET rest.name = r.name, rest.cuisine = r.cuisine;

// 创建访问关系
MATCH (u1:User {user_id: 'u_test_001'}), (r1:Restaurant {restaurant_id: 'r_test_001'})
MERGE (u1)-[:VISITED]->(r1);

MATCH (u2:User {user_id: 'u_test_002'}), (r1:Restaurant {restaurant_id: 'r_test_001'})
MERGE (u2)-[:VISITED]->(r1);

MATCH (u2:User {user_id: 'u_test_002'}), (r2:Restaurant {restaurant_id: 'r_test_002'})
MERGE (u2)-[:VISITED]->(r2);

MATCH (u3:User {user_id: 'u_test_003'}), (r2:Restaurant {restaurant_id: 'r_test_002'})
MERGE (u3)-[:VISITED]->(r2);
