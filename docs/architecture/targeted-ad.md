# 定向广告与推荐链路

单实例固定策略：**HBase + Neo4j + MongoDB**，没有存储后端切换或 MySQL 备选实现。

## 参与组件

| 组件 | 用途 | 位置 |
|------|------|------|
| HBase | 人群包明细、ALS 推荐结果 | `crowd:crowd_packet`（N2 Master + N2/N3 RS） |
| Neo4j | 用户—菜品—餐厅关系图，图扩展召回 | `bolt://n3:7687` |
| MongoDB | 广告创意素材、投放计费记录 | `mongodb://n3:27017` |
| crowd-api | 统一查询与投放接口 | `n1:8081` |

## 链路

1. Spark 人群包作业把结果写入 HBase `crowd:crowd_packet`，ALS 作业写推荐表。
2. Spark/Neo4j 作业从 Hive 构建用户—菜品—餐厅图，写入 Neo4j。
3. dining-api 在展示广告位时 HTTP 调用 crowd-api；crowd-api 从 HBase 取人群/推荐，从 Neo4j 做图扩展，从 MongoDB 取创意与计费。
4. 前端广告看板展示投放效果，数据来自 crowd-api 的 MySQL 统计表。

## 不作为教学对比项

- 原项目中的 `X-Crowd-Backend` / `X-Graph-Backend` / `X-Ad-Backend` 请求头、`@StorageBackend` 注解、MySQL 备选 impl、基准压测页面与 Admin 切换接口均已删除。
- 计费固定走 MongoDB；人群/推荐固定走 HBase；图查询固定走 Neo4j。
