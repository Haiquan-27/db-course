# 教程 1: 系统概览与实验准备

> 目标：了解平台架构、确认自己的资源、验证环境可用，然后直接进入实验。

!!! note "基础设施已由教师部署"
    公用层（HDFS/YARN/Kafka/HBase/ZooKeeper/DolphinScheduler/MySQL/Redis/MongoDB/Neo4j/Hive/dining-api/crowd-api×4/nginx/前端）已部署在 namespace `bigdata-infra-mxk`。你不需要部署任何中间件，只需获取学生 ID 并验证环境。

---

## 1. 两个子系统

本平台模拟"餐饮广告人群包计算"业务，包含两个独立子系统：

| 系统 | 角色 | 技术栈 |
|------|------|--------|
| **系统 A：点餐平台**（dining） | 产生业务数据 + 埋点事件 | Spring Boot + MySQL + Redis + Logback |
| **系统 B：人群包计算**（crowd） | 消费事件，计算人群包，提供查询 API | Spring Boot + HBase/MySQL/Neo4j/MongoDB（4 种后端）+ Spark + Flink |

两个系统通过日志文件解耦：dining-api 写 `/var/log/db-course/track/events.log` → Flume → Kafka → Flink/Spark 消费。

### 数据流全景

```
用户浏览器 → dining-api → MySQL (业务) + events.log (埋点)
                              ↓
                          Flume sidecar
                              ↓
                          Kafka (track-raw-<id>)
                              ↓
                    ┌─────────┴─────────┐
                Flink ETL             Spark 批处理
                    ↓                     ↓
              HDFS (Parquet)     Hive ODS/DWS/ADS
                              ↓
                   Spark CrowdComputeJob
                    ↓          ↓          ↓
                HBase      MySQL      Neo4j
                    ↓          ↓          ↓
            crowd-api-hbase  crowd-api-mysql  crowd-api-mysql-graph  crowd-api-mysql-json
                    ↓          ↓          ↓              ↓
                         crowd-frontend (切换后端对比)
```

---

## 2. 我的资源

你的学生 ID（如 `t01`）决定了所有资源的隔离命名：

| 组件 | 隔离方式 | 你的资源（id=`t01`） |
|------|---------|---------------------|
| MySQL | 库名 | `db_course_dining_t01` / `db_course_crowd_t01` |
| HBase | 表前缀 | `crowd:t01_tag` / `crowd:t01_packet`（每租户命名约定；基础总表为 `crowd:crowd_packet`，CF `cf`） |
| Kafka | topic | `track-raw-t01` / `track-clean-t01` |
| HDFS | 目录 | `/db-course/t01/` |
| Redis | key 前缀 | `track:counter:total:t01:20260626` |
| MongoDB | db | `db_t01` |
| Neo4j | label/属性 | `:User_t01` 或 `WHERE n.student_id='t01'` |
| Hive | 库名 | `t01_ods` / `t01_dws` / `t01_ads` |
| DolphinScheduler | project | `db-course-t01` |
| Flink | consumer group | `flink-track-etl-t01` |

完整连接串模板见 [中间件连接串](../deployment/connection-strings.md#5)。

---

## 3. 数据库后端切换 + 全局 ID

这是本平台的核心教学交互——前端一键切换 crowd-api 的存储后端，对比不同数据库。

### 3.1 工作原理

```
① 顶部输入"我的 ID"（如 t01）→ X-Student-Id header → 后端拼表名实现数据隔离
② 顶部选择"数据库后端"（HBase/MySQL/Neo4j/Mongo）→ X-DB-Backend header → nginx 路由
③ 请求到达对应 crowd-api-<backend>-svc（每个 @Profile 一个实例）
④ 该实例连对应数据中间件，返回结果
```

### 3.2 操作步骤

1. 打开 crowd-frontend
2. 顶部输入 **我的 ID**（如 `t01`）
3. 顶部 **数据库后端** 选择器选一个（如 HBase）
4. 操作人群包查询/导出/图表，观察响应
5. 切换到另一个后端（如 MySQL），重复操作，对比**延迟、结果表达力、适用场景**
6. 换一个 ID（如 `li_si`），观察数据完全隔离

### 3.3 四种后端一览

| 前端选择 | Spring Profile | 数据中间件 | 适用场景 |
|---------|---------------|-----------|---------|
| HBase | `hbase` | 公用 HBase | 高吞吐人群包（百万级 userID） |
| MySQL | `mysql` | 公用 MySQL | 关系查询、事务、JSON |
| Neo4j | `neo4j` | 公用 Neo4j | 图遍历、N 度扩展 |
| Mongo | `mongo` | 公用 MongoDB | 文档型广告创意 |

手动测试：

```bash
# 通过 nginx 网关访问，带 header 切换后端
curl -H "X-DB-Backend: hbase"        https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mysql"        https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: neo4j"        https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mongo"        https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mysql-graph"  https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
curl -H "X-DB-Backend: mysql-json"   https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/list
```

---

## 4. 快速验证

确认你的环境可用：

```bash
# 集群：检查公用层 Pod 状态
kubectl -n bigdata-infra-mxk get pods | grep -E "hdfs|yarn|kafka|hbase|dining|crowd-api|mysql|redis|mongo|neo4j"

# 集群：检查你的 MySQL 库
kubectl -n bigdata-infra-mxk exec deploy/mysql -- \
  mysql -uroot -proot -e "SHOW DATABASES LIKE 'db_course_%t01';"

# 集群：检查你的 Kafka topic
kubectl -n bigdata-infra-mxk exec deploy/kafka -- \
  kafka-topics --bootstrap-server localhost:9092 --describe --topic track-raw-t01

# 集群：检查你的 HBase 表
kubectl -n bigdata-infra-mxk exec deploy/hbase -- \
  hbase shell -n -e "list"

# 前端：4 个后端健康检查
for b in hbase mysql neo4j mongo; do
  echo -n "$b: " && curl -s -o /dev/null -w "%{http_code}" \
    -H "X-DB-Backend: $b" https://crowd.cdp.bbt.sspu.edu.cn/api/crowd/suggestions?page=1\&size=1
  echo
done
```

全部 200 / topic 存在 / 库存在 = 环境就绪。

---

## 下一步

环境确认后，进入 [教程 2: 数据库对比实验](02-database-compare.md) 开始动手——对比四种数据库在人群包场景下的性能差异。
