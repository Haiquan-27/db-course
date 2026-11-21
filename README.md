# 餐饮广告人群包计算与导出系统（本地 VM 原生部署版）

单实例教学大数据 pipeline：**3 台 Ubuntu 20.04 虚拟机**，所有服务直接安装在 VM 上（无 Docker / K8s / Helm / CI / DolphinScheduler），无学生多租户与存储对比实验。

## 架构

| 层 | 组件 | 节点 |
|----|------|------|
| 业务库 / 数仓元数据 | MySQL（仅 N1） | `192.168.122.31:3306` |
| 缓存 / 实时计数 | Redis | `192.168.122.32:6379` |
| 日志采集 / 消息队列 | Flume → Kafka | `192.168.122.32:9092` |
| 流处理 | Flink | `192.168.122.32:8081` |
| 存储 / 计算 | HDFS + YARN + Hive + Spark | `hdfs://n1:9000`，Hive Metastore `thrift://n1:9083` |
| 批处理调度 | `scripts/run-all.sh` + `scripts/jobs/*.sh`（串行，无调度器） | N1 |
| 服务层 | HBase（人群/推荐）、Neo4j（图）、MongoDB（广告创意/计费） | HBase N2+N3，Neo4j/Mongo N3 |
| 应用 | dining-api `:8080`、crowd-api `:8081`、nginx 前端 `:8082`/`:8083` | N1 |

对外统一用 `192.168.122.*` 访问；集群内部用 `n1/n2/n3`（VM `/etc/hosts` 已配置）。本地机器**不需要**改 `/etc/hosts`。HDFS 的 client authority 固定为 `hdfs://n1:9000`。

## 快速开始

```bash
# 首次：从模板创建本地凭据文件（gitignore，切勿提交）
cp .env.example .env   # 然后填入本机集群的用户名/密码
source .env

# 本地 Fedora：把代码同步到 N1
bash deploy/native/sync.sh

# 在所有 VM 上安装中间件（首次）
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/deploy/native/install.sh'   # 详见 deploy/native/README.md

# 配置 / 初始化 / 安装 systemd 单元
bash deploy/native/configure.sh
bash deploy/native/init-mysql.sh
bash deploy/native/install-services.sh

# 启动全部服务、构建并部署
bash deploy/native/start-all.sh
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/deploy/native/build.sh'

# 跑完整数据链路
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/scripts/run-all.sh'

# 冒烟验证
bash deploy/native/verify.sh
```

详细步骤见 [`deploy/native/README.md`](deploy/native/README.md) 和 [`docs/deployment/handbook.md`](docs/deployment/handbook.md)。

## 服务地址

| 服务 | 地址 |
|------|------|
| 点餐前端 | http://192.168.122.31:8082 |
| 广告前端 | http://192.168.122.31:8083 |
| dining-api | http://192.168.122.31:8080 |
| crowd-api | http://192.168.122.31:8081 |
| HDFS NameNode UI | http://192.168.122.31:9870 |
| YARN UI | http://192.168.122.31:8088 |
| Flink UI | http://192.168.122.32:8081 |
| Neo4j Browser | http://192.168.122.33:7474 |

## 源码结构

```
db-course-common/              共享实体 / DTO / 工具
db-course-dining/              点餐平台 API（8080）
db-course-crowd/               人群包广告 API（8081）
db-course-spark/               Spark 批处理任务（Scala）
db-course-flink/               Flink 流处理任务（Java）
db-course-neo4j/               图构建 / 图扩展任务
db-course-*-frontend/          Vue 3 前端
config/                        中间件初始化 SQL / DDL / 创建表脚本
scripts/jobs/                  从原 DolphinScheduler rawScript 抽取的 15 个作业脚本
scripts/run-all.sh             按依赖顺序串行跑全链路
deploy/native/                 原生部署脚本、systemd 单元、nginx 配置
docs/                          文档（docs/superpowers 为历史设计文档，保留）
```

## 教学

- 面向初学者的完整入门与实操指南：[docs/TEACHING_GUIDE.md](docs/TEACHING_GUIDE.md)（已加入文档站导航）。

## 说明

- 所有服务**同时常驻**，总内存按 6 GiB 分配；N2 余量最小，OOM 时优先给 N2 加 1 GiB。
- 不使用 `X-Student-Id`、按需建库/建表、存储后端切换、性能压测、多租户 onboarding。
- 数据生成器保留 `demo/lab/...` 档位，只生成固定实例的数据。

MIT · 教学项目
