# 部署计划：db-course → bigdata-infra-mxk + data1

> **历史文档 / 已过时。** 本文描述的是 Helm chart 之前的手工 `kubectl apply` 部署顺序，
> 且包含已移除的 DolphinScheduler（批处理改为手工脚本 `scripts/jobs/` + 手工 `run-all.sh`）。
> 现行部署请看 `deploy/helm/` 与 `docs/deployment/handbook.md`。

## 架构总览

```
┌─────────────────────────────────────────────────────────┐
│                  bigdata-infra-mxk (教师管理)              │
│                                                         │
│  ┌──────────┐ ┌──────┐ ┌──────┐ ┌──────┐ ┌──────────┐  │
│  │  MySQL   │ │Redis │ │ ZK   │ │Kafka │ │HDFS NN+DN│  │
│  └──────────┘ └──────┘ └──────┘ └──────┘ └──────────┘  │
│  ┌──────────┐ ┌──────┐ ┌──────┐ ┌────────────────────┐  │
│  │HBase M+R │ │Neo4j │ │Mongo │ │Hive / Flume / DS   │  │
│  └──────────┘ └──────┘ └──────┘ └────────────────────┘  │
│  ┌──────────────────────┐  ┌──────────────────────────┐  │
│  │ dining-api / crowd   │  │ Prometheus / Grafana     │  │
│  │ frontend + nginx     │  │ exporters                │  │
│  └──────────────────────┘  └──────────────────────────┘  │
│  ┌──────────────────────────────────────────────────────┐ │
│  │ Ingress (cdp.bbt.sspu.edu.cn)                       │ │
│  └──────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────┘
           ▲                     ▲
           │  跨 NS FQDN 访问     │
           │  svc.bigdata-infra-  │
           │  mxk.svc.sspu.local │
           │                     │
┌──────────┴─────────────────────┴───────────────────────┐
│                    data1 (学生使用)                       │
│                                                         │
│  ┌─────────────────────────────────────────────────┐    │
│  │ Student ServiceAccounts + RBAC (stu-a/b/c)      │    │
│  │ Student ConfigMap → 指向 bigdata-infra-mxk FQDN │    │
│  │ Student Secrets                                 │    │
│  │ Student Spark Jobs / Neo4j Graph Jobs           │    │
│  └─────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────┘
```

## 资源预估

| 组件 | CPU requests | Memory requests |
|------|-------------|-----------------|
| **Infra (13 组件)** | 5,800m (5.8c) | 11,008Mi (10.8Gi) |
| **Apps (dining×2 + crowd×1 + nginx)** | ~2,000m (2c) | ~2,048Mi (2Gi) |
| **Monitoring (Prometheus + Grafana + exporters)** | ~1,000m (1c) | ~1,024Mi (1Gi) |
| **总计** | **~8.8 cores** | **~14 GiB** |
| **Quota** | **16 cores** | **128 GiB** |
| **余量** | **7.2 cores** | **114 GiB** ✅ |

> 配额充足，无需升级。

## 当前状态

| NS | 状态 | 配额 |
|----|------|------|
| `bigdata-infra-mxk` | 空（仅 kube-root-ca.crt），26min 前创建 | 16c/128Gi ✅ |
| `data1` | 空（仅 kube-root-ca.crt），37h 前创建 | 无配额（需创建） |

---

## 阶段 1：准备 YAML 清单（Namespace 替换）

所有现有 YAML 文件硬编码了 `namespace: cdp-course`，需要做两套替换：

### 1.1 bigdata-infra-mxk 侧（Infra + Apps + Monitoring + Ingress）

**替换范围：** `cdp-course` → `bigdata-infra-mxk`

涉及文件：
```
deploy/k8s/namespace.yaml              → 修改为 bigdata-infra-mxk
deploy/k8s/secrets.yaml                → namespace 替换
deploy/k8s/configmap.yaml              → namespace 替换（服务地址不变，同 NS 内短名可达）
deploy/k8s/infra/*.yaml                → 13 个文件全部 namespace 替换
deploy/k8s/app/*.yaml                  → 4 个文件 namespace 替换
deploy/k8s/nginx-strategy/*.yaml       → namespace 替换
deploy/k8s/monitoring/*.yaml           → namespace 替换
deploy/k8s/ingress/ingress.yaml        → namespace 替换
```

> **关键点：** infra 内部服务间调用（如 dining-api → mysql-svc:3306）使用短名，
> 全部在同一个 NS `bigdata-infra-mxk` 内，**无需改 Service 地址**。

### 1.2 data1 侧（Student RBAC + ConfigMap + Secrets）

**替换范围：** `cdp-course` → `data1`

涉及文件：
```
deploy/k8s/student/student-rbac.yaml   → namespace 替换
deploy/k8s/student/student-deploy-example.yaml → namespace 替换
```

**⚠️ 跨 NS 关键修改：** Student ConfigMap 和 Job 中的服务地址需要改为 FQDN：

| 原短名 | 跨 NS FQDN |
|--------|-----------|
| `mysql-svc:3306` | `mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306` |
| `redis-svc:6379` | `redis-svc.bigdata-infra-mxk.svc.sspu.local:6379` |
| `kafka-svc:9092` | `kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092` |
| `zookeeper-svc:2181` | `zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181` |
| `hdfs-namenode-svc:9000` | `hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000` |
| `neo4j-svc:7687` | `neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687` |
| `mongodb-svc:27017` | `mongodb-svc.bigdata-infra-mxk.svc.sspu.local:27017` |

---

## 阶段 2：部署 Infra（bigdata-infra-mxk）

**使用 teacher.yaml 执行。**

### 2.1 基础资源

```bash
export KUBECONFIG=/home/xmg333/db-course/teacher.yaml
export NS_INFRA=bigdata-infra-mxk
```

```bash
# Secret + ConfigMap
kubectl apply -f secrets.yaml          # namespace 已改为 bigdata-infra-mxk
kubectl apply -f configmap.yaml        # namespace 已改为 bigdata-infra-mxk
```

### 2.2 有状态中间件（按依赖顺序）

```
① MySQL        (无依赖)       → 等待 Ready
② Redis        (无依赖)       → 等待 Ready
③ Zookeeper    (无依赖)       → 等待 Ready
④ Kafka        (依赖 ZK)      → 等待 Ready
⑤ HDFS NN      (无依赖)       → 等待 Ready
⑥ HDFS DN      (依赖 NN)      → 等待 Ready
⑦ HBase Master (依赖 ZK+HDFS) → 等待 Ready
⑧ HBase Region (依赖 Master)  → 等待 Ready
⑨ Neo4j        (无依赖)       → 等待 Ready
⑩ MongoDB      (无依赖)       → 等待 Ready
⑪ Hive Meta    (依赖 MySQL+HDFS)
⑫ Flume        (依赖 Kafka)
⑬ DolphinScheduler (依赖 MySQL+ZK)
```

```bash
# 第一层：无依赖
kubectl apply -f infra/mysql-statefulset.yaml
kubectl apply -f infra/redis-statefulset.yaml
kubectl apply -f infra/zookeeper-statefulset.yaml
kubectl apply -f infra/neo4j-statefulset.yaml
kubectl apply -f infra/mongodb-statefulset.yaml

# 等待第一层就绪
kubectl wait --for=condition=ready pod -l app=mysql -n $NS_INFRA --timeout=300s
kubectl wait --for=condition=ready pod -l app=redis -n $NS_INFRA --timeout=120s
kubectl wait --for=condition=ready pod -l app=zookeeper -n $NS_INFRA --timeout=120s
kubectl wait --for=condition=ready pod -l app=neo4j -n $NS_INFRA --timeout=300s
kubectl wait --for=condition=ready pod -l app=mongodb -n $NS_INFRA --timeout=300s

# 第二层：依赖第一层
kubectl apply -f infra/kafka-statefulset.yaml
kubectl apply -f infra/hdfs-statefulset.yaml

kubectl wait --for=condition=ready pod -l app=kafka -n $NS_INFRA --timeout=300s
kubectl wait --for=condition=ready pod -l app=hdfs-namenode -n $NS_INFRA --timeout=300s
kubectl wait --for=condition=ready pod -l app=hdfs-datanode -n $NS_INFRA --timeout=300s

# 第三层：依赖 HDFS/ZK/Kafka
kubectl apply -f infra/hbase-statefulset.yaml

kubectl wait --for=condition=ready pod -l app=hbase-master -n $NS_INFRA --timeout=300s
kubectl wait --for=condition=ready pod -l app=hbase-regionserver -n $NS_INFRA --timeout=300s

# 第四层：依赖全就绪
kubectl apply -f infra/hive-metastore-deploy.yaml
kubectl apply -f infra/flume-deploy.yaml
kubectl apply -f infra/dolphinscheduler-deploy.yaml
```

### 2.3 应用层

```bash
kubectl apply -f nginx-strategy/strategy-nginx-deploy.yaml
kubectl apply -f app/dining-api-deploy.yaml
kubectl apply -f app/dining-frontend-deploy.yaml
kubectl apply -f app/crowd-api-deploy.yaml
kubectl apply -f app/crowd-frontend-deploy.yaml
```

### 2.4 监控

```bash
kubectl apply -f monitoring/
```

### 2.5 Ingress

```bash
kubectl apply -f ingress/ingress.yaml
```

### 2.6 验证 Infra

```bash
kubectl get pods -n $NS_INFRA
kubectl get svc -n $NS_INFRA
kubectl get ingress -n $NS_INFRA
```

---

## 阶段 3：配置 data1（学生 NS）

### 3.1 创建 ResourceQuota + LimitRange

`data1` 目前没有配额，需要创建：

```yaml
# data1-quota.yaml
apiVersion: v1
kind: ResourceQuota
metadata:
  name: ns-default-quota
  namespace: data1
spec:
  hard:
    requests.cpu: "8"
    requests.memory: "64Gi"
    requests.storage: "100Gi"
    limits.cpu: "16"
    limits.memory: "128Gi"
    count/pods: "50"
    count/services: "10"
    count/configmaps: "50"
    count/secrets: "30"
    count/persistentvolumeclaims: "15"
    count/jobs.batch: "30"
    nfs-client.storageclass.storage.k8s.io/requests.storage: "100Gi"
```

### 3.2 创建 Student ConfigMap（跨 NS 指向）

```yaml
# student-configmap.yaml (部署到 data1)
apiVersion: v1
kind: ConfigMap
metadata:
  name: db-course-config
  namespace: data1
data:
  mysql-host: "mysql-svc.bigdata-infra-mxk.svc.sspu.local"
  mysql-port: "3306"
  mysql-database-dining: "db_course_dining"
  mysql-database-crowd: "db_course_crowd"
  redis-host: "redis-svc.bigdata-infra-mxk.svc.sspu.local"
  redis-port: "6379"
  kafka-bootstrap: "kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092"
  hbase-zk-quorum: "zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181"
  neo4j-uri: "bolt://neo4j-svc.bigdata-infra-mxk.svc.sspu.local:7687"
  mongodb-uri: "mongodb://mongodb-svc.bigdata-infra-mxk.svc.sspu.local:27017"
  hdfs-defaultfs: "hdfs://hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local:9000"
  spring-profiles-active: "hbase"
  flume-agent-name: "a1"
  dolphinscheduler-database-type: "mysql"
```

### 3.3 创建 Student Secrets

```yaml
# student-secrets.yaml (部署到 data1)
apiVersion: v1
kind: Secret
metadata:
  name: db-course-secrets
  namespace: data1
type: Opaque
stringData:
  mysql-root-password: "root"
  mysql-password: "dbcourse123"
  redis-password: ""
  neo4j-password: "password"
  mongodb-password: "mongodb123"
  mongodb-username: "admin"
```

### 3.4 部署 Student RBAC

```bash
# student-rbac.yaml 中 namespace 已改为 data1
kubectl apply -f student/student-rbac.yaml
```

### 3.5 验证 data1

```bash
export NS_STU=data1
kubectl get configmap,secret,serviceaccount,role,rolebinding -n $NS_STU
```

---

## 阶段 4：数据初始化

### 4.1 MySQL 初始化

```bash
# 等待 MySQL 就绪后导入 schema
kubectl exec -n $NS_INFRA mysql-0 -- mysql -uroot -proot -e \
  "CREATE DATABASE IF NOT EXISTS db_course_dining;
   CREATE DATABASE IF NOT EXISTS db_course_crowd;"

# 导入 DDL
kubectl cp config/hive-ddl.sql $NS_INFRA/mysql-0:/tmp/hive-ddl.sql
kubectl exec -n $NS_INFRA mysql-0 -- mysql -uroot -proot db_course_dining < /tmp/hive-ddl.sql
```

### 4.2 Kafka Topic 创建

```bash
kubectl exec -n $NS_INFRA kafka-0 -- kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic track-events --partitions 3 --replication-factor 1
```

### 4.3 HBase 表创建

```bash
kubectl exec -n $NS_INFRA hbase-master-0 -- hbase shell <<EOF
create 'crowd:packet', {NAME=>'cf', VERSIONS=>1, COMPRESSION=>'SNAPPY'}
create 'crowd:tag', {NAME=>'cf', VERSIONS=>1, COMPRESSION=>'SNAPPY'}
exit
EOF
```

### 4.4 MongoDB 初始化

```bash
kubectl cp config/mongodb-init.js $NS_INFRA/mongodb-0:/tmp/init.js
kubectl exec -n $NS_INFRA mongodb-0 -- mongosh -u admin -p mongodb123 /tmp/init.js
```

### 4.5 Neo4j 约束

```bash
kubectl exec -n $NS_INFRA deploy/neo4j -- cypher-shell -u neo4j -p password \
  "$(cat config/neo4j-constraints.cypher)"
```

---

## 阶段 5：验证清单

### 5.1 Infra 连通性

```bash
# 从 data1 NS 发起测试 Pod，验证跨 NS DNS 解析
kubectl run dns-test --image=busybox:1.36 -n data1 --rm -it -- \
  nslookup mysql-svc.bigdata-infra-mxk.svc.sspu.local

kubectl run dns-test --image=busybox:1.36 -n data1 --rm -it -- \
  wget -qO- mysql-svc.bigdata-infra-mxk.svc.sspu.local:3306 || echo "Port reachable"
```

### 5.2 学生权限验证

```bash
# 使用 student.yaml
export KUBECONFIG=/home/xmg333/db-course/student.yaml

# 学生应能：在 data1 创建/管理自己的资源
kubectl run test --image=busybox -n data1 --rm -it -- echo "student access OK"

# 学生不应能：修改 bigdata-infra-mxk
kubectl get pods -n bigdata-infra-mxk  # 应该 Forbidden
```

### 5.3 全量检查

```bash
export KUBECONFIG=/home/xmg333/db-course/teacher.yaml

echo "=== bigdata-infra-mxk ==="
kubectl get pods,svc,ingress -n bigdata-infra-mxk

echo "=== data1 ==="
kubectl get sa,role,rolebinding,configmap,secret -n data1
```

---

## 执行脚本总览

```
teacher.yaml (teacher权限)
    │
    ├── Phase 2: 部署 Infra → bigdata-infra-mxk
    │   ├── secrets + configmap
    │   ├── middleware (分层，按依赖顺序)
    │   ├── apps + nginx
    │   ├── monitoring
    │   └── ingress
    │
    ├── Phase 3: 配置 data1
    │   ├── ResourceQuota + LimitRange
    │   ├── Student ConfigMap (FQDN 指向 infra)
    │   ├── Student Secrets
    │   └── Student RBAC
    │
    ├── Phase 4: 数据初始化
    │   ├── MySQL DDL
    │   ├── Kafka Topics
    │   ├── HBase Tables
    │   ├── MongoDB Init
    │   └── Neo4j Constraints
    │
    └── Phase 5: 验证
        ├── 跨 NS DNS + 连通性
        ├── 学生权限边界
        └── 全量状态检查

student.yaml (student权限)
    │
    └── 学生自行操作
        ├── 提交 Spark Job (data1 NS)
        ├── 提交 Neo4j Graph Job (data1 NS)
        └── 通过 FQDN 访问 infra 服务
```

## 需要修改的文件清单

| 文件 | 修改内容 |
|------|---------|
| `deploy/k8s/namespace.yaml` | `cdp-course` → `bigdata-infra-mxk` |
| `deploy/k8s/secrets.yaml` | `cdp-course` → `bigdata-infra-mxk` |
| `deploy/k8s/configmap.yaml` | `cdp-course` → `bigdata-infra-mxk` |
| `deploy/k8s/infra/*.yaml` (13 个) | `cdp-course` → `bigdata-infra-mxk` |
| `deploy/k8s/app/*.yaml` (4 个) | `cdp-course` → `bigdata-infra-mxk` |
| `deploy/k8s/nginx-strategy/*.yaml` | `cdp-course` → `bigdata-infra-mxk` |
| `deploy/k8s/monitoring/*.yaml` (9 个) | `cdp-course` → `bigdata-infra-mxk` |
| `deploy/k8s/ingress/ingress.yaml` | `cdp-course` → `bigdata-infra-mxk` |
| `deploy/k8s/student/student-rbac.yaml` | `cdp-course` → `data1` |
| `deploy/k8s/student/student-deploy-example.yaml` | `cdp-course` → `data1` + 服务地址改 FQDN |
| `deploy/k8s/instructor-deploy.sh` | NS 变量更新 + 分层部署逻辑 |
| `deploy/k8s/student-deploy.sh` | NS 改 `data1` + 服务地址改 FQDN |
| **新增** `data1-quota.yaml` | data1 的 ResourceQuota + LimitRange |
| **新增** `student-configmap-data1.yaml` | 跨 NS FQDN ConfigMap |
| **新增** `student-secrets-data1.yaml` | data1 的 Secrets |

## 注意事项

1. **跨 NS 访问不需要额外 NetworkPolicy**：K8s 默认允许同集群跨 NS 的 Service DNS 解析和流量
2. **集群域名是 `sspu.local`**（不是 `cluster.local`），FQDN 格式为 `<svc>.<ns>.svc.sspu.local`
3. **Ingress 证书**：`cdp-tls-cert` 需要在 `bigdata-infra-mxk` NS 中存在或重新申请（cert-manager 会自动处理）
4. **PVC 存储类**：默认 `nfs-client`，`bigdata-infra-mxk` 配额允许 200Gi NFS
5. **学生 Spark Job**：`spark.kubernetes.namespace` 需改为 `data1`，ServiceAccount 在 `data1` NS
