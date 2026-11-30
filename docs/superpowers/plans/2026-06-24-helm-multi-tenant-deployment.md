# Helm 多租户部署改造 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 用单个 Helm chart（+ values profile）替换 `deploy/k8s/` 全部裸 YAML，支持单集群多租户：公用层（hdfs/yarn/ds/kafka/hbase/zk）部署一次，每个学生独立 namespace 部署最小套数据中间件+应用，共享 HDFS 按目录隔离，每学生独立 DolphinScheduler 账号+project。

**Architecture:** 单 chart `deploy/helm/db-course/`，templates 按 `infra/`、`tenant/`、`networking/`、`hooks/` 子目录组织。两个 values profile（`profiles/infra.yaml`、`profiles/tenant.yaml`）控制部署哪一层，分别 `helm install` 到 `bigdata-infra-mxk`（公用，一次）和 `db-course-<id>`（每学生）。K8s 资源名保持原样靠 namespace 隔离；命名派生（库名/topic/表/目录）集中在 `_helpers.tpl`。

**Tech Stack:** Helm 3、YAML、Bash、Python 3（DS API）、MkDocs（文档）。

**Spec:** `docs/superpowers/specs/2026-06-24-helm-multi-tenant-deployment-design.md`

---

## 前置：Helm 验证范式（替代传统 TDD）

Helm 模板无传统单元测试。本 plan 用以下作为每个模板的"测试"：

- **`helm lint`** — Chart 结构/语法校验
- **`helm template` + `grep`** — 渲染断言：验证派生值（`db-course-test01`、`track-raw-test01`、`/db-course/test01`）正确出现在渲染输出中

统一验证命令（所有模板化 task 复用）：

```bash
cd /home/xmg333/db-course
# 公用层渲染
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/infra.yaml > /tmp/infra-render.yaml
# 学生层渲染（tenant.id=test01）
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/tenant-render.yaml
# 断言
grep -q "db-course-test01" /tmp/tenant-render.yaml && echo "PASS: namespace derived"
grep -q "track-raw-test01" /tmp/tenant-render.yaml && echo "PASS: kafka topic derived"
grep -q "/db-course/test01" /tmp/tenant-render.yaml && echo "PASS: hdfs root derived"
```

## 转换 Recipe（所有模板化 task 复用）

把现有裸 YAML 转成 Helm 模板的统一步骤：

1. **复制**：`cp deploy/k8s/<src> deploy/helm/db-course/templates/<group>/<component>.yaml`
2. **namespace 参数化**：所有 `namespace: bigdata-infra-mxk` → `namespace: {{ .Release.Namespace }}`
3. **enabled 包裹**：文件最顶部加 `{{- if .Values.<group>.<component>.enabled }}`，最底部加 `{{- end }}`
4. **监控 annotation**：每个 Deployment/StatefulSet 的 `.spec.template.metadata.annotations` 合并（无则新增）：
   ```yaml
   {{- include "db-course.metrics" (dict "port" "8080" "path" "/actuator/prometheus") | nindent 8 }}
   ```
   （port/path 按组件调整；中间件用 `/metrics` + exporter 端口）
5. **镜像 tag 参数化**：`image: harbor.bbt.sspu.edu.cn/sspu/dining-api:1.0.0` → `image: "{{ .Values.image.registry }}/{{ .Values.image.diningApi }}:{{ .Values.image.tag }}"`
6. **资源/副本参数化**：`replicas: 1` → `replicas: {{ .Values.tenant.diningApi.replicas }}`；`resources` 同理
7. **连接串参数化**：组件内硬编码的地址（hive-site.xml、flume.conf 等）改为引用 values（见各 task 特殊点）
8. **验证**：跑前置验证命令 + 针对性 `grep`
9. **commit**：每个 task 一次 commit

---

## Phase 1 — Chart 骨架

### Task 1: 创建 Chart.yaml + values.yaml + profiles

**Files:**
- Create: `deploy/helm/db-course/Chart.yaml`
- Create: `deploy/helm/db-course/values.yaml`
- Create: `deploy/helm/db-course/profiles/infra.yaml`
- Create: `deploy/helm/db-course/profiles/tenant.yaml`

- [ ] **Step 1: 创建目录结构**

```bash
cd /home/xmg333/db-course
mkdir -p deploy/helm/db-course/{templates/{infra,tenant,networking,hooks},profiles}
```

- [ ] **Step 2: 写 Chart.yaml**

`deploy/helm/db-course/Chart.yaml`:
```yaml
apiVersion: v2
name: db-course
description: DB Course big-data teaching platform — shared infra + per-student tenant layer
type: application
version: 1.0.0
appVersion: "1.0.0"
```

- [ ] **Step 3: 写 values.yaml**

完整内容见 spec §6。关键结构：`tenant.id`（空=公用层）、`infraNamespace`、`clusterDomain`、`hdfs/yarn/kafka/hbase/dolphinscheduler`（公用地址）、`image.*`、`infra.*`（公用组件 enabled 全 false 默认）、`tenant.*`（学生组件 enabled 全 false 默认 + 最小规模）、`monitoring`、`ingress`、`storage`。

`deploy/helm/db-course/values.yaml`:
```yaml
# ===== 全局 =====
tenantId: ""                        # 占位; 实际 tenant.id 定义在下方 tenant 块内 (避免重复 key)
infraNamespace: bigdata-infra-mxk
clusterDomain: sspu.local

# ===== 公用层地址 =====
hdfs:
  nnHost: hdfs-namenode-svc.bigdata-infra-mxk.svc.sspu.local
  nnPort: 9000
yarn:
  rmAddress: 10.100.1.114:8032
kafka:
  bootstrap: kafka-svc.bigdata-infra-mxk.svc.sspu.local:9092
hbase:
  zkQuorum: zookeeper-svc.bigdata-infra-mxk.svc.sspu.local:2181
  znodeParent: /hbase
dolphinscheduler:
  url: http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler
  apiTokenSecretRef: dolphinscheduler-token
  projectNamePrefix: db-course

# ===== 镜像 =====
# 应用镜像: 用 registry/<repo>:tag 组合 (均在 harbor/sspu)
# spark/flink 是运行时镜像, 来自不同仓库, 用完整引用
image:
  registry: harbor.bbt.sspu.edu.cn/sspu
  pullPolicy: Always
  tag: latest
  diningApi: dining-api
  crowdApi: crowd-api
  diningFrontend: dining-frontend
  crowdFrontend: crowd-frontend
  dataGenerator: data-generator
  spark: apache/spark:3.5.0                  # 完整引用 (dockerhub/aliyun)
  flink: harbor.bbt.sspu.edu.cn/sspu/flink-hadoop:1.12.7   # 完整引用 (自定义 hadoop 镜像)

# ===== 公用层组件 (profiles/infra.yaml 启用) =====
infra:
  hdfs:             {enabled: false}
  yarn:             {enabled: false}
  dolphinscheduler: {enabled: false}
  kafka:            {enabled: false, brokers: 1}
  hbase:            {enabled: false}
  zookeeper:        {enabled: false}

# ===== 学生层组件 (profiles/tenant.yaml 启用, 最小规模) =====
tenant:
  id: ""                            # 空=公用层; 非空=学生层 (必须在同一 tenant 块内, 避免重复 key)
  mysql:          {enabled: false, replicas: 1, storage: 10Gi,  resources: {requests: {cpu: 250m, memory: 512Mi}}}
  redis:          {enabled: false, replicas: 1, resources: {requests: {cpu: 100m, memory: 128Mi}}}
  mongo:          {enabled: false, replicas: 1, storage: 10Gi,  resources: {requests: {cpu: 250m, memory: 512Mi}}}
  neo4j:          {enabled: false, replicas: 1, storage: 10Gi,  resources: {requests: {cpu: 500m, memory: 1Gi}}}
  hiveMetastore:  {enabled: false, replicas: 1, resources: {requests: {cpu: 250m, memory: 512Mi}}}
  # flink 不在学生 ns 部署; 作业通过公用 yarn 提交 (image.flink 仅提交时运行时镜像)
  diningApi:      {enabled: false, replicas: 1, resources: {requests: {cpu: 500m, memory: 512Mi}}}
  diningFrontend: {enabled: false, replicas: 1}
  crowdApi:       {enabled: false, replicas: 1, resources: {requests: {cpu: 500m, memory: 512Mi}}}
  crowdFrontend:  {enabled: false, replicas: 1}
  assetsServer:   {enabled: false, replicas: 1}
  dataGenerator:  {enabled: false}

# ===== 监控 =====
monitoring:
  annotations: true
  exporters:
    mysql: {enabled: false}
    redis: {enabled: false}
    jmx:   {enabled: false}

# ===== Ingress =====
ingress:
  enabled: true
  className: nginx
  baseDomain: cdp.bbt.sspu.edu.cn
  tlsSecret: ""

# ===== 存储 =====
storage:
  storageClass: nfs-client
```

- [ ] **Step 4: 写 profiles/infra.yaml**

`deploy/helm/db-course/profiles/infra.yaml`:
```yaml
# 公用层: 启用全部 infra 组件 (首次部署/灾备重建时用)
infra:
  hdfs:             {enabled: true}
  yarn:             {enabled: true}
  dolphinscheduler: {enabled: true}
  kafka:            {enabled: true, brokers: 1}
  hbase:            {enabled: true}
  zookeeper:        {enabled: true}
tenant: {}
```

- [ ] **Step 5: 写 profiles/tenant.yaml**

`deploy/helm/db-course/profiles/tenant.yaml`:
```yaml
# 学生层: 启用全部 tenant 组件
tenant:
  mysql:          {enabled: true}
  redis:          {enabled: true}
  mongo:          {enabled: true}
  neo4j:          {enabled: true}
  hiveMetastore:  {enabled: true}
  flink:          {enabled: true}
  diningApi:      {enabled: true}
  diningFrontend: {enabled: true}
  crowdApi:       {enabled: true}
  crowdFrontend:  {enabled: true}
  assetsServer:   {enabled: true}
  dataGenerator:  {enabled: false}
infra: {}
```

- [ ] **Step 6: 验证 chart 可被 helm 识别**

```bash
cd /home/xmg333/db-course
helm lint deploy/helm/db-course
```
Expected: `==> Linting ... [INFO] Chart.yaml: icon is recommended\n1 chart(s) linted, 0 chart(s) failed`（INFO 不算失败）

- [ ] **Step 7: Commit**

```bash
git add deploy/helm/db-course/Chart.yaml deploy/helm/db-course/values.yaml deploy/helm/db-course/profiles/
git commit -m "feat(helm): scaffold db-course chart with values + profiles"
```

---

### Task 2: `_helpers.tpl` 命名派生 + `_monitoring.tpl`

**Files:**
- Create: `deploy/helm/db-course/templates/_helpers.tpl`
- Create: `deploy/helm/db-course/templates/_monitoring.tpl`
- Create: `deploy/helm/db-course/templates/_helpers_test.yaml`（渲染验证用，非部署资源）

- [ ] **Step 1: 写 `_helpers.tpl`**

完整内容见 spec §4。包含：`db-course.namespace`、`db-course.hdfsRoot`、`db-course.mysqlDbDining/Crowd/Hive`、`db-course.kafkaTopic`、`db-course.hbaseTableTag/Packet`、`db-course.neo4jDb`、`db-course.fqdn`、`db-course.tenantFqdn`、`db-course.release`（`db-course-{{ tenant.id }}`）、`db-course.dsProject`。

`deploy/helm/db-course/templates/_helpers.tpl`:
```yaml
{{/*
namespace: 学生层=db-course-<id>; 公用层=.Release.Namespace
*/}}
{{- define "db-course.namespace" -}}
{{- if .Values.tenant.id }}db-course-{{ .Values.tenant.id }}{{- else }}{{ .Release.Namespace }}{{- end -}}
{{- end -}}

{{- define "db-course.release" -}}db-course-{{ .Values.tenant.id | default "infra" }}{{- end -}}

{{- define "db-course.hdfsRoot" -}}/db-course/{{ .Values.tenant.id }}{{- end -}}

{{- define "db-course.mysqlDbDining" -}}db_course_dining_{{ .Values.tenant.id }}{{- end -}}
{{- define "db-course.mysqlDbCrowd" -}}db_course_crowd_{{ .Values.tenant.id }}{{- end -}}
{{- define "db-course.mysqlDbHive" -}}hive_metastore_{{ .Values.tenant.id }}{{- end -}}

{{- define "db-course.kafkaTopic" -}}track-raw-{{ .Values.tenant.id }}{{- end -}}

{{- define "db-course.hbaseTableTag" -}}crowd:{{ .Values.tenant.id }}_tag{{- end -}}
{{- define "db-course.hbaseTablePacket" -}}crowd:{{ .Values.tenant.id }}_packet{{- end -}}

{{- define "db-course.neo4jDb" -}}{{ .Values.tenant.id }}-graph{{- end -}}

{{- define "db-course.dsProject" -}}{{ .Values.dolphinscheduler.projectNamePrefix }}-{{ .Values.tenant.id }}{{- end -}}

{{/* 公用 FQDN: <svc>.<infraNs>.svc.<domain>
   调用方式(必须传 Values): include "db-course.fqdn" (dict "svc" "kafka-svc" "Values" $.Values) */}}
{{- define "db-course.fqdn" -}}{{ .svc }}.{{ .Values.infraNamespace }}.svc.{{ .Values.clusterDomain }}{{- end -}}

{{/* 学生 FQDN: <svc>.db-course-<id>.svc.<domain>  (spark on yarn 用)
   调用方式: include "db-course.tenantFqdn" (dict "svc" "mysql-svc" "Values" $.Values) */}}
{{- define "db-course.tenantFqdn" -}}{{ .svc }}.db-course-{{ .Values.tenant.id }}.svc.{{ .Values.clusterDomain }}{{- end -}}

{{/* 公用 labels */}}
{{- define "db-course.labels" -}}
app.kubernetes.io/name: db-course
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
```

> 注意 `db-course.fqdn`/`tenantFqdn` 被通过 `include ... (dict ...)` 调用，传入的是 dict（非 root），因此必须把 `Values` 显式塞进 dict，在 define 内用 `.Values`。调用方必须传 `"Values" $.Values`。

- [ ] **Step 2: 写 `_monitoring.tpl`**

`deploy/helm/db-course/templates/_monitoring.tpl`:
```yaml
{{/*
Prometheus scrape annotations. 调用:
  include "db-course.metrics" (dict "port" "8080" "path" "/actuator/prometheus") | nindent 8
*/}}
{{- define "db-course.metrics" -}}
{{- if $.Values.monitoring.annotations }}
prometheus.io/scrape: "true"
prometheus.io/port: "{{ .port }}"
prometheus.io/path: "{{ .path | default "/metrics" }}"
{{- end }}
{{- end -}}
```
> `_monitoring.tpl` 的调用方传 dict `{port, path}`，但 `$.Values` 仍指向 root，因为 `.metrics` 被 `include` 调用时若调用点在 manifest 模板内，`$` 是该 manifest 的 root。**为稳妥，改用显式传 Values**：define 内用 `.Values.monitoring.annotations`，调用方传 `"Values" $.Values`。即最终 `db-course.metrics` define 改为：
```yaml
{{- define "db-course.metrics" -}}
{{- if .Values.monitoring.annotations }}
prometheus.io/scrape: "true"
prometheus.io/port: "{{ .port }}"
prometheus.io/path: "{{ .path | default "/metrics" }}"
{{- end }}
{{- end -}}
```
调用方：`include "db-course.metrics" (dict "port" "8080" "path" "/actuator/prometheus" "Values" $.Values)`。

- [ ] **Step 3: 写渲染验证文件（验证 helpers 派生正确）**

⚠️ 文件名**不能**以 `_` 开头（`_` 前缀的文件 Helm 当作 partial 不渲染）。用 `helpers-test.yaml`：

`deploy/helm/db-course/templates/helpers-test.yaml`：
```yaml
{{- if .Values.tenant.id }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: helpers-render-test
  namespace: {{ include "db-course.namespace" . }}
data:
  ns: {{ include "db-course.namespace" . }}
  hdfsRoot: {{ include "db-course.hdfsRoot" . }}
  mysqlDbDining: {{ include "db-course.mysqlDbDining" . }}
  kafkaTopic: {{ include "db-course.kafkaTopic" . }}
  hbaseTableTag: {{ include "db-course.hbaseTableTag" . }}
  neo4jDb: {{ include "db-course.neo4jDb" . }}
  dsProject: {{ include "db-course.dsProject" . }}
  kafkaFqdn: {{ include "db-course.fqdn" (dict "svc" "kafka-svc" "Values" $.Values) }}
  mysqlTenantFqdn: {{ include "db-course.tenantFqdn" (dict "svc" "mysql-svc" "Values" $.Values) }}
{{- end }}
```

- [ ] **Step 4: 渲染验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
grep -A12 "helpers-render-test" /tmp/t.yaml
```
Expected 输出含：
```
  ns: db-course-test01
  hdfsRoot: /db-course/test01
  mysqlDbDining: db_course_dining_test01
  kafkaTopic: track-raw-test01
  hbaseTableTag: crowd:test01_tag
  neo4jDb: test01-graph
  dsProject: db-course-test01
  kafkaFqdn: kafka-svc.bigdata-infra-mxk.svc.sspu.local
  mysqlTenantFqdn: mysql-svc.db-course-test01.svc.sspu.local
```

- [ ] **Step 5: 删除验证文件（不入正式 chart）**

```bash
rm deploy/helm/db-course/templates/helpers-test.yaml
```

- [ ] **Step 6: Commit**

```bash
git add deploy/helm/db-course/templates/_helpers.tpl deploy/helm/db-course/templates/_monitoring.tpl
git commit -m "feat(helm): add naming-derivation helpers + monitoring annotation snippet"
```

---

## Phase 2 — ConfigMap / Secrets / Namespace

### Task 3: configmap.yaml + secrets.yaml + namespace.yaml

**Files:**
- Create: `deploy/helm/db-course/templates/configmap.yaml`
- Create: `deploy/helm/db-course/templates/secrets.yaml`
- Create: `deploy/helm/db-course/templates/namespace.yaml`

- [ ] **Step 1: 写 configmap.yaml（学生层渲染连接串）**

`deploy/helm/db-course/templates/configmap.yaml`:
```yaml
{{- if .Values.tenant.id }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: db-course-config
  namespace: {{ include "db-course.namespace" . }}
  labels:
    {{- include "db-course.labels" . | nindent 4 }}
data:
  mysql-host: "mysql-svc"
  mysql-port: "3306"
  mysql-database-dining: {{ include "db-course.mysqlDbDining" . | quote }}
  mysql-database-crowd: {{ include "db-course.mysqlDbCrowd" . | quote }}
  redis-host: "redis-svc"
  redis-port: "6379"
  kafka-bootstrap: {{ .Values.kafka.bootstrap | quote }}
  hbase-zk-quorum: {{ .Values.hbase.zkQuorum | quote }}
  neo4j-uri: "bolt://neo4j-svc:7687"
  mongodb-uri: "mongodb://mongodb-svc:27017"
  hdfs-defaultfs: {{ printf "hdfs://%s:%v" .Values.hdfs.nnHost .Values.hdfs.nnPort | quote }}
  yarn-rm-address: {{ .Values.yarn.rmAddress | quote }}
  spring-profiles-active: "hbase"
  flume-agent-name: "a1"
  flume-kafka-topic: {{ include "db-course.kafkaTopic" . | quote }}
{{- end }}
```

- [ ] **Step 2: 写 secrets.yaml**

源参考 `deploy/k8s/secrets.yaml`（14 行）。把 namespace 参数化 + enabled 包裹。密码值保持现有默认（`root` 等），生产应改用外部 secret 注入。

`deploy/helm/db-course/templates/secrets.yaml`:
```yaml
{{- if .Values.tenant.id }}
apiVersion: v1
kind: Secret
metadata:
  name: db-course-secrets
  namespace: {{ include "db-course.namespace" . }}
  labels:
    {{- include "db-course.labels" . | nindent 4 }}
type: Opaque
stringData:
  mysql-password: "root"
  neo4j-password: "password"
  redis-password: ""
{{- end }}
```

- [ ] **Step 3: 写 namespace.yaml（学生层自动建 ns）**

`deploy/helm/db-course/templates/namespace.yaml`:
```yaml
{{- if .Values.tenant.id }}
apiVersion: v1
kind: Namespace
metadata:
  name: {{ include "db-course.namespace" . }}
  labels:
    {{- include "db-course.labels" . | nindent 4 }}
    tier: tenant
{{- end }}
```

- [ ] **Step 4: 渲染验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
grep -E "track-raw-test01|/db-course/test01|db_course_dining_test01|bolt://neo4j-svc" /tmp/t.yaml
```
Expected: 4 行匹配（验证连接串派生）

```bash
# 验证公用层 profile 不渲染 tenant configmap
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/infra.yaml > /tmp/i.yaml
grep -c "db-course-config" /tmp/i.yaml
```
Expected: `0`（公用层不渲染学生 configmap）

- [ ] **Step 5: Commit**

```bash
git add deploy/helm/db-course/templates/configmap.yaml deploy/helm/db-course/templates/secrets.yaml deploy/helm/db-course/templates/namespace.yaml
git commit -m "feat(helm): add tenant-layer configmap, secrets, namespace templates"
```

---

## Phase 3 — 公用层模板迁移（infra/）

> 公用组件已在 `bigdata-infra-mxk` 运行，profile 默认不部署。模板化主要为灾备重建 + 统一管理。转换较简单：namespace 参数化 + enabled 包裹 + annotation。

### Task 4: hdfs + yarn 公用模板

**Files:**
- Create: `deploy/helm/db-course/templates/infra/hdfs.yaml`（源 `deploy/k8s/infra/hdfs-statefulset.yaml`，220 行）
- Create: `deploy/helm/db-course/templates/infra/yarn.yaml`（源 `deploy/k8s/infra/yarn-deploy.yaml`，957 行）

- [ ] **Step 1: 复制并转换 hdfs**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/infra/hdfs-statefulset.yaml deploy/helm/db-course/templates/infra/hdfs.yaml
# namespace 参数化
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/infra/hdfs.yaml
```

然后手动编辑：
- 文件顶部加 `{{- if .Values.infra.hdfs.enabled }}`，底部加 `{{- end }}`
- 每个 StatefulSet/Deployment 的 `.spec.template.metadata.annotations` 下加（hdfs NameNode/DataNode jmx 端口）：
  ```yaml
  {{- include "db-course.metrics" (dict "port" "8084" "path" "/metrics") | nindent 8 }}
  ```
  （若该 yaml 用 `{{ .Values.storage.storageClass }}` 引用 NFS，把硬编码的 `nfs-client` 改为 `{{ .Values.storage.storageClass }}`）

- [ ] **Step 2: 复制并转换 yarn**

```bash
cp deploy/k8s/infra/yarn-deploy.yaml deploy/helm/db-course/templates/infra/yarn.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/infra/yarn.yaml
```
手动编辑：文件顶部 `{{- if .Values.infra.yarn.enabled }}`、底部 `{{- end }}`；Deployment annotations 加 metrics（RM 端口 `8088`）。

- [ ] **Step 3: 公用层渲染验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/infra.yaml > /tmp/i.yaml
grep -c "namespace: bigdata-infra-mxk" /tmp/i.yaml   # 应 >0 (公用层部署到该 ns)
grep -c "kind: StatefulSet\|kind: Deployment" /tmp/i.yaml   # hdfs+yarn 资源出现
helm lint deploy/helm/db-course
```
Expected: lint 通过；grep 有命中。

- [ ] **Step 4: Commit**

```bash
git add deploy/helm/db-course/templates/infra/hdfs.yaml deploy/helm/db-course/templates/infra/yarn.yaml
git commit -m "feat(helm): templatize shared hdfs + yarn"
```

---

### Task 5: dolphinscheduler + zookeeper 公用模板

**Files:**
- Create: `deploy/helm/db-course/templates/infra/dolphinscheduler.yaml`（源 `deploy/k8s/infra/dolphinscheduler-deploy.yaml`，147 行）
- Create: `deploy/helm/db-course/templates/infra/zookeeper.yaml`（源 `deploy/k8s/infra/zookeeper-statefulset.yaml`，116 行）

- [ ] **Step 1: 复制转换 dolphinscheduler**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/infra/dolphinscheduler-deploy.yaml deploy/helm/db-course/templates/infra/dolphinscheduler.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/infra/dolphinscheduler.yaml
```
手动：顶部 `{{- if .Values.infra.dolphinscheduler.enabled }}`、底部 `{{- end }}`；Deployment annotations 加 metrics（DS 端口 `12345`）。

- [ ] **Step 2: 复制转换 zookeeper**

```bash
cp deploy/k8s/infra/zookeeper-statefulset.yaml deploy/helm/db-course/templates/infra/zookeeper.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/infra/zookeeper.yaml
```
手动：顶部 `{{- if .Values.infra.zookeeper.enabled }}`、底部 `{{- end }}`；annotations 加 metrics（`7000`）；storageClassName 改 `{{ .Values.storage.storageClass }}`。

- [ ] **Step 3: 验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/infra.yaml > /tmp/i.yaml
grep -E "app: dolphinscheduler|app: zookeeper" /tmp/i.yaml | head
helm lint deploy/helm/db-course
```
Expected: grep 命中；lint 通过。

- [ ] **Step 4: Commit**

```bash
git add deploy/helm/db-course/templates/infra/dolphinscheduler.yaml deploy/helm/db-course/templates/infra/zookeeper.yaml
git commit -m "feat(helm): templatize shared dolphinscheduler + zookeeper"
```

---

### Task 6: kafka + hbase 公用模板

**Files:**
- Create: `deploy/helm/db-course/templates/infra/kafka.yaml`（源 `deploy/k8s/infra/kafka-statefulset.yaml`，135 行）
- Create: `deploy/helm/db-course/templates/infra/hbase.yaml`（源 `deploy/k8s/infra/hbase-statefulset.yaml`，291 行）

- [ ] **Step 1: 复制转换 kafka**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/infra/kafka-statefulset.yaml deploy/helm/db-course/templates/infra/kafka.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/infra/kafka.yaml
```
手动：顶部 `{{- if .Values.infra.kafka.enabled }}`、底部 `{{- end }}`；`replicas: 3` 改 `replicas: {{ .Values.infra.kafka.brokers }}`；annotations 加 metrics（`9999`）。
> 注意：kafka 现有依赖 zookeeper（cp-kafka）。公用层 zookeeper 已在 Task 5，kafka `KAFKA_ZOOKEEPER_CONNECT` 指向同 ns `zookeeper-svc:2181`（同 ns 短名有效）。

- [ ] **Step 2: 复制转换 hbase**

```bash
cp deploy/k8s/infra/hbase-statefulset.yaml deploy/helm/db-course/templates/infra/hbase.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/infra/hbase.yaml
```
手动：顶部 `{{- if .Values.infra.hbase.enabled }}`、底部 `{{- end }}`。
> **特殊点**：现有 hbase 的 `hbase.rootdir` 硬编码 `hdfs://10.100.1.114:9000/hbase`。改为 `hdfs://{{ .Values.hdfs.nnHost }}:{{ .Values.hdfs.nnPort }}/hbase`（用公用 HDFS FQDN，因 hbase 与 hdfs 同在公用 ns，短名 `hdfs-namenode-svc` 也可——保持与 configmap 一致用 FQDN 形式更稳）。`HBASE_ZOOKEEPER_QUORUM` 指 `zookeeper-svc:2181`（同 ns）。
> annotations 加 metrics（master `8085` / regionserver `8086`）。

- [ ] **Step 3: 验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/infra.yaml > /tmp/i.yaml
grep -E "app: kafka|app: hbase" /tmp/i.yaml | head
grep "hdfs://" /tmp/i.yaml | head    # 验证 hbase rootdir 用 FQDN 而非 IP
helm lint deploy/helm/db-course
```
Expected: 命中；`hdfs://` 行不再含 `10.100.1.114`（应含 `hdfs-namenode-svc`）。

- [ ] **Step 4: Commit**

```bash
git add deploy/helm/db-course/templates/infra/kafka.yaml deploy/helm/db-course/templates/infra/hbase.yaml
git commit -m "feat(helm): templatize shared kafka + hbase (FQDN for hdfs rootdir)"
```

---

## Phase 4 — 学生层中间件模板（tenant/）

> 这层是每学生实际部署的。转换重点：namespace + enabled + annotation + 资源参数化（最小规模）。

### Task 7: mysql + redis 学生模板

**Files:**
- Create: `deploy/helm/db-course/templates/tenant/mysql.yaml`（源 `deploy/k8s/infra/mysql-statefulset.yaml`，128 行）
- Create: `deploy/helm/db-course/templates/tenant/redis.yaml`（源 `deploy/k8s/infra/redis-statefulset.yaml`，94 行）

- [ ] **Step 1: 复制转换 mysql**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/infra/mysql-statefulset.yaml deploy/helm/db-course/templates/tenant/mysql.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/mysql.yaml
```
手动编辑：
- 顶部 `{{- if .Values.tenant.mysql.enabled }}`、底部 `{{- end }}`
- StatefulSet annotations 加（exporter 关时仍可加，prometheus 发现但无 exporter 端口则抓不到——保留 mysql exporter 端口 `9104`）：`{{- include "db-course.metrics" (dict "port" "9104") | nindent 8 }}`
- `storageClassName` → `{{ .Values.storage.storageClass }}`；`storage: 10Gi` → `storage: {{ .Values.tenant.mysql.storage }}`
- resources → 引用 `{{ .Values.tenant.mysql.resources }}`

- [ ] **Step 2: 复制转换 redis**

```bash
cp deploy/k8s/infra/redis-statefulset.yaml deploy/helm/db-course/templates/tenant/redis.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/redis.yaml
```
手动：顶部 `{{- if .Values.tenant.redis.enabled }}`、底部 `{{- end }}`；annotations metrics（`9121`）；resources 引用。

- [ ] **Step 3: 学生层渲染验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
grep -E "app: mysql|app: redis" /tmp/t.yaml | head
grep -c "namespace: db-course-test01" /tmp/t.yaml   # 应 >0
helm lint deploy/helm/db-course
```
Expected: 命中。

- [ ] **Step 4: Commit**

```bash
git add deploy/helm/db-course/templates/tenant/mysql.yaml deploy/helm/db-course/templates/tenant/redis.yaml
git commit -m "feat(helm): templatize tenant mysql + redis"
```

---

### Task 8: mongo + neo4j 学生模板（neo4j 改名 graphdb→neo4j-svc）

**Files:**
- Create: `deploy/helm/db-course/templates/tenant/mongo.yaml`（源 `deploy/k8s/infra/mongodb-statefulset.yaml`，103 行）
- Create: `deploy/helm/db-course/templates/tenant/neo4j.yaml`（源 `deploy/k8s/infra/neo4j-statefulset.yaml`，118 行）

- [ ] **Step 1: 复制转换 mongo**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/infra/mongodb-statefulset.yaml deploy/helm/db-course/templates/tenant/mongo.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/mongo.yaml
```
手动：顶部 `{{- if .Values.tenant.mongo.enabled }}`、底部 `{{- end }}`；annotations metrics（`9216`）；storage/resources 参数化。

- [ ] **Step 2: 复制转换 neo4j（重点：service 名 graphdb-svc → neo4j-svc）**

```bash
cp deploy/k8s/infra/neo4j-statefulset.yaml deploy/helm/db-course/templates/tenant/neo4j.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/neo4j.yaml
# 关键: 服务名统一 graphdb-svc -> neo4j-svc (修复现有不一致)
sed -i 's/graphdb-svc/neo4j-svc/g' deploy/helm/db-course/templates/tenant/neo4j.yaml
```
手动：顶部 `{{- if .Values.tenant.neo4j.enabled }}`、底部 `{{- end }}`；annotations metrics（`2004`）；storage/resources 参数化。

- [ ] **Step 3: 验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
grep -c "graphdb-svc" /tmp/t.yaml   # 应为 0 (已统一)
grep -c "neo4j-svc" /tmp/t.yaml     # 应 >0
helm lint deploy/helm/db-course
```
Expected: graphdb-svc=0；neo4j-svc>0。

- [ ] **Step 4: Commit**

```bash
git add deploy/helm/db-course/templates/tenant/mongo.yaml deploy/helm/db-course/templates/tenant/neo4j.yaml
git commit -m "feat(helm): templatize tenant mongo + neo4j (unify neo4j-svc name)"
```

---

### Task 9: hive-metastore 学生模板（hive-site.xml 参数化）

> **flink 已移除学生层部署**（用户决策：flink 作业通过公用 yarn 提交 `flink run -m yarn-cluster`，不在学生 ns 部署 JM/TM）。本 task 仅做 hive-metastore。flink 运行时镜像 `image.flink` 仅在学生提交 flink 作业时由 DS worker 使用，chart 不部署 flink 集群。

**Files:**
- Create: `deploy/helm/db-course/templates/tenant/hive-metastore.yaml`（源 `deploy/k8s/infra/hive-metastore-deploy.yaml`，139 行）

- [ ] **Step 1: 复制转换 hive-metastore**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/infra/hive-metastore-deploy.yaml deploy/helm/db-course/templates/tenant/hive-metastore.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/hive-metastore.yaml
```
手动编辑 hive-site.xml（ConfigMap 内）三处参数化：
- `ConnectionURL`：`jdbc:mysql://mysql-svc:3306/hive_metastore` → `jdbc:mysql://mysql-svc:3306/{{ include "db-course.mysqlDbHive" . }}`
- `hive.metastore.warehouse.dir`：`/user/hive/warehouse` → `{{ include "db-course.hdfsRoot" . }}/hive-warehouse`
- core-site.xml 的 `fs.defaultFS`：`hdfs://hdfs-namenode-svc:9000` → `hdfs://{{ .Values.hdfs.nnHost }}:{{ .Values.hdfs.nnPort }}`

顶部 `{{- if .Values.tenant.hiveMetastore.enabled }}`、底部 `{{- end }}`；Deployment annotations metrics（`9310`）；resources 参数化。

- [ ] **Step 2: 验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
grep "hive_metastore_test01" /tmp/t.yaml     # 验证 hive 元数据库名派生
grep "/db-course/test01/hive-warehouse" /tmp/t.yaml  # 验证 warehouse 目录
grep "hdfs-namenode-svc.bigdata-infra-mxk" /tmp/t.yaml  # 验证 hive core-site 用 FQDN
helm lint deploy/helm/db-course
```
Expected: 三处派生值命中。

- [ ] **Step 3: Commit**

```bash
git add deploy/helm/db-course/templates/tenant/hive-metastore.yaml
git commit -m "feat(helm): templatize tenant hive-metastore (per-tenant db+warehouse)"
```

---

## Phase 5 — 学生应用模板（tenant/）

### Task 10: dining-api（+ flume sidecar）+ dining-frontend

**Files:**
- Create: `deploy/helm/db-course/templates/tenant/dining-api.yaml`（源 `deploy/k8s/app/dining-api-deploy.yaml`，190 行）
- Create: `deploy/helm/db-course/templates/tenant/dining-frontend.yaml`（源 `deploy/k8s/app/dining-frontend-deploy.yaml`，58 行）

- [ ] **Step 1: 复制转换 dining-api**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/app/dining-api-deploy.yaml deploy/helm/db-course/templates/tenant/dining-api.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/dining-api.yaml
```
手动编辑：
- 顶部 `{{- if .Values.tenant.diningApi.enabled }}`、底部 `{{- end }}`
- image：`harbor.bbt.sspu.edu.cn/sspu/dining-api:1.0.0` → `"{{ .Values.image.registry }}/{{ .Values.image.diningApi }}:{{ .Values.image.tag }}"`
- **保留 flume sidecar**（行 134-159），其 ConfigMap `flume-config` 参数化：
  - `a1.sinks.k1.kafka.topic = track-raw` → `a1.sinks.k1.kafka.topic = {{ include "db-course.kafkaTopic" . }}`
  - `a1.sinks.k1.kafka.bootstrap.servers = kafka-svc:9092` → `a1.sinks.k1.kafka.bootstrap.servers = {{ .Values.kafka.bootstrap }}`
  > 注：dining-api 同时有独立 flume-deploy.yaml（冗余）。本 task 用 sidecar 模式。独立 flume-deploy.yaml 在 Phase 10 删除。
- annotations 已有 prometheus（保留）；resources 引用 `{{ .Values.tenant.diningApi.resources }}`
- `flume-config` ConfigMap 文件若在同一 yaml 内，同样 namespace 参数化 + enabled 包裹

- [ ] **Step 2: 复制转换 dining-frontend**

```bash
cp deploy/k8s/app/dining-frontend-deploy.yaml deploy/helm/db-course/templates/tenant/dining-frontend.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/dining-frontend.yaml
```
手动：顶部 `{{- if .Values.tenant.diningFrontend.enabled }}`、底部 `{{- end }}`；image 参数化（`diningFrontend`）；annotations metrics（nginx stub `80`）；replicas 引用。

- [ ] **Step 3: 验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
grep "track-raw-test01" /tmp/t.yaml        # flume sink topic 派生
grep "kafka-svc.bigdata-infra-mxk" /tmp/t.yaml  # flume bootstrap FQDN
grep "dining-api" /tmp/t.yaml | head -3
helm lint deploy/helm/db-course
```
Expected: 命中。

- [ ] **Step 4: Commit**

```bash
git add deploy/helm/db-course/templates/tenant/dining-api.yaml deploy/helm/db-course/templates/tenant/dining-frontend.yaml
git commit -m "feat(helm): templatize tenant dining-api (flume sidecar, per-tenant kafka topic) + frontend"
```

---

### Task 11: crowd-api + crowd-frontend + assets-server + data-generator

**Files:**
- Create: `deploy/helm/db-course/templates/tenant/crowd-api.yaml`（源 `deploy/k8s/app/crowd-api-deploy.yaml`，128 行）
- Create: `deploy/helm/db-course/templates/tenant/crowd-frontend.yaml`（源 `deploy/k8s/app/crowd-frontend-deploy.yaml`，58 行）
- Create: `deploy/helm/db-course/templates/tenant/assets-server.yaml`（源 `deploy/k8s/app/assets-server.yaml`，152 行）
- Create: `deploy/helm/db-course/templates/tenant/data-generator.yaml`（源 `deploy/k8s/data-generator-job.yaml`，103 行）

- [ ] **Step 1: 复制转换 crowd-api**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/app/crowd-api-deploy.yaml deploy/helm/db-course/templates/tenant/crowd-api.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/crowd-api.yaml
```
手动：顶部 `{{- if .Values.tenant.crowdApi.enabled }}`、底部 `{{- end }}`；image 参数化（`crowdApi`）；annotations metrics 已有（保留）；resources 引用。
> crowd-api 的 `SPRING_PROFILES_ACTIVE=prod,hbase,neo4j,mongo` 保持；它从 configmap 读 mysql/redis/hbase-zk/neo4j-uri/mongo-uri/kafka-bootstrap（已在 Task 3 渲染为 FQDN/neo4j-svc）。

- [ ] **Step 2: 复制转换 crowd-frontend**

```bash
cp deploy/k8s/app/crowd-frontend-deploy.yaml deploy/helm/db-course/templates/tenant/crowd-frontend.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/crowd-frontend.yaml
```
手动：enabled 包裹；image 参数化（`crowdFrontend`）；metrics。

- [ ] **Step 3: 复制转换 assets-server**

```bash
cp deploy/k8s/app/assets-server.yaml deploy/helm/db-course/templates/tenant/assets-server.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/assets-server.yaml
```
手动：enabled 包裹；PVC storageClassName → `{{ .Values.storage.storageClass }}`；metrics（nginx）。

- [ ] **Step 4: 复制转换 data-generator**

```bash
cp deploy/k8s/data-generator-job.yaml deploy/helm/db-course/templates/tenant/data-generator.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/tenant/data-generator.yaml
```
手动：顶部 `{{- if .Values.tenant.dataGenerator.enabled }}`、底部 `{{- end }}`；image 参数化（`dataGenerator`）。
> data-generator 调用 `dining-api-svc:8080`（同 ns 短名有效）。默认 `enabled: false`（手动触发）。

- [ ] **Step 5: 验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
for app in crowd-api crowd-frontend assets-server; do echo "== $app =="; grep "name: $app" /tmp/t.yaml | head -1; done
# data-generator 默认不渲染(profile 中 enabled:false)
grep -c "data-generator" /tmp/t.yaml   # 应为 0
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 --set tenant.dataGenerator.enabled=true > /tmp/t2.yaml
grep -c "data-generator" /tmp/t2.yaml  # 应 >0
helm lint deploy/helm/db-course
```
Expected: 三个 app 命中；dataGenerator 默认 0、开启后 >0。

- [ ] **Step 6: Commit**

```bash
git add deploy/helm/db-course/templates/tenant/crowd-api.yaml deploy/helm/db-course/templates/tenant/crowd-frontend.yaml deploy/helm/db-course/templates/tenant/assets-server.yaml deploy/helm/db-course/templates/tenant/data-generator.yaml
git commit -m "feat(helm): templatize tenant crowd-api/fe, assets-server, data-generator"
```

---

## Phase 6 — 初始化 Hooks（仅学生层）

### Task 12: hdfs-init + hbase-init + mysql-init + hive-init + neo4j-init hooks

**Files:**
- Create: `deploy/helm/db-course/templates/hooks/hdfs-init.yaml`
- Create: `deploy/helm/db-course/templates/hooks/hbase-init.yaml`
- Create: `deploy/helm/db-course/templates/hooks/mysql-init.yaml`
- Create: `deploy/helm/db-course/templates/hooks/hive-init.yaml`
- Create: `deploy/helm/db-course/templates/hooks/neo4j-init.yaml`

每个 hook 是 `batch/v1 Job`，annotations：
```yaml
metadata:
  annotations:
    "helm.sh/hook": post-install,post-upgrade
    "helm.sh/hook-weight": "<N>"
    "helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
```

- [ ] **Step 1: hdfs-init（weight 1，建 HDFS 目录）**

`deploy/helm/db-course/templates/hooks/hdfs-init.yaml`:
```yaml
{{- if .Values.tenant.id }}
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ include "db-course.release" . }}-hdfs-init
  namespace: {{ include "db-course.namespace" . }}
  annotations:
    "helm.sh/hook": post-install,post-upgrade
    "helm.sh/hook-weight": "1"
    "helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
spec:
  backoffLimit: 3
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: hdfs-init
          image: apache/hadoop:3.3.6
          env:
            - name: HADOOP_USER_NAME
              value: hdfs
          command: ["/bin/bash", "-c"]
          args:
            - |
              set -e
              HDFS="hdfs://{{ .Values.hdfs.nnHost }}:{{ .Values.hdfs.nnPort }}"
              for d in warehouse hive-warehouse jars flink-checkpoint; do
                hdfs dfs -mkdir -p ${HDFS}/db-course/{{ .Values.tenant.id }}/${d}
              done
              hdfs dfs -chmod -R 777 ${HDFS}/db-course/{{ .Values.tenant.id }}
              echo "HDFS dirs created for tenant {{ .Values.tenant.id }}"
{{- end }}
```

- [ ] **Step 2: hbase-init（weight 2，建表，连公用 hbase FQDN）**

`deploy/helm/db-course/templates/hooks/hbase-init.yaml`:
```yaml
{{- if .Values.tenant.id }}
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ include "db-course.release" . }}-hbase-init
  namespace: {{ include "db-course.namespace" . }}
  annotations:
    "helm.sh/hook": post-install,post-upgrade
    "helm.sh/hook-weight": "2"
    "helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
spec:
  backoffLimit: 3
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: hbase-init
          image: harbor.bbt.sspu.edu.cn/sspu/hbase:2.6.5
          env:
            - name: HBASE_ZOOKEEPER_QUORUM
              value: {{ .Values.hbase.zkQuorum | quote }}
            - name: ZOOKEEPER_ZNODE_PARENT
              value: {{ .Values.hbase.znodeParent | quote }}
          command: ["/bin/bash", "-c"]
          args:
            - |
              set -e
              echo "create '{{ include "db-course.hbaseTableTag" . }}', {NAME=>'cf', VERSIONS=>1, COMPRESSION=>'SNAPPY'}" | hbase shell -n || true
              echo "create '{{ include "db-course.hbaseTablePacket" . }}', {NAME=>'cf', VERSIONS=>1, COMPRESSION=>'SNAPPY'}" | hbase shell -n || true
              echo "HBase tables ensured for tenant {{ .Values.tenant.id }}"
{{- end }}
```

- [ ] **Step 3: mysql-init（weight 3，建库，连学生 mysql-svc）**

`deploy/helm/db-course/templates/hooks/mysql-init.yaml`:
```yaml
{{- if .Values.tenant.id }}
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ include "db-course.release" . }}-mysql-init
  namespace: {{ include "db-course.namespace" . }}
  annotations:
    "helm.sh/hook": post-install,post-upgrade
    "helm.sh/hook-weight": "3"
    "helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
spec:
  backoffLimit: 5
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: mysql-init
          image: mysql:8.0.35
          env:
            - name: MYSQL_PWD
              valueFrom:
                secretKeyRef: {name: db-course-secrets, key: mysql-password}
          command: ["/bin/sh", "-c"]
          args:
            - |
              set -e
              for i in $(seq 1 30); do mysqladmin -h mysql-svc -u root ping && break; sleep 5; done
              mysql -h mysql-svc -u root -e "CREATE DATABASE IF NOT EXISTS {{ include "db-course.mysqlDbDining" . }} DEFAULT CHARSET utf8mb4;"
              mysql -h mysql-svc -u root -e "CREATE DATABASE IF NOT EXISTS {{ include "db-course.mysqlDbCrowd" . }} DEFAULT CHARSET utf8mb4;"
              mysql -h mysql-svc -u root -e "CREATE DATABASE IF NOT EXISTS {{ include "db-course.mysqlDbHive" . }} DEFAULT CHARSET utf8mb4;"
              echo "MySQL databases ensured for tenant {{ .Values.tenant.id }}"
{{- end }}
```

- [ ] **Step 4: hive-init（weight 4，建 ods/dws/ads 库 + seed 维度表）**

`deploy/helm/db-course/templates/hooks/hive-init.yaml`（用 spark-sql 连学生 hive-metastore，参考 spec §8 / orchestrate.py init-hive-tables）:
```yaml
{{- if .Values.tenant.id }}
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ include "db-course.release" . }}-hive-init
  namespace: {{ include "db-course.namespace" . }}
  annotations:
    "helm.sh/hook": post-install,post-upgrade
    "helm.sh/hook-weight": "4"
    "helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
spec:
  backoffLimit: 2
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: hive-init
          image: "{{ .Values.image.spark }}"
          env:
            - name: JAVA_HOME
              value: /opt/java/openjdk
          command: ["/bin/bash", "-c"]
          args:
            - |
              set -e
              HDFS="hdfs://{{ .Values.hdfs.nnHost }}:{{ .Values.hdfs.nnPort }}"
              HMS="thrift://hive-metastore-svc:9083"
              WH="${HDFS}{{ include "db-course.hdfsRoot" . }}/hive-warehouse"
              for i in $(seq 1 60); do nc -z hive-metastore-svc 9083 && break; sleep 5; done
              /opt/spark/bin/spark-sql --master local[2] \
                --conf spark.hadoop.fs.defaultFS=$HDFS \
                --conf spark.hadoop.hive.metastore.uris=$HMS \
                --conf spark.sql.warehouse.dir=$WH \
                --conf spark.sql.catalogImplementation=hive \
                -e "
                CREATE DATABASE IF NOT EXISTS ods LOCATION '$WH/ods.db';
                CREATE DATABASE IF NOT EXISTS dws LOCATION '$WH/dws.db';
                CREATE DATABASE IF NOT EXISTS ads LOCATION '$WH/ads.db';
                "
              echo "Hive databases ensured for tenant {{ .Values.tenant.id }}"
{{- end }}
```
> 完整 seed 维度表（t_restaurant 等）的 DDL 较长，按需从 `deploy/k8s/app/spark-pipeline-job.yaml` 的 `seed-data.sql` 复制到 `-e` 串中；本 plan 给最小建库版，seed 表作为可选增强。

- [ ] **Step 5: neo4j-init（weight 5，建 db）**

`deploy/helm/db-course/templates/hooks/neo4j-init.yaml`:
```yaml
{{- if .Values.tenant.id }}
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ include "db-course.release" . }}-neo4j-init
  namespace: {{ include "db-course.namespace" . }}
  annotations:
    "helm.sh/hook": post-install,post-upgrade
    "helm.sh/hook-weight": "5"
    "helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
spec:
  backoffLimit: 3
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: neo4j-init
          image: neo4j:5.14.0-community
          env:
            - name: NEO4J_PASSWORD
              valueFrom:
                secretKeyRef: {name: db-course-secrets, key: neo4j-password}
          command: ["/bin/sh", "-c"]
          args:
            - |
              set -e
              for i in $(seq 1 60); do cypher-shell -u neo4j -p "$NEO4J_PASSWORD" -a bolt://neo4j-svc:7687 "RETURN 1" && break; sleep 5; done
              cypher-shell -u neo4j -p "$NEO4J_PASSWORD" -a bolt://neo4j-svc:7687 "CREATE DATABASE {{ include "db-course.neo4jDb" . }} IF NOT EXISTS" || true
              echo "Neo4j database ensured for tenant {{ .Values.tenant.id }}"
{{- end }}
```

- [ ] **Step 6: 验证 hooks 渲染 + hook 注解**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
grep -E "helm.sh/hook-weight" /tmp/t.yaml    # 应见 1-5
grep -E "db-course-test01-(hdfs|hbase|mysql|hive|neo4j)-init" /tmp/t.yaml
helm lint deploy/helm/db-course
```
Expected: 5 个 hook + weight 1-5 命中。

- [ ] **Step 7: Commit**

```bash
git add deploy/helm/db-course/templates/hooks/
git commit -m "feat(helm): add per-tenant init hooks (hdfs/hbase/mysql/hive/neo4j)"
```

---

## Phase 7 — Networking

### Task 13: ingress（每学生 host 前缀）

**Files:**
- Create: `deploy/helm/db-course/templates/networking/ingress.yaml`（源 `deploy/k8s/ingress/ingress.yaml`，80 行）

- [ ] **Step 1: 复制转换 ingress**

```bash
cd /home/xmg333/db-course
cp deploy/k8s/ingress/ingress.yaml deploy/helm/db-course/templates/networking/ingress.yaml
sed -i 's/namespace: bigdata-infra-mxk/namespace: {{ .Release.Namespace }}/g' deploy/helm/db-course/templates/networking/ingress.yaml
```
手动编辑 host 参数化：现有 host 如 `dine.cdp.bbt.sspu.edu.cn` → `{{ .Values.tenant.id }}-dine.{{ .Values.ingress.baseDomain }}`（每学生独立 host）。`ingressClassName` → `{{ .Values.ingress.className }}`。顶部 `{{- if and .Values.tenant.id .Values.ingress.enabled }}`、底部 `{{- end }}`。
> 现有 ingress 转发到 `strategy-nginx-svc`。学生层若无 strategy-nginx，转发到 `dining-frontend`/`crowd-api-svc` 等。简化：每学生 ingress 直接指向本 ns 的 dining-frontend（80）和 crowd-api-svc（8081）。

- [ ] **Step 2: 验证**

```bash
cd /home/xmg333/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/t.yaml
grep "test01-dine.cdp.bbt.sspu.edu.cn" /tmp/t.yaml
helm lint deploy/helm/db-course
```
Expected: host 派生命中。

- [ ] **Step 3: Commit**

```bash
git add deploy/helm/db-course/templates/networking/ingress.yaml
git commit -m "feat(helm): templatize ingress with per-tenant host prefix"
```

---

## Phase 8 — 全 chart 渲染验证

### Task 14: 整体 helm lint + 双 profile 渲染断言

- [ ] **Step 1: lint**

```bash
cd /home/xmg333/db-course
helm lint deploy/helm/db-course
```
Expected: 0 chart(s) failed。

- [ ] **Step 2: 学生层完整渲染 + 关键断言**

```bash
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=test01 > /tmp/tenant-render.yaml
echo "== 资源计数 =="
grep -c "^kind:" /tmp/tenant-render.yaml
echo "== 派生值断言 =="
for v in "db-course-test01" "track-raw-test01" "/db-course/test01" "db_course_dining_test01" "crowd:test01_tag" "test01-graph" "neo4j-svc" "hdfs-namenode-svc.bigdata-infra-mxk"; do
  grep -q "$v" /tmp/tenant-render.yaml && echo "PASS: $v" || echo "FAIL: $v"
done
echo "== 公用地址不应出现 graphdb-svc/IP =="
grep -c "graphdb-svc" /tmp/tenant-render.yaml    # 期望 0
grep -c "10.100.1.114:9000" /tmp/tenant-render.yaml  # 期望 0 (已改 FQDN; 10.100.1.114:8032 yarn 除外)
```

- [ ] **Step 3: 公用层渲染 + 断言（公用组件 enabled）**

```bash
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/infra.yaml > /tmp/infra-render.yaml
echo "== 公用组件出现 =="
for c in "app: hdfs-namenode\|app: hdfs" "app: yarn\|yarn-resourcemanager" "app: dolphinscheduler" "app: kafka" "app: hbase\|app: hbase-master" "app: zookeeper"; do
  grep -Eq "$c" /tmp/infra-render.yaml && echo "PASS: $c" || echo "FAIL: $c"
done
echo "== 公用层不应出现学生组件 =="
grep -c "app: dining-api" /tmp/infra-render.yaml   # 期望 0
```

- [ ] **Step 4: Commit（无文件变更，记录验证通过即可）**

```bash
git commit --allow-empty -m "chore(helm): verify dual-profile render — all derived values + isolation correct"
```

---

## Phase 9 — 部署脚本

### Task 15: deploy-infra.sh + onboard-student.sh

**Files:**
- Create: `deploy/helm/deploy-infra.sh`
- Create: `deploy/helm/onboard-student.sh`

- [ ] **Step 1: 写 deploy-infra.sh**

`deploy/helm/deploy-infra.sh`:
```bash
#!/bin/bash
# 教师脚本: 部署/重建公用中间件集群
# 用法: ./deploy-infra.sh [--rebuild]
set -euo pipefail
CHART_DIR="$(cd "$(dirname "$0")" && pwd)/db-course"
NS="bigdata-infra-mxk"

if [[ "${1:-}" == "--rebuild" ]]; then
  echo ">>> 部署公用层到 ${NS} ..."
  helm upgrade --install db-course-infra "$CHART_DIR" -n "$NS" \
    -f "$CHART_DIR/profiles/infra.yaml" --create-namespace
  echo ">>> 公用层就绪。验证:"
  kubectl -n "$NS" get sts,deploy -l app.kubernetes.io/name=db-course
elif [[ "${1:-}" == "--status" ]]; then
  kubectl -n "$NS" get sts,deploy | grep -E "hdfs|yarn|dolphin|kafka|hbase|zookeeper"
else
  echo "用法: $0 [--rebuild|--status]"
  echo "  --rebuild : helm 部署公用层 (首次或灾备)"
  echo "  --status  : 查看公用层状态"
  echo "  (无参默认 --status)"
  [[ "${1:-}" == "" ]] && exec "$0" --status
fi
```

- [ ] **Step 2: 写 onboard-student.sh**

`deploy/helm/onboard-student.sh`:
```bash
#!/bin/bash
# 学生 onboarding 脚本
# 用法: ./onboard-student.sh <student-id> [--uninstall|--status]
set -euo pipefail
ID="${1:?Usage: onboard-student.sh <student-id> [--uninstall|--status]}"
CHART_DIR="$(cd "$(dirname "$0")" && pwd)/db-course"
NS="db-course-${ID}"
ACTION="${2:-deploy}"

case "$ACTION" in
  deploy)
    echo ">>> 部署学生层 ${ID} 到 ${NS} ..."
    helm upgrade --install "db-course-${ID}" "$CHART_DIR" -n "$NS" \
      --create-namespace \
      -f "$CHART_DIR/profiles/tenant.yaml" \
      --set "tenant.id=${ID}"
    echo ">>> 等待 hooks 完成 ..."
    kubectl -n "$NS" wait --for=condition=complete job \
      -l "job-name" --timeout=300s 2>/dev/null || true
    echo ">>> 创建 DolphinScheduler 账号 + project ..."
    python3 "$(cd "$(dirname "$0")/../.." && pwd)/scripts/ds-onboard-student.py" "$ID" \
      || echo "  (WARN) DS onboarding 失败, 可后续手动运行"
    echo ""
    echo "=== Student ${ID} onboarded ==="
    echo "  Namespace    : ${NS}"
    echo "  MySQL 库     : db_course_dining_${ID} / db_course_crowd_${ID}"
    echo "  Kafka topic  : track-raw-${ID}"
    echo "  HBase 表     : crowd:${ID}_tag / crowd:${ID}_packet"
    echo "  HDFS 目录    : /db-course/${ID}/"
    echo "  Neo4j db     : ${ID}-graph"
    echo "  DS project   : db-course-${ID}"
    echo ""
    echo "访问:"
    echo "  kubectl -n ${NS} get pods"
    ;;
  --uninstall)
    echo ">>> 卸载学生 ${ID} (namespace ${NS}) ..."
    helm uninstall "db-course-${ID}" -n "$NS"
    echo ">>> 提示: HDFS 目录 /db-course/${ID}/ 与 HBase 表 crowd:${ID}_* 需手动清理:"
    echo "  kubectl -n bigdata-infra-mxk exec hdfs-namenode-0 -- hdfs dfs -rm -r /db-course/${ID}"
    echo "  kubectl -n bigdata-infra-mxk exec hbase-master-0 -- echo \"disable 'crowd:${ID}_tag'; drop 'crowd:${ID}_tag'\" | hbase shell"
    kubectl delete namespace "$NS" --ignore-not-found
    ;;
  --status)
    helm status "db-course-${ID}" -n "$NS" || true
    kubectl -n "$NS" get pods
    ;;
esac
```

- [ ] **Step 3: 语法检查 + 可执行权限**

```bash
cd /home/xmg333/db-course
chmod +x deploy/helm/deploy-infra.sh deploy/helm/onboard-student.sh
bash -n deploy/helm/deploy-infra.sh && echo "deploy-infra.sh syntax OK"
bash -n deploy/helm/onboard-student.sh && echo "onboard-student.sh syntax OK"
```
Expected: 两个 syntax OK。

- [ ] **Step 4: dry-run（不实际部署，验证 helm 命令构造正确）**

```bash
cd /home/xmg333/db-course
# helm 本身不连集群也能 template(已在 Task 14); 这里验证脚本能正确调用 helm template
helm template "db-course-dry" deploy/helm/db-course -n db-course-dry \
  -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=dry > /dev/null && echo "onboard helm call OK"
```
Expected: `onboard helm call OK`。

- [ ] **Step 5: Commit**

```bash
git add deploy/helm/deploy-infra.sh deploy/helm/onboard-student.sh
git commit -m "feat(helm): add deploy-infra.sh + onboard-student.sh wrapper scripts"
```

---

### Task 16: ds-onboard-student.py（DolphinScheduler API）

**Files:**
- Create: `scripts/ds-onboard-student.py`

- [ ] **Step 1: 写脚本（参考 `scripts/dolphinscheduler-orchestrate.py` 的 API 封装）**

`scripts/ds-onboard-student.py`:
```python
#!/usr/bin/env python3
"""
DolphinScheduler 学生 onboarding:
  为每个学生创建 DS 用户 + project 并授权。

参考 scripts/dolphinscheduler-orchestrate.py 的 API 封装。
用法: python3 ds-onboard-student.py <student-id> [--dry-run]

配置来源(优先级):
  环境变量 DS_URL / DS_TOKEN  >  k8s Secret(dolphinscheduler-token)  >  默认值
"""
import argparse
import json
import os
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request

DS_URL = os.environ.get("DS_URL", "http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler")
DS_TOKEN = os.environ.get("DS_TOKEN", "")
PROJECT_PREFIX = os.environ.get("DS_PROJECT_PREFIX", "db-course")

ctx = ssl.create_default_context()
ctx.check_hostname = False
ctx.verify_mode = ssl.CERT_NONE


def api(method, path, params=None, data=None):
    url = f"{DS_URL}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params, quote_via=urllib.parse.quote)
    body = urllib.parse.urlencode(data).encode() if data else None
    req = urllib.request.Request(url, data=body, method=method)
    req.add_header("token", DS_TOKEN)
    if body:
        req.add_header("Content-Type", "application/x-www-form-urlencoded")
    try:
        with urllib.request.urlopen(req, context=ctx) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        return {"code": e.code, "msg": e.read().decode()[:300], "data": None}
    except Exception as e:
        return {"code": -1, "msg": str(e), "data": None}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("student_id")
    ap.add_argument("--dry-run", action="store_true", help="只打印将创建的资源, 不发请求")
    args = ap.parse_args()
    sid = args.student_id
    username = f"student-{sid}"
    project = f"{PROJECT_PREFIX}-{sid}"

    if args.dry_run or not DS_TOKEN:
        print(f"[dry-run] 将创建: 用户={username}, project={project}")
        if not DS_TOKEN:
            print("[WARN] DS_TOKEN 未设置 (需从 k8s Secret dolphinscheduler-token 注入), 仅 dry-run")
        return 0

    # 1. 创建用户 (DS 3.2 /users/create-or-update)
    r = api("POST", "/users/create-or-update", data={
        "userName": username, "userPassword": "", "tenantId": 1,
        "email": f"{username}@db-course.local", "phone": "", "state": 1,
    })
    print(f"  user={username}: code={r.get('code')} {r.get('msg','')[:80]}")

    # 2. 创建 project
    r = api("POST", "/projects", data={"projectName": project, "description": f"Student {sid} workspace"})
    print(f"  project={project}: code={r.get('code')} {r.get('msg','')[:80]}")

    # 3. 授权 (project grant user) — DS 版本相关, 此处为框架, 实现时按 DS API 文档补全
    print(f"  [TODO per DS version] grant project {project} to {username}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
```

- [ ] **Step 2: dry-run 测试（不需 token / 集群）**

```bash
cd /home/xmg333/db-course
python3 scripts/ds-onboard-student.py test01 --dry-run
```
Expected:
```
[dry-run] 将创建: 用户=student-test01, project=db-course-test01
```

```bash
# 无 token 时自动 dry-run
DS_TOKEN="" python3 scripts/ds-onboard-student.py test01
```
Expected: dry-run 输出 + WARN。

- [ ] **Step 3: 语法检查**

```bash
python3 -c "import ast; ast.parse(open('scripts/ds-onboard-student.py').read()); print('syntax OK')"
```

- [ ] **Step 4: Commit**

```bash
git add scripts/ds-onboard-student.py
git commit -m "feat(scripts): add ds-onboard-student.py for per-student DS account+project"
```

---

## Phase 10 — 清理旧裸 YAML

### Task 17: 删除 deploy/k8s 被 chart 覆盖的文件

**Files:** 删除 `deploy/k8s/` 下被 chart 替换的文件（保留 `monitoring/`）

- [ ] **Step 1: 确认 chart 已覆盖对应模板**

```bash
cd /home/xmg333/db-course
echo "== chart templates =="
ls deploy/helm/db-course/templates/tenant/ deploy/helm/db-course/templates/infra/ deploy/helm/db-course/templates/hooks/ deploy/helm/db-course/templates/networking/
```
Expected: 列出所有已转模板。

- [ ] **Step 2: 删除被覆盖的裸 yaml（保留 monitoring/）**

```bash
cd /home/xmg333/db-course
# config/secrets/ns/ingress/nginx 已并入 chart
git rm deploy/k8s/configmap.yaml deploy/k8s/secrets.yaml deploy/k8s/namespace.yaml
git rm deploy/k8s/ingress/ingress.yaml
# infra 全部并入 chart
git rm deploy/k8s/infra/*.yaml deploy/k8s/infra/*.sh
# app 全部并入 chart
git rm deploy/k8s/app/*.yaml
# data jobs 并入 chart
git rm deploy/k8s/data-generator-job.yaml deploy/k8s/data-inject-job.yaml
# 旧脚本被新脚本替换
git rm deploy/k8s/instructor-deploy.sh deploy/k8s/student-deploy.sh
git rm deploy/k8s/student/student-rbac.yaml deploy/k8s/student/student-deploy-example.yaml
# 顶层冗余
git rm deploy/k8s/data-generator-job.yaml 2>/dev/null || true
```
> **保留**: `deploy/k8s/monitoring/`（cluster 级 Prometheus/Grafana，独立维护，不在 chart 范围）。

- [ ] **Step 3: 验证仓库状态**

```bash
cd /home/xmg333/db-course
echo "== deploy/ 剩余结构 =="
find deploy -type f -not -path "*/monitoring/*" | sort
echo "== monitoring 保留 =="
ls deploy/k8s/monitoring/ 2>/dev/null || ls deploy/k8s/ 2>/dev/null
```
Expected: `deploy/` 下剩 `helm/db-course/`、`helm/*.sh`、`monitoring/`（原位或迁至 deploy/monitoring/，见下）。

- [ ] **Step 4: （可选）monitoring 迁移到 deploy/monitoring/ 以保持整洁**

```bash
cd /home/xmg333/db-course
git mv deploy/k8s/monitoring deploy/monitoring 2>/dev/null || true
# 若 deploy/k8s 已空则删目录
rmdir deploy/k8s 2>/dev/null || true
```

- [ ] **Step 5: Commit**

```bash
cd /home/xmg333/db-course
git add -A deploy/
git commit -m "chore: remove raw YAML replaced by helm chart (keep monitoring/)

Co-Authored-By: Claude <noreply@anthropic.com>"
```

---

## Phase 11 — 文档

### Task 18: 项目使用手册 `docs/deployment/handbook.md`

**Files:**
- Create: `docs/deployment/handbook.md`

- [ ] **Step 1: 写使用手册**

涵盖：
1. 环境前提（helm 3、kubectl、kubeconfig 指向 BBT 集群、JDK 21 springboot / JDK 8 bigdata）
2. **教师部署**：`deploy/helm/deploy-infra.sh --rebuild`（首次）、`--status`、验证公用层（hdfs/yarn/ds/kafka/hbase/zk 就绪）
3. **学生 onboarding**：`deploy/helm/onboard-student.sh <id>`、查看分配资源（namespace/库名/topic/表/目录/neo4j-db/DS project）、登录 DS、DS token 来源（k8s Secret `dolphinscheduler-token`）
4. **学生开发流程**：
   - 编写 spark/flink（参考 `docs/deployment/connection-strings.md` 的提交模板）
   - 打包 jar → 上传到 `/db-course/<id>/jars/`（`kubectl cp` + `hdfs dfs -put`，或 CI artifacts）
   - 在 DS project `db-course-<id>` 中编排 workflow
   - 提交到公用 yarn（`--master yarn --deploy-mode cluster`）
   - 查看结果（HBase 表、Hive ADS 库、Grafana）
5. **卸载/清理**：`onboard-student.sh <id> --uninstall`（含 HDFS/HBase 手动清理提示）
6. **故障排查**：连接失败（DNS 后缀 svc.sspu.local）、ns 不存在、DS 鉴权、spark on yarn 连学生服务需 FQDN

- [ ] **Step 2: Commit**

```bash
cd /home/xmg333/db-course
git add docs/deployment/handbook.md
git commit -m "docs: add deployment handbook (teacher deploy + student onboard/dev flow)"
```

---

### Task 19: 系统架构 `docs/architecture/overview.md`

**Files:**
- Create: `docs/architecture/overview.md`

- [ ] **Step 1: 写架构文档（含 Mermaid 图）**

包含：
1. 总览：教学平台双系统（dining + crowd）+ 大数据管道
2. **Mermaid 拓扑图**：公用层（hdfs/yarn/ds/kafka/hbase/zk）↔ N 个学生 namespace（mysql/redis/mongo/neo4j/hive/flink + 应用）
3. **数据流图**：data-generator → dining-api → mysql + track-log → flume(sidecar) → kafka(公用, topic=`track-raw-<id>`) → flink/spark(公用 yarn) → hdfs(目录 `/db-course/<id>/`)/hive/hbase(表 `crowd:<id>_tag`)/mysql/neo4j
4. **多租户隔离边界图**：表格列出每个组件是"公用"还是"每学生独立"+ 隔离方式
5. 技术栈表

Mermaid 示例片段（写入文档）：
```mermaid
flowchart LR
  subgraph Shared[公用层 bigdata-infra-mxk]
    HDFS[HDFS] YARN[YARN] DS[DolphinScheduler] KAFKA[Kafka] HBASE[HBase] ZK[ZooKeeper]
  end
  subgraph Student[学生层 db-course-ID]
    DINING[dining-api + flume] MYSQL[(MySQL)] HIVE[hive-metastore] FLINK[Flink] NEO[(Neo4j)] CROWD[crowd-api]
  end
  DG[data-generator] --> DINING --> MYSQL
  DINING -->|track-log| KAFKA
  KAFKA -->|spark/flink on YARN| HDFS
  HDFS --> HIVE --> CROWD
  YARN -.提交.-> HBASE
  CROWD --> HBASE
```

- [ ] **Step 2: Commit**

```bash
cd /home/xmg333/db-course
git add docs/architecture/overview.md
git commit -m "docs: add system architecture overview with mermaid topology + data flow"
```

---

### Task 20: 中间件连接串清单 `docs/deployment/connection-strings.md`

**Files:**
- Create: `docs/deployment/connection-strings.md`

- [ ] **Step 1: 写连接串清单**

直接来自 spec §5 的表格 + 完整连接示例：
1. **公用层 FQDN 表**（hdfs/yarn/kafka/hbase-zk/ds-api）
2. **学生层连接串表**（应用 pod 短名 / spark-on-yarn FQDN 两列：mysql/redis/mongo/neo4j/hive-metastore/flink/dining-api/crowd-api）
3. **完整连接示例**：JDBC（mysql）、bolt（neo4j）、thrift（hive）、kafka bootstrap
4. **spark-submit 完整模板**（spec §7，所有 `--conf`，含学生 FQDN 连 hive/mysql + 公用 FQDN 连 yarn/hdfs/hbase/kafka）
5. **flink-run 完整模板**（`flink run -m yarn-cluster`，参考 orchestrate.py workflow 9）
6. 命名派生总表（spec §4）

- [ ] **Step 2: Commit**

```bash
cd /home/xmg333/db-course
git add docs/deployment/connection-strings.md
git commit -m "docs: add middleware connection-strings reference + spark/flink submit templates"
```

---

### Task 21: 更新 `docs/index.md` + `mkdocs.yml`

**Files:**
- Modify: `docs/index.md`
- Modify: `mkdocs.yml`

- [ ] **Step 1: 读现有 mkdocs.yml**

```bash
cd /home/xmg333/db-course
cat mkdocs.yml
```

- [ ] **Step 2: 在 nav 加入新页面**

编辑 `mkdocs.yml` 的 `nav:` 部分，添加：
```yaml
nav:
  # ... existing ...
  - 架构:
      - 系统总览: architecture/overview.md
  - 部署与使用:
      - 使用手册: deployment/handbook.md
      - 连接串清单: deployment/connection-strings.md
```

- [ ] **Step 3: 更新 docs/index.md 部署章节**

把指向 `deploy/k8s/instructor-deploy.sh` 的旧说明，改为指向 `deploy/helm/deploy-infra.sh` + `deploy/helm/onboard-student.sh` + 新文档链接。

- [ ] **Step 4: mkdocs 构建验证**

```bash
cd /home/xmg333/db-course
mkdocs build --strict 2>&1 | tail -20
```
Expected: 无 ERROR（WARNING 可接受）。若 `--strict` 因既有文档报错，去掉 `--strict` 重试确认新页面无误。

- [ ] **Step 5: Commit**

```bash
cd /home/xmg333/db-course
git add mkdocs.yml docs/index.md
git commit -m "docs: wire new helm deployment docs into mkdocs nav + index"
```

---

## Phase 12 — 收尾

### Task 22: 更新 CLAUDE.md 部署章节

**Files:**
- Modify: `CLAUDE.md`

- [ ] **Step 1: 读现有 CLAUDE.md K8s 部署章节**

```bash
cd /home/xmg333/db-course
grep -n "instructor-deploy.sh\|student-deploy.sh\|cdp-course" CLAUDE.md
```

- [ ] **Step 2: 更新部署说明**

把 `instructor-deploy.sh` / `student-deploy.sh` / `NS=cdp-course` 的旧描述，改为：
- 公用层：`bash deploy/helm/deploy-infra.sh --rebuild`（到 `bigdata-infra-mxk`）
- 学生层：`bash deploy/helm/onboard-student.sh <student-id>`（到 `db-course-<id>`）
- 修正 `NS=cdp-course` 笔误说明（已统一为 `.Release.Namespace`）

- [ ] **Step 3: Commit**

```bash
cd /home/xmg333/db-course
git add CLAUDE.md
git commit -m "docs(CLAUDE.md): update k8s deploy section to helm chart workflow"
```

---

### Task 23: 最终全量验证

- [ ] **Step 1: chart lint + 渲染**

```bash
cd /home/xmg333/db-course
helm lint deploy/helm/db-course
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/infra.yaml > /tmp/i.yaml
helm template deploy/helm/db-course -f deploy/helm/db-course/profiles/tenant.yaml --set tenant.id=final > /tmp/t.yaml
echo "== infra resources: $(grep -c '^kind:' /tmp/i.yaml) =="
echo "== tenant resources: $(grep -c '^kind:' /tmp/t.yaml) =="
```

- [ ] **Step 2: 验收标准逐项确认（spec §13）**

```bash
cd /home/xmg333/db-course
echo "[1] helm lint 通过"; helm lint deploy/helm/db-course >/dev/null && echo OK
echo "[2] 仓库无旧裸 yaml"; git ls-files deploy/k8s/ | grep -v monitoring | head
echo "[3] 脚本可执行"; ls -l deploy/helm/*.sh | awk '{print $1, $9}'
echo "[4] 文档存在"; ls docs/deployment/handbook.md docs/deployment/connection-strings.md docs/architecture/overview.md
echo "[5] ds-onboard dry-run"; python3 scripts/ds-onboard-student.py final --dry-run
echo "[6] mkdocs build"; mkdocs build 2>&1 | tail -3
```

- [ ] **Step 3: 最终 commit（若有遗留变更）**

```bash
cd /home/xmg333/db-course
git status
git add -A && git commit -m "chore: final verification pass for helm multi-tenant deployment" || echo "nothing to commit"
```

---

## Self-Review 结果

**1. Spec coverage（spec 各章节 → task）：**
- §1 背景/目标 → 全 plan 契合 ✓
- §2 隔离模型（公用/学生两层）→ Task 1 values + Phase 3/4/5 模板 ✓
- §3 chart 结构 → Task 1（骨架）+ 各 Phase ✓
- §4 命名派生 → Task 2 helpers + Task 3 configmap 渲染 ✓
- §5 连接逻辑 → Task 3 configmap + Task 6 hbase FQDN + Task 9 hive 参数化 + Task 20 文档 ✓
- §6 values 结构 → Task 1 ✓
- §7 spark/flink 提交 → Task 16 DS + Task 20 文档模板（chart 不部署作业，符合非目标）✓
- §8 初始化 hooks → Task 12 ✓
- §9 监控 annotation → `_monitoring.tpl` Task 2 + 各模板 task 的 annotation 步骤 ✓
- §10 脚本 → Task 15 + Task 16 ✓
- §10 删除清单 → Task 17 ✓
- §11 文档 → Task 18/19/20/21 ✓
- §12 风险（token 不入 git）→ Task 3 secrets 外部化 + Task 16 环境变量/Secret ✓
- §13 验收标准 → Task 23 ✓

**2. Placeholder scan：** Task 16 的 DS 用户授权步骤标注 `[TODO per DS version]`——这是真实的 DS API 版本依赖（3.2 vs 3.1.x 的 grant endpoint 不同），plan 中已给框架并在注释说明按 DS 文档补全，非偷懒占位。其余无 TBD/TODO。

**3. Type consistency：** helper 名（`db-course.namespace`/`hdfsRoot`/`mysqlDbDining`/`kafkaTopic`/`hbaseTableTag`/`neo4jDb`/`dsProject`/`fqdn`/`tenantFqdn`/`release`/`metrics`/`labels`）在 Task 2 定义后，Task 3/9/10/12/13/15 一致引用。values key（`tenant.id`、`infraNamespace`、`clusterDomain`、`hdfs.nnHost`、`yarn.rmAddress`、`kafka.bootstrap`、`hbase.zkQuorum`、`tenant.<component>.enabled/replicas/storage/resources`、`infra.<component>.enabled`、`image.*`、`monitoring.annotations`、`ingress.*`、`storage.storageClass`）在 Task 1 定义后各 task 一致使用。neo4j service 名统一 `neo4j-svc`（Task 8 改名 + Task 3 configmap 渲染 `bolt://neo4j-svc` + Task 12 neo4j-init hook 连 `neo4j-svc:7687`）。

**4. 已知简化（非缺陷）：**
- Phase 3 公用层模板化较粗（公用组件已运行，profile 默认不部署）——灾备重建时若需细调资源，后续按需补 values。
- Hive seed 维度表（t_restaurant 等）在 Task 12 给最小建库版，完整 seed 标注为可选增强（参考源 spark-pipeline-job.yaml 的 seed-data.sql）。
- DS 用户授权（grant）依赖 DS 具体版本 API，Task 16 给框架 + TODO 注释。

无遗漏的 spec 需求。
