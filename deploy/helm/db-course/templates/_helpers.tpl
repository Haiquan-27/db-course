{{/*
namespace: 单实例部署，直接用 release namespace。
*/}}
{{- define "db-course.namespace" -}}{{ .Release.Namespace }}{{- end -}}

{{- define "db-course.release" -}}{{ .Release.Name }}{{- end -}}

{{/*
warehouse 根：所有 Hive/Spark/Flink 落库的地方。
storage.warehouse.uri = file:///warehouse —— 数仓在 NFS 共享盘上，见 values.yaml 的
storage 注释（为什么不在 S3、以及"每个 pod 都要挂同一个路径"这个约束）。

Hive DDL 里写的是 `hdfs:///warehouse/...` 这个**占位形状**，由 hooks/hive-init.yaml 的
sed 替换成这里的值。DLL 里不直接写 file://，是为了让同一份 DDL 在本地
(docker-compose 的 HDFS) 与集群 (NFS) 上都能用 —— 见 hive-init.yaml 的注释。
*/}}
{{- define "db-course.warehouseRoot" -}}{{ .Values.storage.warehouse.uri }}{{- end -}}

{{/* S3A 客户端属性块（core-site.xml 内共用），值来自 values.storage.s3。
   凭据不写进 ConfigMap：留 __S3_ACCESS_KEY__/__S3_SECRET_KEY__ 占位符，
   由容器启动时用 Secret 里的环境变量 sed 替换（同 mysql 密码的做法）。 */}}
{{- define "db-course.s3aPropsXml" -}}
<property><name>fs.s3a.endpoint</name><value>{{ .Values.storage.s3.endpoint }}</value></property>
<property><name>fs.s3a.path.style.access</name><value>{{ .Values.storage.s3.pathStyleAccess }}</value></property>
<property><name>fs.s3a.connection.ssl.enabled</name><value>{{ hasPrefix "https" .Values.storage.s3.endpoint }}</value></property>
<property><name>fs.s3a.region</name><value>{{ .Values.storage.s3.region }}</value></property>
<property><name>fs.s3a.impl</name><value>org.apache.hadoop.fs.s3a.S3AFileSystem</value></property>
<property><name>fs.s3a.access.key</name><value>__S3_ACCESS_KEY__</value></property>
<property><name>fs.s3a.secret.key</name><value>__S3_SECRET_KEY__</value></property>
<property><name>fs.s3a.fast.upload</name><value>true</value></property>
<property><name>fs.s3a.threads.max</name><value>20</value></property>
{{- end -}}

{{/* 单实例：ADS 汇总库。点餐与分析原来是两个库，
   改造后只留分析侧一个，MySQL 里还有 hive_metastore 那个元数据库。 */}}
{{- define "db-course.mysqlDbAnalytics" -}}db_course_analytics{{- end -}}
{{- define "db-course.mysqlDbHive" -}}hive_metastore{{- end -}}

{{- define "db-course.kafkaTopic" -}}track-raw{{- end -}}

{{/* HBase 只做一件事：id-mapping ——
   前三个是维表（用户/餐厅/菜品属性盖章到行为事件上）；
   第四个是 device_id → user_id 的映射，补回数据集里缺失的 user_id。
   列族与表名必须与 config/hbase-create.txt 一致。 */}}
{{- define "db-course.hbaseTableUser" -}}dim:user{{- end -}}
{{- define "db-course.hbaseTableRestaurant" -}}dim:restaurant{{- end -}}
{{- define "db-course.hbaseTableItem" -}}dim:item{{- end -}}
{{- define "db-course.hbaseTableIdMap" -}}dim:id_map{{- end -}}

{{/* 同 namespace 内服务 FQDN: <svc>.<ns>.svc.<domain>
   调用(必须传 Values): include "db-course.fqdn" (dict "svc" "kafka-svc" "Values" $.Values) */}}
{{- define "db-course.fqdn" -}}{{ .svc }}.{{ .Values.infraNamespace }}.svc.{{ .Values.clusterDomain }}{{- end -}}

{{/* 公用 labels */}}
{{- define "db-course.labels" -}}
app.kubernetes.io/name: db-course
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
