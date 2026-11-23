{{/*
namespace: 单实例部署，直接用 release namespace（不再有 db-course-<id> 学生层）。
*/}}
{{- define "db-course.namespace" -}}{{ .Release.Namespace }}{{- end -}}

{{- define "db-course.release" -}}{{ .Release.Name }}{{- end -}}

{{- define "db-course.hdfsRoot" -}}/db-course{{- end -}}

{{- define "db-course.mysqlDbDining" -}}db_course_dining{{- end -}}
{{- define "db-course.mysqlDbCrowd" -}}db_course_crowd{{- end -}}
{{- define "db-course.mysqlDbHive" -}}hive_metastore{{- end -}}

{{- define "db-course.kafkaTopic" -}}track-raw{{- end -}}

{{/* 表名必须与 config/hbase-create.txt 一致（应用侧读 crowd:crowd_packet / crowd:user_tag /
   crowd:als_rec）；此前 helper 生成的是 crowd:<id>_packet 这种学生隔离命名。 */}}
{{- define "db-course.hbaseTablePacket" -}}crowd:crowd_packet{{- end -}}
{{- define "db-course.hbaseTableTag" -}}crowd:user_tag{{- end -}}
{{- define "db-course.hbaseTableAlsRec" -}}crowd:als_rec{{- end -}}

{{/* 同 namespace 内服务 FQDN: <svc>.<ns>.svc.<domain>
   调用(必须传 Values): include "db-course.fqdn" (dict "svc" "kafka-svc" "Values" $.Values) */}}
{{- define "db-course.fqdn" -}}{{ .svc }}.{{ .Values.infraNamespace }}.svc.{{ .Values.clusterDomain }}{{- end -}}

{{/* 公用 labels */}}
{{- define "db-course.labels" -}}
app.kubernetes.io/name: db-course
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
