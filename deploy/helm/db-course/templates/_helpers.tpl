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
   调用(必须传 Values): include "db-course.fqdn" (dict "svc" "kafka-svc" "Values" $.Values) */}}
{{- define "db-course.fqdn" -}}{{ .svc }}.{{ .Values.infraNamespace }}.svc.{{ .Values.clusterDomain }}{{- end -}}

{{/* 学生 FQDN: <svc>.db-course-<id>.svc.<domain>  (spark on yarn 用)
   调用: include "db-course.tenantFqdn" (dict "svc" "mysql-svc" "Values" $.Values) */}}
{{- define "db-course.tenantFqdn" -}}{{ .svc }}.db-course-{{ .Values.tenant.id }}.svc.{{ .Values.clusterDomain }}{{- end -}}

{{/* 公用 labels */}}
{{- define "db-course.labels" -}}
app.kubernetes.io/name: db-course
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
