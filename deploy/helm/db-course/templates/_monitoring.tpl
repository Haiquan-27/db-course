{{/*
Prometheus scrape annotations. 调用:
  include "db-course.metrics" (dict "port" "8080" "path" "/actuator/prometheus" "Values" $.Values) | nindent 8
*/}}
{{- define "db-course.metrics" -}}
{{- if .Values.monitoring.annotations }}
prometheus.io/scrape: "true"
prometheus.io/port: "{{ .port }}"
prometheus.io/path: "{{ .path | default "/metrics" }}"
{{- end }}
{{- end -}}
