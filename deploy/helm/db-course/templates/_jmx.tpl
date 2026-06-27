{{/* =========================================================================
   JMX Exporter 规则与 sidecar partial（受 Values.monitoring.exporters.jmx.enabled 控制）。
   设计：
   - 规则 partial 产出 jmx_exporter httpserver 的 rules 段（不含 hostPort）。
   - ConfigMap 模板（infra/jmx-exporter-config.yaml）为每个对象拼 hostPort + rules。
   - sidecar partial 产出标准 jmx-exporter 容器，调用方传 listen/configKey。
   镜像：bitnami/jmx-exporter —— 用 httpserver 子命令；如集群无该镜像，改用自建或
        solsson/kafka-prometheus-jmx-exporter 并调整 command。
   ========================================================================= */}}

{{/* Kafka JMX 规则：对齐 dashboard kafka_server_brokertopicmetrics_messagesin_total / kafka_consumer_fetch_manager_records_lag */}}
{{- define "db-course.jmxRules.kafka" -}}
lowercaseOutputName: true
lowercaseOutputLabelNames: true
rules:
  # dashboard: kafka_server_brokertopicmetrics_messagesin_total (pipeline 入站速率)
  - pattern: 'kafka.server<type=BrokerTopicMetrics, name=MessagesInPerSec, topic=(<>.+)><>Count'
    name: kafka_server_brokertopicmetrics_messagesin_total
    type: COUNTER
  - pattern: 'kafka.server<type=BrokerTopicMetrics, name=BytesInPerSec, topic=(<>.+)><>Count'
    name: kafka_server_brokertopicmetrics_bytesin_total
    type: COUNTER
  - pattern: 'kafka.server<type=BrokerTopicMetrics, name=BytesOutPerSec, topic=(<>.+)><>Count'
    name: kafka_server_brokertopicmetrics_bytesout_total
    type: COUNTER
  # dashboard: kafka_consumer_fetch_manager_records_lag (realtime 消费延迟)
  - pattern: 'kafka.consumer<type=consumer-fetch-manager-metrics, client-id=(.+), topic=(.+)><>records-lag'
    name: kafka_consumer_fetch_manager_records_lag
    labels:
      client_id: "$1"
      topic: "$2"
  # 其余 kafka metrics 兜底
  - pattern: 'kafka.<type=(.+), name=(.+)PerSec><>Count'
    name: kafka_$1_$2_total
    type: COUNTER
  - pattern: 'kafka.<type=(.+), name=(.+)><>Value'
    name: kafka_$1_$2
{{- end -}}

{{/* HBase JMX 规则：对齐 dashboard hbase_regionserver_requests */}}
{{- define "db-course.jmxRules.hbase" -}}
lowercaseOutputName: true
lowercaseOutputLabelNames: true
rules:
  # dashboard: hbase_regionserver_requests (storage 读写 QPS) — 分别给出 read/write
  - pattern: 'Hadoop<service=HBase, name=RegionServer, sub=Server><>readRequestCount'
    name: hbase_regionserver_read_requests
    type: COUNTER
  - pattern: 'Hadoop<service=HBase, name=RegionServer, sub=Server><>writeRequestCount'
    name: hbase_regionserver_write_requests
    type: COUNTER
  - pattern: 'Hadoop<service=HBase, name=RegionServer, sub=(.+)><>(\w+)'
    name: hbase_regionserver_$1_$2
  - pattern: 'Hadoop<service=HBase, name=Master, sub=(.+)><>(\w+)'
    name: hbase_master_$1_$2
{{- end -}}

{{/* JMX Exporter sidecar 容器。调用:
   include "db-course.jmxSidecar" (dict "listen" 9308 "configKey" "kafka.yml") | nindent 8
   依赖 pod volume: name=jmx-config, configMap.name=jmx-exporter-config */}}
{{- define "db-course.jmxSidecar" -}}
- name: jmx-exporter
  image: bitnami/jmx-exporter:0.20.0
  imagePullPolicy: IfNotPresent
  command:
    - /opt/bitnami/jmx-exporter/bin/jmx_exporter
  args:
    - httpserver
    - "{{ .listen }}"
    - /etc/jmx-exporter/config.yml
  ports:
    - containerPort: {{ .listen }}
      name: jmx
  volumeMounts:
    - name: jmx-config
      mountPath: /etc/jmx-exporter/config.yml
      subPath: {{ .configKey }}
      readOnly: true
  resources:
    requests:
      cpu: 100m
      memory: 128Mi
    limits:
      cpu: 500m
      memory: 512Mi
{{- end -}}
