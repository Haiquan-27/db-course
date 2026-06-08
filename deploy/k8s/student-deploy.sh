#!/bin/bash
# ================================================================
# student-deploy.sh
# 学生部署脚本: 部署自己的 Spark/Neo4j 作业到共享基础设施
# 用法: ./student-deploy.sh <student-id>
# 示例: ./student-deploy.sh stu-a
# ================================================================
set -euo pipefail

STUDENT_ID=${1:?Usage: ./student-deploy.sh <student-id>}
NS=cdp-course
PREFIX="stu-${STUDENT_ID}"

echo "=========================================="
echo " Student ${STUDENT_ID}: Deploying compute jobs"
echo "=========================================="

# 1. Create HBase tables for the student
echo ""
echo "[1/6] Creating HBase tables..."
echo "  -> crowd:${PREFIX}_packet"
kubectl -n $NS exec hbase-master-0 -- hbase shell <<EOF 2>/dev/null || true
create 'crowd:${PREFIX}_packet', {NAME=>'cf', VERSIONS=>1, COMPRESSION=>'SNAPPY'}
create 'crowd:${PREFIX}_tag', {NAME=>'cf', VERSIONS=>1, COMPRESSION=>'SNAPPY'}
exit
EOF

# 2. Create Neo4j database
echo ""
echo "[2/6] Creating Neo4j database..."
echo "  -> ${PREFIX}-graph"
kubectl -n $NS exec deploy/neo4j -- cypher-shell -u neo4j -p password \
  "CREATE DATABASE ${PREFIX}-graph IF NOT EXISTS" 2>/dev/null || echo "  (may already exist)"

# 3. Create HDFS user directory
echo ""
echo "[3/6] Creating HDFS user directory..."
echo "  -> /user/${PREFIX}"
kubectl -n $NS exec hdfs-namenode-0 -- hdfs dfs -mkdir -p /user/${PREFIX} 2>/dev/null || true
kubectl -n $NS exec hdfs-namenode-0 -- hdfs dfs -chmod 755 /user/${PREFIX} 2>/dev/null || true

# 4. Deploy Spark tag extraction Job
echo ""
echo "[4/6] Deploying Spark Tag Extraction Job..."
echo "  -> ${PREFIX}-spark-tag"
kubectl -n $NS apply -f - <<YAML
apiVersion: batch/v1
kind: Job
metadata:
  name: ${PREFIX}-spark-tag
  namespace: $NS
  labels:
    student: ${STUDENT_ID}
    job-type: spark-tag
spec:
  template:
    spec:
      serviceAccountName: ${PREFIX}-sa
      containers:
        - name: spark
          image: registry.bbt.sspu.edu.cn/db-course/spark:3.5.0
          command: ["spark-submit"]
          args:
            - "--master"
            - "k8s://https://kubernetes.default.svc:443"
            - "--deploy-mode"
            - "cluster"
            - "--name"
            - "${PREFIX}-tag-extraction"
            - "--class"
            - "com.db.course.spark.TagExtractionJob"
            - "--conf"
            - "spark.kubernetes.namespace=${NS}"
            - "--conf"
            - "spark.kubernetes.container.image=registry.bbt.sspu.edu.cn/db-course/spark:3.5.0"
            - "--conf"
            - "spark.kubernetes.authenticate.driver.serviceAccountName=${PREFIX}-sa"
            - "--conf"
            - "spark.executor.instances=5"
            - "--conf"
            - "spark.executor.memory=4g"
            - "--conf"
            - "spark.executor.cores=2"
            - "hdfs://hdfs-namenode-svc:9000/user/${PREFIX}/jars/${PREFIX}-spark-tag.jar"
            - "--dt"
            - "\$(date +%Y%m%d)"
            - "--hbase-table"
            - "crowd:${PREFIX}_tag"
            - "--hbase-zk"
            - "zookeeper-svc:2181"
          env:
            - name: HADOOP_USER_NAME
              value: "${PREFIX}"
      restartPolicy: Never
  backoffLimit: 2
YAML

# 5. Deploy Spark crowd compute Job
echo ""
echo "[5/6] Deploying Spark Crowd Compute Job..."
echo "  -> ${PREFIX}-spark-crowd"
kubectl -n $NS apply -f - <<YAML
apiVersion: batch/v1
kind: Job
metadata:
  name: ${PREFIX}-spark-crowd
  namespace: $NS
  labels:
    student: ${STUDENT_ID}
    job-type: spark-crowd
spec:
  template:
    spec:
      serviceAccountName: ${PREFIX}-sa
      containers:
        - name: spark
          image: registry.bbt.sspu.edu.cn/db-course/spark:3.5.0
          command: ["spark-submit"]
          args:
            - "--master"
            - "k8s://https://kubernetes.default.svc:443"
            - "--deploy-mode"
            - "cluster"
            - "--name"
            - "${PREFIX}-crowd-compute"
            - "--class"
            - "com.db.course.spark.CrowdComputeJob"
            - "--conf"
            - "spark.kubernetes.namespace=${NS}"
            - "--conf"
            - "spark.kubernetes.container.image=registry.bbt.sspu.edu.cn/db-course/spark:3.5.0"
            - "--conf"
            - "spark.kubernetes.authenticate.driver.serviceAccountName=${PREFIX}-sa"
            - "--conf"
            - "spark.executor.instances=10"
            - "--conf"
            - "spark.executor.memory=4g"
            - "--conf"
            - "spark.executor.cores=2"
            - "hdfs://hdfs-namenode-svc:9000/user/${PREFIX}/jars/${PREFIX}-spark-crowd.jar"
            - "--dt"
            - "\$(date +%Y%m%d)"
            - "--input-table"
            - "crowd:${PREFIX}_tag"
            - "--output-table"
            - "crowd:${PREFIX}_packet"
            - "--hbase-zk"
            - "zookeeper-svc:2181"
          env:
            - name: HADOOP_USER_NAME
              value: "${PREFIX}"
      restartPolicy: Never
  backoffLimit: 2
YAML

# 6. Deploy Neo4j graph build Job
echo ""
echo "[6/6] Deploying Neo4j Graph Build Job..."
echo "  -> ${PREFIX}-neo4j-graph"
kubectl -n $NS apply -f - <<YAML
apiVersion: batch/v1
kind: Job
metadata:
  name: ${PREFIX}-neo4j-graph
  namespace: $NS
  labels:
    student: ${STUDENT_ID}
    job-type: neo4j-graph
spec:
  template:
    spec:
      serviceAccountName: ${PREFIX}-sa
      containers:
        - name: neo4j-graph
          image: registry.bbt.sspu.edu.cn/db-course/openjdk:17
          command: ["java", "-jar", "/opt/neo4j/${PREFIX}-neo4j-graph.jar"]
          args:
            - "--dt"
            - "\$(date +%Y%m%d)"
            - "--neo4j-uri"
            - "bolt://neo4j-svc:7687"
            - "--neo4j-db"
            - "${PREFIX}-graph"
            - "--neo4j-user"
            - "neo4j"
            - "--neo4j-password"
            - "password"
      restartPolicy: Never
  backoffLimit: 2
YAML

echo ""
echo "=========================================="
echo " Student ${STUDENT_ID} deployment complete!"
echo "=========================================="
echo ""
echo "Resources created:"
echo "  HBase table: crowd:${PREFIX}_tag"
echo "  HBase table: crowd:${PREFIX}_packet"
echo "  Neo4j DB:    ${PREFIX}-graph"
echo "  HDFS dir:    /user/${PREFIX}/"
echo ""
echo "Jobs deployed:"
echo "  ${PREFIX}-spark-tag      (kubectl -n $NS logs job/${PREFIX}-spark-tag)"
echo "  ${PREFIX}-spark-crowd    (kubectl -n $NS logs job/${PREFIX}-spark-crowd)"
echo "  ${PREFIX}-neo4j-graph    (kubectl -n $NS logs job/${PREFIX}-neo4j-graph)"
echo ""
echo "Next steps:"
echo "  1. Upload your jar to HDFS: kubectl cp ${PREFIX}-spark-tag.jar hdfs-namenode-0:/tmp/"
echo "     then: kubectl exec hdfs-namenode-0 -- hdfs dfs -put /tmp/${PREFIX}-spark-tag.jar /user/${PREFIX}/jars/"
echo "  2. Monitor your Spark job: kubectl -n $NS get pods -l spark-role -w"
echo "  3. Check results via Benchmark API: GET /api/benchmark/compare?impl=${PREFIX}&baseline=ref"
echo "  4. View Grafana dashboard at https://grafana.cdp.bbt.sspu.edu.cn"
echo ""
