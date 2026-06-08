#!/bin/bash
# ================================================================
# instructor-deploy.sh
# 教师执行脚本: 部署所有共享基础设施
# 用法: bash instructor-deploy.sh
# ================================================================
set -euo pipefail

NS=cdp-course

echo "=== Creating namespace ==="
kubectl apply -f namespace.yaml

echo "=== Creating secrets and configs ==="
kubectl apply -f secrets.yaml
kubectl apply -f configmap.yaml

echo "=== Deploying middleware (StatefulSets) ==="
kubectl apply -f infra/mysql-statefulset.yaml
kubectl apply -f infra/redis-statefulset.yaml
kubectl apply -f infra/zookeeper-statefulset.yaml
kubectl apply -f infra/kafka-statefulset.yaml
kubectl apply -f infra/hdfs-statefulset.yaml
kubectl apply -f infra/hbase-statefulset.yaml
kubectl apply -f infra/neo4j-statefulset.yaml
kubectl apply -f infra/mongodb-statefulset.yaml
kubectl apply -f infra/hive-metastore-deploy.yaml
kubectl apply -f infra/flume-deploy.yaml
kubectl apply -f infra/dolphinscheduler-deploy.yaml

echo "=== Waiting for middleware ==="
echo "Waiting for MySQL..."
kubectl -n $NS wait --for=condition=ready pod -l app=mysql --timeout=600s 2>/dev/null || echo "MySQL not ready yet, continuing..."
echo "Waiting for Redis..."
kubectl -n $NS wait --for=condition=ready pod -l app=redis --timeout=300s 2>/dev/null || echo "Redis not ready yet, continuing..."
echo "Waiting for Kafka..."
kubectl -n $NS wait --for=condition=ready pod -l app=kafka --timeout=600s 2>/dev/null || echo "Kafka not ready yet, continuing..."
echo "Waiting for HDFS NameNode..."
kubectl -n $NS wait --for=condition=ready pod -l app=hdfs-namenode --timeout=600s 2>/dev/null || echo "HDFS NameNode not ready yet, continuing..."
echo "Waiting for HBase Master..."
kubectl -n $NS wait --for=condition=ready pod -l app=hbase-master --timeout=600s 2>/dev/null || echo "HBase Master not ready yet, continuing..."
echo "Waiting for Neo4j..."
kubectl -n $NS wait --for=condition=ready pod -l app=neo4j --timeout=300s 2>/dev/null || echo "Neo4j not ready yet, continuing..."
echo "Waiting for MongoDB..."
kubectl -n $NS wait --for=condition=ready pod -l app=mongodb --timeout=300s 2>/dev/null || echo "MongoDB not ready yet, continuing..."

echo "=== Deploying strategy nginx ==="
kubectl apply -f nginx-strategy/strategy-nginx-deploy.yaml

echo "=== Deploying applications ==="
kubectl apply -f app/dining-api-deploy.yaml
kubectl apply -f app/dining-frontend-deploy.yaml
kubectl apply -f app/crowd-api-deploy.yaml
kubectl apply -f app/crowd-frontend-deploy.yaml

echo "=== Deploying monitoring ==="
kubectl apply -f monitoring/

echo "=== Deploying ingress ==="
kubectl apply -f ingress/ingress.yaml

echo "=== Setting up student RBAC ==="
kubectl apply -f student/student-rbac.yaml

echo ""
echo "=== Deployment Complete ==="
echo ""
echo "Access URLs:"
echo "  点餐平台:   https://dine.cdp.bbt.sspu.edu.cn"
echo "  点餐 API:   https://api.dine.cdp.bbt.sspu.edu.cn"
echo "  广告后台:   https://ad.cdp.bbt.sspu.edu.cn"
echo "  数据看板:   https://dashboard.cdp.bbt.sspu.edu.cn"
echo "  人群包 API: https://api.ad.cdp.bbt.sspu.edu.cn"
echo "  埋点上报:   https://track.cdp.bbt.sspu.edu.cn"
echo "  调度管理:   https://scheduler.cdp.bbt.sspu.edu.cn"
echo "  Grafana:    https://grafana.cdp.bbt.sspu.edu.cn"
echo ""
echo "Services:"
kubectl -n $NS get svc

echo ""
echo "Pods:"
kubectl -n $NS get pods

echo ""
echo "=== Done! ==="
