#!/usr/bin/env python3
"""
DolphinScheduler Orchestration Script for DB Course Big Data Pipeline

Sets up the complete big data workflow in DolphinScheduler:
  1. Creates MySQL datasource
  2. Creates process definitions (workflows) — 10 independent workflows,
     each triggerable separately for granular rerun capability:
       init-hive-tables    — Hive DDL (manual)
       kafka-to-ods        — KafkaToOdsJob on YARN (daily 02:00)
       tag-extraction      — TagExtractionJob on YARN (daily 02:30)
       crowd-compute       — CrowdComputeJob on YARN (daily 03:00)
       neo4j-graph-build   — GraphBuildJob via $JAVA_HOME/bin/java -jar (daily 03:00)
       als-rec             — ALSRecJob on YARN (daily 04:00)
       crowd-expand        — Neo4j CrowdExpandProcedure (daily 04:00)
       redis-cache-warm    — Crowd API cache warmup (daily 04:30)
       flink-streaming-etl — Flink streaming job deploy & verify (manual)
       data-generator      — Test data generation & verification (manual)
  3. Creates schedules and releases workflows

Spark jobs submit to serverless YARN at 10.100.1.114 (--master yarn --deploy-mode cluster).
HDFS points to hdfs://10.100.1.114:9000.
Hive Metastore / Kafka / MySQL / HBase / Neo4j / Redis stay on K8s internal DNS.

Usage:
  python3 dolphinscheduler-orchestrate.py [--skip-schedule] [--skip-release] [--clean]
"""

import json
import sys
import os
import time
import argparse
import urllib.request
import urllib.parse
import urllib.error
import ssl

# ============================================================
# Configuration
# ============================================================

DS_URL = "http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler"
TOKEN = "7688403157ba1d4f13048d00f7c332c6"
PROJECT_CODE = 176241325779040
PROJECT_NAME = "bigdata-mxk"

# GitLab CI artifacts (worker pulls JARs from here)
GITLAB_URL = "http://git.bbt.sspu.edu.cn"
GITLAB_TOKEN = "glpat-b7W9FQCbY2txrN5gle4jam86MQp1OmMH.01.0w0vwsmqy"
GITLAB_PROJECT = "jxy1%2Fdb-course"
GITLAB_ARTIFACT_BRANCH = "fix/remaining-issues"  # pull JARs from latest CI on this branch

# Serverless YARN cluster (10.100.1.114)
HDFS_NN = "hdfs://10.100.1.114:9000"
YARN_RM = "10.100.1.114:8032"
SPARK_JAR_PATH = "hdfs://10.100.1.114:9000/tmp/db-course-spark.jar"

# K8s internal services (cross-namespace: DS workers in dolphinscheduler ns, services in bigdata-infra-mxk)
_NS = "bigdata-infra-mxk.svc.cluster.local"
HIVE_MS = f"thrift://hive-metastore-svc.{_NS}:9083"
KAFKA_BROKERS = f"kafka-svc.{_NS}:9092"
MYSQL_URL = f"jdbc:mysql://mysql-svc.{_NS}:3306/db_course_dining?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
MYSQL_USER = "dbcourse"
MYSQL_PASS = "dbcourse123"
NEO4J_URI = f"bolt://graphdb-svc.{_NS}:7687"
NEO4J_USER = "neo4j"
NEO4J_PASS = "password"
HBASE_ZK = f"zookeeper-svc.{_NS}:2181"
HBASE_ZK_ZNODE = "/hbase"
REDIS_HOST = f"redis-svc.{_NS}"
REDIS_PORT = "6379"
FLINK_JM = f"flink-jobmanager.{_NS}:8081"
CROWD_API = f"http://crowd-api-svc.{_NS}:8081"

# ============================================================
# API Helpers
# ============================================================

ctx = ssl.create_default_context()
ctx.check_hostname = False
ctx.verify_mode = ssl.CERT_NONE


def api_get(path, params=None):
    url = f"{DS_URL}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url)
    req.add_header("token", TOKEN)
    try:
        with urllib.request.urlopen(req, context=ctx) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"  HTTP {e.code} on GET {path}: {body[:300]}")
        return {"code": e.code, "msg": body, "data": None, "failed": True, "success": False}
    except Exception as e:
        print(f"  Error on GET {path}: {e}")
        return {"code": -1, "msg": str(e), "data": None, "failed": True, "success": False}


def api_post(path, params=None, data=None):
    """POST with params in URL query string (DolphinScheduler 3.2 API convention)."""
    url = f"{DS_URL}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params, quote_via=urllib.parse.quote)
    if data:
        encoded = urllib.parse.urlencode(data).encode()
        req = urllib.request.Request(url, data=encoded, method="POST")
        req.add_header("token", TOKEN)
        req.add_header("Content-Type", "application/x-www-form-urlencoded")
    else:
        req = urllib.request.Request(url, method="POST")
        req.add_header("token", TOKEN)
    try:
        with urllib.request.urlopen(req, context=ctx) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"  HTTP {e.code} on POST {path}: {body[:300]}")
        return {"code": e.code, "msg": body, "data": None, "failed": True, "success": False}
    except Exception as e:
        print(f"  Error on POST {path}: {e}")
        return {"code": -1, "msg": str(e), "data": None, "failed": True, "success": False}


def api_put(path, params=None, data=None):
    url = f"{DS_URL}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    if data:
        encoded = urllib.parse.urlencode(data).encode()
    else:
        encoded = b""
    req = urllib.request.Request(url, data=encoded, method="PUT")
    req.add_header("token", TOKEN)
    req.add_header("Content-Type", "application/x-www-form-urlencoded")
    try:
        with urllib.request.urlopen(req, context=ctx) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"  HTTP {e.code} on PUT {path}: {body[:300]}")
        return {"code": e.code, "msg": body, "data": None, "failed": True, "success": False}
    except Exception as e:
        print(f"  Error on PUT {path}: {e}")
        return {"code": -1, "msg": str(e), "data": None, "failed": True, "success": False}


def api_delete(path, params=None):
    url = f"{DS_URL}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, method="DELETE")
    req.add_header("token", TOKEN)
    try:
        with urllib.request.urlopen(req, context=ctx) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"  HTTP {e.code} on DELETE {path}: {body[:300]}")
        return {"code": e.code, "msg": body, "data": None, "failed": True, "success": False}
    except Exception as e:
        print(f"  Error on DELETE {path}: {e}")
        return {"code": -1, "msg": str(e), "data": None, "failed": True, "success": False}


# ============================================================
# Shell helper: download JAR from CI + upload to HDFS
# ============================================================

_CI_PULL_SHELL = rf'''# --- CI artifact helper ---
CI_URL="{GITLAB_URL}/api/v4/projects/{GITLAB_PROJECT}"
CI_TOKEN="{GITLAB_TOKEN}"
CI_BRANCH="{GITLAB_ARTIFACT_BRANCH}"

ci_pull() {{
  local artifact_path="$1" job_name="$2" output="$3"
  # Cache by commit SHA: re-download only when branch HEAD changed
  local branch_enc="${{CI_BRANCH//\//%2F}}"
  local latest_sha=$(curl -s --max-time 15 --header "PRIVATE-TOKEN: $CI_TOKEN" \
    "${{CI_URL}}/repository/branches/${{branch_enc}}" 2>/dev/null | \
    python3 -c "import sys,json; print(json.load(sys.stdin).get('commit',{{}}).get('id','')[:8])" 2>/dev/null)
  local sha_file="${{output}}.sha"
  local cached_sha=$(cat "$sha_file" 2>/dev/null)
  if [ -f "$output" ] && [ "$(stat -c%s "$output" 2>/dev/null)" -gt 1000000 ] && [ -n "$latest_sha" ] && [ "$latest_sha" = "$cached_sha" ]; then
    echo "  CI pull: $output cached (sha=$cached_sha)"
    return 0
  fi
  echo "  CI pull: downloading $artifact_path (job=$job_name, sha=$latest_sha)..."
  for attempt in 1 2 3; do
    curl -sL --max-time 300 --header "PRIVATE-TOKEN: $CI_TOKEN" \
      "${{CI_URL}}/jobs/artifacts/${{CI_BRANCH}}/raw/${{artifact_path}}?job=${{job_name}}" \
      -o "$output"
    # Verify by size (all our JARs are >10MB); retry if truncated
    if [ "$(stat -c%s "$output" 2>/dev/null || echo 0)" -gt 10000000 ]; then
      break
    fi
    echo "  CI pull: download too small (attempt $attempt), retrying..."
    rm -f "$output"
  done
  echo "$latest_sha" > "$sha_file"
  echo "  CI pull: $output $(stat -c%s "$output" 2>/dev/null) bytes"
}}

hdfs_put() {{
  local local_file="$1" hdfs_path="$2"
  local hdfs_size=$(curl -s "http://10.100.1.114:9870/webhdfs/v1${{hdfs_path}}?op=GETFILESTATUS" 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('FileStatus',{{}}).get('length',0))" 2>/dev/null || echo "0")
  if [ "$hdfs_size" -gt 1000000 ] 2>/dev/null; then
    echo "  HDFS: $hdfs_path already exists ($hdfs_size bytes)"
    return 0
  fi
  echo "  HDFS: uploading to $hdfs_path..."
  $JAVA_HOME/bin/java -cp "/tmp/hdfs-upload.jar" HdfsPut "$local_file" "hdfs://10.100.1.114:9000$hdfs_path" 2>&1 || echo "  WARN: HDFS upload failed, continuing anyway"
}}
# --- end helpers ---
'''

# ============================================================
# Spark YARN Base Configuration Helper
# ============================================================

def spark_yarn_base(executor_instances=2, executor_cores=2, executor_memory="4g",
                    driver_memory="2g", extra_confs=None):
    r"""Build a SPARK_YARN_BASE shell variable with common YARN + Hadoop conf.

    Returns a multi-line shell variable assignment suitable for use in
    spark-submit commands.  Each shell script template references $SPARK_YARN_BASE
    so that YARN/HDFS/Hive conf is defined once and reused.

    extra_confs: optional list of extra --conf entries, e.g.
        [f'spark.hadoop.hbase.zookeeper.quorum={HBASE_ZK}']
    """
    confs = [
        f'--master yarn --deploy-mode cluster',
        f'--queue root.default',
        f'--conf spark.dynamicAllocation.enabled=false',
        f'--conf spark.executor.instances={executor_instances}',
        f'--conf spark.executor.cores={executor_cores}',
        f'--conf spark.executor.memory={executor_memory}',
        f'--conf spark.driver.cores=1',
        f'--conf spark.driver.memory={driver_memory}',
        f'--conf spark.hadoop.fs.defaultFS={HDFS_NN}',
        f'--conf spark.hadoop.yarn.resourcemanager.address={YARN_RM}',
        f'--conf spark.hadoop.hive.metastore.uris={HIVE_MS}',
        f'--conf spark.sql.warehouse.dir={HDFS_NN}/user/hive/warehouse',
        f'--conf spark.sql.catalogImplementation=hive',
    ]
    if extra_confs:
        for c in extra_confs:
            confs.append(f'--conf {c}')

    lines = ['SPARK_YARN_BASE=" \\']
    for i, c in enumerate(confs):
        suffix = " \\" if i < len(confs) - 1 else '"'
        lines.append(f"  {c}{suffix}")
    return "\n".join(lines)


# ============================================================
# Task Definition Builder (DS 3.2 format)
# ============================================================

def make_shell_task(code, name, script, priority="MEDIUM", retry_times=0, retry_interval=1, timeout_flag="CLOSE", timeout=0):
    """Build a SHELL task definition in DolphinScheduler 3.2 format."""
    return {
        "code": code,
        "name": name,
        "taskType": "SHELL",
        "taskParams": json.dumps({
            "localParams": [],
            "rawScript": script,
            "resourceList": []
        }),
        "flag": "YES",
        "isCache": "NO",
        "taskPriority": priority,
        "workerGroup": "default",
        "environmentCode": -1,
        "failRetryTimes": retry_times,
        "failRetryInterval": retry_interval,
        "timeoutFlag": timeout_flag,
        "timeoutNotifyStrategy": None,
        "timeout": timeout,
        "delayTime": 0,
        "resourceIds": None,
        "taskGroupId": 0,
        "taskGroupPriority": 0,
        "cpuQuota": -1,
        "memoryMax": -1,
        "taskExecuteType": "BATCH",
        "description": "",
        "dependence": ""
    }


def make_task_relation(pre_code, pre_version, post_code, post_version=1):
    """Build a task relation edge."""
    return {
        "name": "",
        "preTaskCode": pre_code,
        "preTaskVersion": pre_version,
        "postTaskCode": post_code,
        "postTaskVersion": post_version,
        "conditionType": "NONE",
        "conditionParams": {}
    }


def make_start_relation(post_code, post_version=1):
    """Build a start node → task relation."""
    return make_task_relation(0, 0, post_code, post_version)


def make_location(task_code, x, y):
    """Build a location node for DAG layout."""
    return {"taskCode": task_code, "x": x, "y": y}


# ============================================================
# Process Definition CRUD
# ============================================================

def gen_task_codes(count):
    result = api_get(f"/projects/{PROJECT_CODE}/task-definition/gen-task-codes", params={"genNum": count})
    if result.get("code") == 0:
        return result["data"]
    else:
        raise Exception(f"Failed to generate task codes: {result.get('msg')}")


def create_process_definition(name, description, task_relations, task_definitions, locations, timeout=0):
    """Create a process definition (workflow) in DolphinScheduler 3.2."""
    result = api_post(f"/projects/{PROJECT_CODE}/process-definition", params={
        "name": name,
        "description": description,
        "globalParams": "[]",
        "locations": json.dumps(locations),
        "timeout": timeout,
        "taskRelationJson": json.dumps(task_relations),
        "taskDefinitionJson": json.dumps(task_definitions),
        "executionType": "PARALLEL",
    })
    if result.get("code") == 0:
        data = result["data"]
        print(f"  Created workflow: {name} (code={data.get('code', 'N/A')})")
        return data
    else:
        print(f"  Failed to create workflow {name}: {result.get('msg', 'unknown')}")
        if result.get("msg"):
            print(f"  Detail: {result['msg'][:500]}")
        return None


def find_process_definition(name):
    """Find a process definition by name."""
    result = api_get(f"/projects/{PROJECT_CODE}/process-definition/query-by-name", params={"name": name})
    if result.get("code") == 0 and result.get("data"):
        return result["data"]
    return None


def delete_process_definition(code):
    """Delete a process definition by code."""
    result = api_delete(f"/projects/{PROJECT_CODE}/process-definition/{code}")
    if result.get("code") == 0:
        print(f"  Deleted workflow code={code}")
        return True
    else:
        print(f"  Failed to delete workflow code={code}: {result.get('msg', '')}")
        return False


def release_process(code, name):
    """Release (online) a process definition."""
    result = api_post(f"/projects/{PROJECT_CODE}/process-definition/{code}/release", params={
        "releaseState": "ONLINE",
        "name": name,
    })
    if result.get("code") == 0:
        print(f"  Released workflow: {name}")
        return True
    else:
        print(f"  Failed to release workflow {name}: {result.get('msg')}")
        return False


def create_schedule(process_code, cron_expression, start_time=None, end_time=None):
    if start_time is None:
        start_time = "2026-06-16 00:00:00"
    if end_time is None:
        end_time = "2027-06-16 00:00:00"

    result = api_post(f"/projects/{PROJECT_CODE}/schedules", data={
        "processDefinitionCode": str(process_code),
        "schedule": json.dumps({
            "startTime": start_time,
            "endTime": end_time,
            "crontab": cron_expression,
            "timezoneId": "Asia/Shanghai",
        }),
        "warningType": "NONE",
        "warningGroupId": 0,
        "failureStrategy": "END",
        "workerGroup": "default",
        "tenantCode": "default",
        "processInstancePriority": "MEDIUM",
    })
    if result.get("code") == 0:
        print(f"  Created schedule: {cron_expression}")
        return result["data"]
    else:
        print(f"  Failed to create schedule: {result.get('msg')}")
        return None


def online_schedule(schedule_id):
    result = api_post(f"/projects/{PROJECT_CODE}/schedules/{schedule_id}/online", data={})
    if result.get("code") == 0:
        print(f"  Online schedule: {schedule_id}")
        return True
    else:
        print(f"  Failed to online schedule {schedule_id}: {result.get('msg')}")
        return False


# ============================================================
# Datasource Management
# ============================================================

def create_mysql_datasource():
    """Create MySQL datasource in DolphinScheduler (DS 3.2 requires JSON body)."""
    print("\n=== Creating MySQL datasource ===")
    existing = api_get("/datasources", params={"pageNo": 1, "pageSize": 50, "searchVal": "db_course"})
    if existing.get("data") and existing["data"].get("totalList"):
        for ds in existing["data"]["totalList"]:
            if ds.get("name") == "db_course_mysql":
                print(f"  MySQL datasource already exists (id={ds['id']})")
                return ds

    # DS 3.2 datasource API expects JSON body
    payload = json.dumps({
        "name": "db_course_mysql",
        "type": "MYSQL",
        "host": "mysql-svc",
        "port": 3306,
        "database": "db_course",
        "userName": "root",
        "password": "root",
        "other": {"serverTimezone": "Asia/Shanghai", "useSSL": "false"},
        "note": "DB Course MySQL datasource",
    }).encode()

    url = f"{DS_URL}/datasources"
    req = urllib.request.Request(url, data=payload, method="POST")
    req.add_header("token", TOKEN)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, context=ctx) as resp:
            result = json.loads(resp.read().decode())
        if result.get("code") == 0:
            print(f"  Created MySQL datasource (id={result['data']['id']})")
            return result["data"]
        else:
            print(f"  Failed: {result.get('msg')}")
            return None
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"  HTTP {e.code} on POST /datasources: {body[:300]}")
        return None
    except Exception as e:
        print(f"  Error creating datasource: {e}")
        return None


# ============================================================
# Workflow 1: init-hive-tables  (Hive DDL, manual trigger)
# ============================================================

def create_init_hive_tables_workflow():
    """Create the Hive table initialization workflow.

    Standalone DDL step — creates databases and tables on the new HDFS.
    Manual trigger only; rarely needs rerunning.
    """
    print("\n=== Creating init-hive-tables Workflow ===")

    codes = gen_task_codes(1)

    init_hive_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export SPARK_HOME=/opt

HDFS="{HDFS_NN}"
WH="$HDFS/user/hive/warehouse"

$SPARK_HOME/bin/spark-sql --master local[4] \
  --conf spark.hadoop.fs.defaultFS=$HDFS \
  --conf spark.hadoop.hive.metastore.uris={HIVE_MS} \
  --conf spark.sql.warehouse.dir=$WH \
  --conf spark.sql.catalogImplementation=hive \
  -e "
DROP DATABASE IF EXISTS ods CASCADE;
DROP DATABASE IF EXISTS dws CASCADE;
DROP DATABASE IF EXISTS ads CASCADE;
CREATE DATABASE ods LOCATION '$WH/ods.db';
CREATE DATABASE dws LOCATION '$WH/dws.db';
CREATE DATABASE ads LOCATION '$WH/ads.db';

CREATE TABLE IF NOT EXISTS ods.ods_track_event (
  event_id STRING, device_id STRING, user_id STRING, event_type STRING,
  page_url STRING, element_id STRING, restaurant_id STRING, duration_ms INT,
  city STRING, district STRING, device_type STRING, os_type STRING,
  extra_data STRING, event_time STRING, ip STRING, user_agent STRING
) PARTITIONED BY (dt STRING, hour STRING) STORED AS ORC
LOCATION '$WH/ods.db/ods_track_event';

CREATE TABLE IF NOT EXISTS ods.t_restaurant (
  restaurant_id STRING, name STRING, cuisine_type STRING, price_level INT,
  city STRING, district STRING, tags STRING, avg_rating DOUBLE
) STORED AS ORC LOCATION '$WH/ods.db/t_restaurant';

CREATE TABLE IF NOT EXISTS ods.t_menu_item (
  dish_id STRING, restaurant_id STRING, name STRING, taste_tags STRING,
  cuisine_tag STRING, scene_tag STRING, tags STRING, price DOUBLE
) STORED AS ORC LOCATION '$WH/ods.db/t_menu_item';

CREATE TABLE IF NOT EXISTS ods.t_order (
  order_id STRING, user_id STRING, device_id STRING, restaurant_id STRING,
  total_amount DOUBLE, actual_amount DOUBLE, status STRING, create_time STRING
) STORED AS ORC LOCATION '$WH/ods.db/t_order';

-- Seed dimension data (restaurants/menu/orders) for tag extraction joins
INSERT INTO ods.t_restaurant VALUES ('r001','川味火锅店','火锅',3,'上海','浦东新区','family,date',4.5),('r002','精致日料','日料',5,'上海','黄浦区','date,business',4.8),('r003','街边烧烤','烧烤',1,'上海','松江区','family,solo',3.9),('r004','粤式早餐店','粤菜',2,'上海','徐汇区','family,business',4.2),('r005','西餐牛排馆','西餐',5,'上海','静安区','date,business',4.7),('r006','川味小吃','川菜',2,'上海','杨浦区','solo,family',4.0),('r007','湘菜馆','湘菜',3,'上海','闵行区','family',4.3),('r008','韩式烤肉','韩料',4,'上海','虹口区','date',4.6),('r009','东北饺子馆','东北菜',2,'上海','普陀区','solo,family',4.1),('r010','海鲜大酒楼','海鲜',5,'上海','长宁区','business,date',4.9);
INSERT INTO ods.t_menu_item VALUES ('d001','r001','麻辣锅底','辣,麻','火锅','family','spicy',88.0),('d002','r001','毛肚','辣','火锅','family','spicy',48.0),('d003','r002','三文鱼刺身','清淡,鲜','日料','date','fresh',128.0),('d004','r002','天妇罗','清淡,香','日料','date','fried',68.0),('d005','r003','羊肉串','辣,香','烧烤','solo','spicy',5.0),('d006','r004','肠粉','清淡','粤菜','business','rice',15.0),('d007','r005','菲力牛排','香','西餐','date','beef',258.0),('d008','r006','麻婆豆腐','辣,麻','川菜','solo','spicy',28.0),('d009','r007','剁椒鱼头','辣,鲜','湘菜','family','spicy',68.0),('d010','r007','小炒肉','辣,香','湘菜','solo','spicy',32.0),('d011','r008','烤五花肉','香','韩料','date','bbq',98.0),('d012','r008','石锅拌饭','清淡','韩料','solo','rice',35.0),('d013','r009','猪肉白菜饺子','清淡','东北菜','family','dumpling',22.0),('d014','r009','锅包肉','香,甜','东北菜','family','meat',42.0),('d015','r010','清蒸石斑鱼','鲜,清淡','海鲜','business','steamed',188.0),('d016','r010','避风塘炒蟹','香,鲜','海鲜','date','fried',168.0);
INSERT INTO ods.t_order VALUES ('o001','u001','dev_001','r001',150,136,'completed','20260611'),('o002','u001','dev_001','r004',25,25,'completed','20260611'),('o003','u002','dev_002','r002',200,196,'completed','20260611'),('o004','u002','dev_002','r005',300,258,'completed','20260611'),('o005','u003','dev_003','r001',200,188,'completed','20260611'),('o006','u004','dev_004','r004',20,20,'completed','20260611'),('o007','u004','dev_004','r006',60,56,'completed','20260611'),('o008','u005','dev_005','r001',120,100,'completed','20260611'),('o009','u005','dev_005','r005',280,258,'completed','20260611'),('o010','u002','dev_002','r003',30,30,'completed','20260611'),('o011','u006','dev_006','r007',100,90,'completed','20260611'),('o012','u006','dev_006','r009',30,28,'completed','20260611'),('o013','u007','dev_007','r008',150,133,'completed','20260611'),('o014','u008','dev_008','r010',350,320,'completed','20260611'),('o015','u008','dev_008','r002',180,168,'completed','20260611'),('o016','u009','dev_009','r005',300,280,'completed','20260611'),('o017','u009','dev_009','r001',130,110,'completed','20260611'),('o018','u010','dev_010','r003',40,40,'completed','20260611'),('o019','u010','dev_010','r006',50,45,'completed','20260611'),('o020','u010','dev_010','r007',120,105,'completed','20260611');

CREATE TABLE IF NOT EXISTS dws.dws_user_tag (
  user_id STRING, device_id STRING, cuisine_tags STRING, taste_tags STRING,
  active_meal STRING, price_level INT, order_freq STRING, meal_scene STRING,
  device_type STRING, os_type STRING, total_events_30d BIGINT,
  total_orders_30d BIGINT, total_spend_30d DOUBLE, avg_order_value DOUBLE,
  city STRING, district STRING, tag_gen_date STRING
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/dws.db/dws_user_tag';

CREATE TABLE IF NOT EXISTS ads.ads_crowd_packet (
  crowd_id STRING, user_id STRING, device_id STRING, crowd_name STRING,
  tags STRING, add_time TIMESTAMP
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/ads.db/ads_crowd_packet';

CREATE TABLE IF NOT EXISTS ads.ads_als_rec (
  user_id STRING, device_id STRING, restaurant_id STRING,
  predicted_score DOUBLE, rank INT
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/ads.db/ads_als_rec';
"
echo "Hive tables created/verified."
'''

    tasks = [
        make_shell_task(codes[0], "init_hive", init_hive_shell, retry_times=1, retry_interval=10),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="init-hive-tables",
        description="Hive DDL初始化: 创建ods/dws/ads库及所有表（手动触发）",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 2: kafka-to-ods  (KafkaToOdsJob on YARN, daily 02:00)
# ============================================================

def create_kafka_to_ods_workflow():
    """Create the Kafka → ODS ingestion workflow (KafkaToOdsJob on YARN)."""
    print("\n=== Creating kafka-to-ods Workflow ===")

    codes = gen_task_codes(1)

    yarn_base = spark_yarn_base(executor_instances=2, executor_cores=2,
                                executor_memory="4g", driver_memory="2g")

    kafka_to_ods_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export SPARK_HOME=/opt
DT=$(date +%Y%m%d)

{_CI_PULL_SHELL}

SPARK_JAR=/tmp/db-course-spark.jar
ci_pull "db-course-spark/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running KafkaToOdsJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.6 \
  --conf spark.jars.ivy=/tmp/ivy \
  --class com.db.course.spark.KafkaToOdsJob \
  $SPARK_JAR \
  --dt $DT --bootstrap-servers {KAFKA_BROKERS} --topic track-raw
echo "KafkaToOdsJob completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "kafka_to_ods", kafka_to_ods_shell, retry_times=1, retry_interval=10),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="kafka-to-ods",
        description="Kafka→ODS: KafkaToOdsJob on YARN, 消费track-raw写入Hive ODS",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 3: tag-extraction  (TagExtractionJob on YARN, daily 02:30)
# ============================================================

def create_tag_extraction_workflow():
    """Create the user tag extraction workflow (TagExtractionJob on YARN)."""
    print("\n=== Creating tag-extraction Workflow ===")

    codes = gen_task_codes(1)

    yarn_base = spark_yarn_base(executor_instances=2, executor_cores=2,
                                executor_memory="4g", driver_memory="2g")

    tag_extraction_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export SPARK_HOME=/opt
DT=$(date +%Y%m%d)

{_CI_PULL_SHELL}

SPARK_JAR=/tmp/db-course-spark.jar
ci_pull "db-course-spark/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running TagExtractionJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.TagExtractionJob \
  $SPARK_JAR --dt $DT --hive-db dws
echo "TagExtractionJob completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "tag_extraction", tag_extraction_shell, retry_times=1, retry_interval=10),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="tag-extraction",
        description="标签提取: TagExtractionJob on YARN, 从ODS提取用户画像到DWS层",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 4: crowd-compute  (CrowdComputeJob on YARN, daily 03:00)
# ============================================================

def create_crowd_compute_workflow():
    """Create the crowd computation workflow (CrowdComputeJob on YARN).

    Writes to Hive ADS, HBase, and MySQL.  HBase connectivity is configured
    via spark.hadoop properties since YARN containers don't have hbase-site.xml.
    """
    print("\n=== Creating crowd-compute Workflow ===")

    codes = gen_task_codes(1)

    yarn_base = spark_yarn_base(
        executor_instances=4, executor_cores=2, executor_memory="6g",
        driver_memory="4g",
        extra_confs=[
            f'spark.hadoop.hbase.zookeeper.quorum={HBASE_ZK}',
            f'spark.hadoop.zookeeper.znode.parent={HBASE_ZK_ZNODE}',
        ],
    )

    crowd_compute_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export SPARK_HOME=/opt
DT=$(date +%Y%m%d)

{_CI_PULL_SHELL}

SPARK_JAR=/tmp/db-course-spark.jar
ci_pull "db-course-spark/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running CrowdComputeJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.CrowdComputeJob \
  $SPARK_JAR --dt ${{DT}} \
  --hbase-namespace default --hbase-table crowd_packet \
  --hbase-zookeeper-quorum {HBASE_ZK} --zookeeper-znode-parent {HBASE_ZK_ZNODE} \
  --mysql-url "{MYSQL_URL}" --mysql-user {MYSQL_USER} --mysql-password {MYSQL_PASS} \
  --hive-db dws --ads-db ads
echo "CrowdComputeJob completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "crowd_compute", crowd_compute_shell, retry_times=1, retry_interval=10),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="crowd-compute",
        description="人群计算: CrowdComputeJob on YARN, 按15种人群规则筛选并写入Hive/HBase/MySQL",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 5: neo4j-graph-build  (GraphBuildJob, local $JAVA_HOME/bin/java -jar, daily 03:00)
# ============================================================

def create_neo4j_graph_build_workflow():
    """Create the Neo4j graph construction workflow.

    Runs as a local Java process (not on YARN).  No HDFS dependency —
    reads from MySQL, writes to Neo4j.
    """
    print("\n=== Creating neo4j-graph-build Workflow ===")

    codes = gen_task_codes(1)

    neo4j_graph_build_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
DT=$(date +%Y%m%d)

{_CI_PULL_SHELL}

NEO4J_JAR=/tmp/db-course-neo4j.jar
ci_pull "db-course-neo4j/target/db-course-neo4j-1.0.0.jar" "backend-build" "$NEO4J_JAR"

echo "=== Running GraphBuildJob for dt=$DT ==="
$JAVA_HOME/bin/java -jar $NEO4J_JAR \
  --dt $DT \
  --neo4j-uri {NEO4J_URI} \
  --neo4j-user {NEO4J_USER} \
  --neo4j-password {NEO4J_PASS} \
  --mysql-url "jdbc:mysql://mysql-svc.{_NS}:3306/db_course_dining?user={MYSQL_USER}&password={MYSQL_PASS}&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
echo "GraphBuildJob completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "neo4j_graph_build", neo4j_graph_build_shell, retry_times=1, retry_interval=10),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="neo4j-graph-build",
        description="图构建: GraphBuildJob 本地运行, 从MySQL构建Neo4j用户-餐厅图谱",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 6: als-rec  (ALSRecJob on YARN, daily 04:00) -- NEW
# ============================================================

def create_als_rec_workflow():
    """Create the ALS recommendation workflow (ALSRecJob on YARN).

    Uses implicit-feedback ALS to generate top-N restaurant recommendations.
    Requires crowd data in HBase from the crowd-compute step.
    """
    print("\n=== Creating als-rec Workflow ===")

    codes = gen_task_codes(1)

    yarn_base = spark_yarn_base(
        executor_instances=4, executor_cores=2, executor_memory="8g",
        driver_memory="4g",
        extra_confs=[
            f'spark.hadoop.hbase.zookeeper.quorum={HBASE_ZK}',
            f'spark.hadoop.zookeeper.znode.parent={HBASE_ZK_ZNODE}',
            f'spark.hadoop.hbase.rootdir=hdfs://10.100.1.114:9000/hbase',
            'spark.sql.adaptive.enabled=true',
            'spark.sql.adaptive.coalescePartitions.enabled=true',
            'spark.sql.adaptive.skewJoin.enabled=true',
            'spark.sql.crossJoin.enabled=true',
        ],
    )

    als_rec_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export SPARK_HOME=/opt
DT=$(date +%Y%m%d)

{_CI_PULL_SHELL}

SPARK_JAR=/tmp/db-course-spark.jar
ci_pull "db-course-spark/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running ALSRecJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.ALSRecJob \
  $SPARK_JAR --dt ${{DT}} \
  --rec-window 30 --als-rank 10 --als-iter 10 --top-n 50 \
  --hbase-namespace default --hbase-table-crowd crowd_packet --hbase-table-als als_rec \
  --hbase-zookeeper-quorum {HBASE_ZK} --zookeeper-znode-parent {HBASE_ZK_ZNODE}
echo "ALSRecJob completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "als_rec", als_rec_shell, retry_times=1, retry_interval=10),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="als-rec",
        description="ALS推荐: ALSRecJob on YARN, 基于隐式反馈训练矩阵分解模型生成Top-N推荐",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 7: crowd-expand  (Neo4j CrowdExpandProcedure, daily 04:00)
# ============================================================

def create_crowd_expand_workflow():
    """Create the crowd expand workflow using Neo4j graph traversal."""
    print("\n=== Creating crowd-expand Workflow ===")

    codes = gen_task_codes(1)

    crowd_expand_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
DT=$(date +%Y%m%d)

{_CI_PULL_SHELL}

NEO4J_JAR=/tmp/db-course-neo4j.jar
ci_pull "db-course-neo4j/target/db-course-neo4j-1.0.0.jar" "backend-build" "$NEO4J_JAR"

CROWD_ID=$(mysql -h mysql-svc.bigdata-infra-mxk.svc.cluster.local -u {MYSQL_USER} -p{MYSQL_PASS} db_course_dining -N -e \
  "SELECT crowd_id FROM t_crowd_meta WHERE storage_type='hbase' ORDER BY gen_time DESC LIMIT 1" 2>/dev/null)

if [ -z "$CROWD_ID" ]; then
  echo "No crowd_id found in t_crowd_meta. Skipping crowd expand."
  exit 0
fi

OUTPUT_ID="crowd_expand_co_visit_${{DT}}_$((RANDOM % 65536))"

echo "=== Running CrowdExpandProcedure ==="
echo "  Source crowd: $CROWD_ID"
echo "  Output crowd: $OUTPUT_ID"

$JAVA_HOME/bin/java -cp $NEO4J_JAR \
  com.db.course.neo4j.job.CrowdExpandProcedure \
  "$CROWD_ID" 2 co_visit 500000 "$OUTPUT_ID" \
  --hbase-table default:crowd_packet \
  --neo4j-uri {NEO4J_URI} \
  --neo4j-user {NEO4J_USER} \
  --neo4j-password {NEO4J_PASS}

echo "CrowdExpandProcedure completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "neo4j_crowd_expand", crowd_expand_shell, retry_times=2, retry_interval=30),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="crowd-expand",
        description="人群扩展: 从HBase读取种子人群, 通过Neo4j图遍历扩展相似用户",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 8: redis-cache-warm  (Crowd API cache warmup, daily 04:30) -- NEW
# ============================================================

def create_redis_cache_warm_workflow():
    """Create the Redis cache warmup workflow.

    Calls the crowd API to pre-warm caches for the most recent crowd packets.
    Depends on crowd-compute having completed.
    """
    print("\n=== Creating redis-cache-warm Workflow ===")

    codes = gen_task_codes(1)

    redis_cache_warm_shell = rf'''#!/bin/bash
set -e
DT=$(date +%Y%m%d)
CROWD_API="{CROWD_API}"

echo "=== Redis Cache Warmup for dt=$DT ==="
echo "Calling crowd cache warmup endpoint..."
curl -sf -X POST "$CROWD_API/api/crowd/cache/warmup" \
  -H "Content-Type: application/json" \
  -d '{{}}' 2>/dev/null && echo "Warmup OK" || echo "Warmup completed (non-fatal)"
echo "Redis cache warmup done for dt=$DT"
'''

    tasks = [
        make_shell_task(codes[0], "redis_cache_warm", redis_cache_warm_shell, retry_times=0, retry_interval=0),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="redis-cache-warm",
        description="缓存预热: 调用Crowd API预热最近人群包的Redis缓存",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 9: flink-streaming-etl  (Flink job deploy + verify, manual)
# ============================================================

def create_flink_streaming_etl_workflow():
    """Create the Flink streaming ETL workflow.

    Submits TrackEventEtlJob to YARN cluster (flink run -m yarn-cluster).
    Pulls Flink JAR from CI artifacts.
    """
    print("\n=== Creating flink-streaming-etl Workflow ===")

    codes = gen_task_codes(1)

    flink_deploy_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export FLINK_HOME=/opt
export HADOOP_CONF_DIR=/opt
export HADOOP_CLASSPATH=$(find /opt/jars -name "hadoop-*.jar" -o -name "guava-*.jar" | tr "\n" ":")

{_CI_PULL_SHELL}

FLINK_JAR=/tmp/db-course-flink.jar
ci_pull "db-course-flink/target/db-course-flink-1.0.0.jar" "backend-build" "$FLINK_JAR"

echo "=== Submitting Flink TrackEventEtlJob to YARN ==="
$FLINK_HOME/bin/flink run \
  -d \
  -m yarn-cluster \
  -p 4 \
  -yjm 1024 \
  -ytm 2048 \
  -ys 4 \
  -yqu root.default \
  -c com.db.course.flink.TrackEventEtlJob \
  $FLINK_JAR \
  --bootstrap-servers {KAFKA_BROKERS} \
  --topic track-raw \
  --sink-topic track-clean \
  --output-path {HDFS_NN}/warehouse/ods/track_event \
  --start-position latest \
  --group-id flink-track-etl

echo "Flink TrackEventEtlJob submitted to YARN (exit=$?)"
echo "Check: yarn application -list | grep Flink"
'''

    tasks = [
        make_shell_task(codes[0], "flink_deploy_etl", flink_deploy_shell, priority="HIGH", retry_times=1, retry_interval=30),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="flink-streaming-etl",
        description="Flink流式ETL: 提交TrackEventEtlJob到YARN (Kafka→HDFS+Redis)",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 10: data-generator  (Test data generation, manual)
# ============================================================

def create_data_generator_workflow():
    """Create the data generator workflow for seeding test data."""
    print("\n=== Creating data-generator Workflow ===")

    codes = gen_task_codes(2)

    data_gen_shell = r'''#!/bin/bash
set -e

echo "=== Running Data Generator ==="

if command -v node &> /dev/null; then
  echo "Node.js found, running data generator..."
  cd /opt/data-generator
  node master-coordinator.js --profile demo --api-base http://dining-api-svc:8080 --mode http
  echo "Data generator completed (exit=$?)"
else
  echo "Node.js not found. Attempting Docker-based execution..."
  if command -v docker &> /dev/null; then
    docker run --rm --network host \
      harbor.bbt.sspu.edu.cn/sspu/data-generator:latest \
      --profile demo --api-base http://dining-api-svc:8080 --mode http
    echo "Data generator completed via Docker (exit=$?)"
  else
    echo "ERROR: Neither Node.js nor Docker is available."
    exit 1
  fi
fi
'''

    verify_data_shell = r'''#!/bin/bash
set -e

echo "=== Verifying generated data ==="

mysql -h mysql-svc.bigdata-infra-mxk.svc.cluster.local -u {MYSQL_USER} -p{MYSQL_PASS} db_course_dining -e "
SELECT 'restaurants' AS tbl, COUNT(*) AS cnt FROM t_restaurant
UNION ALL
SELECT 'menu_items', COUNT(*) FROM t_menu_item
UNION ALL
SELECT 'users', COUNT(*) FROM t_user
UNION ALL
SELECT 'orders', COUNT(*) FROM t_order
UNION ALL
SELECT 'track_events', COUNT(*) FROM t_track_event;
" 2>/dev/null

echo "Data verification completed."
'''

    tasks = [
        make_shell_task(codes[0], "run_data_generator", data_gen_shell, retry_times=1, retry_interval=60),
        make_shell_task(codes[1], "verify_generated_data", verify_data_shell, retry_times=0, retry_interval=0),
    ]

    task_relations = [
        make_start_relation(codes[0]),
        make_task_relation(codes[0], 1, codes[1]),
    ]

    locations = [
        make_location(codes[0], 200, 100),
        make_location(codes[1], 200, 250),
    ]

    return create_process_definition(
        name="data-generator",
        description="数据生成: 运行Node.js数据生成器产生测试数据并验证",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Cleanup
# ============================================================

def clean_existing_workflows():
    """Delete all existing workflows in the project."""
    print("\n=== Cleaning existing workflows ===")
    result = api_get(f"/projects/{PROJECT_CODE}/process-definition", params={
        "searchVal": "", "pageNo": 1, "pageSize": 100
    })
    if result.get("code") == 0 and result["data"].get("totalList"):
        for wf in result["data"]["totalList"]:
            code = wf["code"]
            name = wf["name"]
            release_state = wf.get("releaseState")
            if release_state == "ONLINE":
                api_post(f"/projects/{PROJECT_CODE}/process-definition/{code}/release", params={
                    "releaseState": "OFFLINE",
                    "name": name,
                })
                print(f"  Offlined: {name}")
            delete_process_definition(code)


# ============================================================
# Main Orchestration
# ============================================================

def main():
    parser = argparse.ArgumentParser(description="Orchestrate DB Course big data pipeline in DolphinScheduler")
    parser.add_argument("--skip-schedule", action="store_true", help="Skip schedule creation")
    parser.add_argument("--skip-release", action="store_true", help="Skip workflow release/online")
    parser.add_argument("--clean", action="store_true", help="Delete all existing workflows first")
    args = parser.parse_args()

    print("=" * 70)
    print("  DolphinScheduler Orchestration for DB Course Big Data Pipeline")
    print(f"  YARN: {YARN_RM}  |  HDFS: {HDFS_NN}")
    print("=" * 70)

    # Step 0: Verify connectivity
    print("\n=== Verifying DolphinScheduler connectivity ===")
    result = api_get(f"/projects/{PROJECT_CODE}", params={})
    if result.get("code") == 0:
        print(f"  Connected to project: {result['data']['name']} (code={result['data']['code']})")
    else:
        print(f"  ERROR: Cannot connect to project. {result.get('msg')}")
        sys.exit(1)

    # Step 1: Clean if requested
    if args.clean:
        clean_existing_workflows()

    # Step 2: Create datasource
    create_mysql_datasource()

    # Step 3: Create all 10 workflows
    print("\n=== Creating Process Definitions (Workflows) ===")

    workflows = {}

    # --- Batch pipeline tasks (split from old daily-batch-pipeline) ---
    wf = create_init_hive_tables_workflow()
    if wf: workflows["init-hive-tables"] = wf

    wf = create_kafka_to_ods_workflow()
    if wf: workflows["kafka-to-ods"] = wf

    wf = create_tag_extraction_workflow()
    if wf: workflows["tag-extraction"] = wf

    wf = create_crowd_compute_workflow()
    if wf: workflows["crowd-compute"] = wf

    wf = create_neo4j_graph_build_workflow()
    if wf: workflows["neo4j-graph-build"] = wf

    # --- New tasks ---
    wf = create_als_rec_workflow()
    if wf: workflows["als-rec"] = wf

    # --- Existing standalone tasks ---
    wf = create_crowd_expand_workflow()
    if wf: workflows["crowd-expand"] = wf

    # --- New cache warmup ---
    wf = create_redis_cache_warm_workflow()
    if wf: workflows["redis-cache-warm"] = wf

    # --- Infrastructure tasks ---
    wf = create_flink_streaming_etl_workflow()
    if wf: workflows["flink-streaming-etl"] = wf

    wf = create_data_generator_workflow()
    if wf: workflows["data-generator"] = wf

    # Step 4: Release workflows and create schedules
    if not args.skip_release and workflows:
        print("\n=== Releasing Workflows ===")
        for name, wf in workflows.items():
            wf_code = wf.get("code")
            if wf_code:
                release_process(wf_code, name)

    if not args.skip_schedule and workflows:
        print("\n=== Creating Schedules ===")

        # Scheduled workflows with cron expressions
        schedule_map = {
            "kafka-to-ods":       "0 0 2 * * ?",     # 02:00 daily
            "tag-extraction":     "0 30 2 * * ?",    # 02:30 daily
            "crowd-compute":      "0 0 3 * * ?",     # 03:00 daily
            "neo4j-graph-build":  "0 0 3 * * ?",     # 03:00 daily (parallel with crowd-compute)
            "als-rec":            "0 0 4 * * ?",     # 04:00 daily
            "crowd-expand":       "0 0 4 * * ?",     # 04:00 daily (parallel with als-rec)
            "redis-cache-warm":   "0 30 4 * * ?",    # 04:30 daily (after als-rec completes)
        }

        # Manual-only workflows (no schedule):
        #   init-hive-tables, flink-streaming-etl, data-generator

        for name, cron in schedule_map.items():
            if name in workflows:
                wf = workflows[name]
                wf_code = wf.get("code")
                if wf_code:
                    schedule = create_schedule(wf_code, cron)
                    if schedule and not args.skip_release:
                        online_schedule(schedule.get("id"))

    print("\n" + "=" * 70)
    print("  Orchestration Complete!")
    print("=" * 70)
    print(f"\n  YARN ResourceManager: {YARN_RM}")
    print(f"  HDFS NameNode:       {HDFS_NN}")
    print("\n  Workflows created:")
    for name, wf in workflows.items():
        wf_code = wf.get("code", "N/A")
        print(f"    - {name} (code={wf_code})")
    print("\n  Schedules:")
    print("    - kafka-to-ods:       Every day at 02:00 (Asia/Shanghai)")
    print("    - tag-extraction:     Every day at 02:30 (Asia/Shanghai)")
    print("    - crowd-compute:      Every day at 03:00 (Asia/Shanghai)")
    print("    - neo4j-graph-build:  Every day at 03:00 (Asia/Shanghai)")
    print("    - als-rec:            Every day at 04:00 (Asia/Shanghai)")
    print("    - crowd-expand:       Every day at 04:00 (Asia/Shanghai)")
    print("    - redis-cache-warm:   Every day at 04:30 (Asia/Shanghai)")
    print("\n  Manual trigger only:")
    print("    - init-hive-tables    (Hive DDL init)")
    print("    - flink-streaming-etl (streaming job)")
    print("    - data-generator      (data seeding)")
    print()


if __name__ == "__main__":
    main()
