#!/usr/bin/env python3
"""
DolphinScheduler Orchestration Script for DB Course Big Data Pipeline

Sets up the complete big data workflow in DolphinScheduler:
  1. Creates MySQL datasource
  2. Creates process definitions (workflows) — 11 independent workflows,
     each triggerable separately for granular rerun capability:
       init-hive-tables    — Hive DDL (manual)
       kafka-to-ods        — KafkaToOdsJob on YARN (daily 02:00)
       dwd-build           — DwdJob on YARN (daily 02:20)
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

# Legacy / global teacher project (kept for the --global backwards-compat path).
# Per-student runs override PROJECT_NAME / get_project_code() via --student-id.
GLOBAL_PROJECT_CODE = 176241325779040
GLOBAL_PROJECT_NAME = "bigdata-mxk"

# GitLab CI artifacts (worker pulls JARs from here)
GITLAB_URL = "http://git.bbt.sspu.edu.cn"
GITLAB_TOKEN = "glpat-b7W9FQCbY2txrN5gle4jam86MQp1OmMH.01.0w0vwsmqy"
GITLAB_PROJECT = "jxy1%2Fdb-course"
GITLAB_ARTIFACT_BRANCH = "master"  # pull JARs from latest CI on this branch

# Serverless YARN cluster (10.100.1.114)
HDFS_NN = "hdfs://10.100.1.114:9000"
YARN_RM = "10.100.1.114:8032"
SPARK_JAR_PATH = "hdfs://10.100.1.114:9000/tmp/db-course-spark.jar"

# K8s internal services (cross-namespace: DS workers in dolphinscheduler ns, services in bigdata-infra-mxk)
# These are the SHARED infrastructure connection strings — same for every student.
# Per-student isolation is achieved via db/table/topic/key/group naming, not via separate instances.
_NS = "bigdata-infra-mxk.svc.sspu.local"
HIVE_MS = f"thrift://hive-metastore-svc.{_NS}:9083"
KAFKA_BROKERS = f"kafka-svc.{_NS}:9092"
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
# Per-student resource naming (driven by --student-id <id>)
# ============================================================
# All middleware is shared (one instance). Isolation is by name:
#   Kafka topic        track-raw-<id> / track-clean-<id>
#   MySQL db           db_course_crowd_<id> / db_course_dining_<id>
#   HBase table        crowd:<id>_packet / crowd:<id>_tag
#   Hive db            <id>_ods / <id>_dws / <id>_ads
#   Redis key prefix   track:counter:total:<id>:<dt>
#   Flink group        flink-track-etl-<id>
#   Spark jar (HDFS)   /db-course/<id>/jars/db-course-spark-1.0.0.jar
#   DS project         db-course-<id>
# Global (no student) names below keep the legacy single-tenant behavior when
# SID is empty.
SID = ""  # set from --student-id in main(); module-level for template builders

MYSQL_DB_CROWD = "db_course_crowd"          # legacy; becomes db_course_crowd_<id>
MYSQL_DB_DINING = "db_course_dining"         # legacy; becomes db_course_dining_<id>

def _student_suffix(student_id):
    """Return '' for the global/legacy path, '_<id>' for an individual student.

    Keeping this as a helper means every builder stays consistent and a future
    naming tweak only changes one place.
    """
    return f"_{student_id}" if student_id else ""


# Below: these getters are evaluated by the workflow builders at call time so
# they always pick up the current module-level SID.  All callers in this file
# were using f-strings over the old module-level MYSQL_URL constant; the
# getters replace that single constant with per-student URLs.

def get_kafka_raw_topic():
    # Kafka topic is shared — dining-api's Flume sidecar writes to "track-raw"
    # (shared), so all Spark/Flink jobs read from the shared topic.
    return "track-raw"

def get_kafka_clean_topic():
    return "track-clean"

def get_mysql_db_crowd():
    # Write target — student-specific (crowd results).
    return f"db_course_crowd{_student_suffix(SID)}"

def get_mysql_db_dining():
    # Read source — shared (dining-api writes here, all students read from it).
    return "db_course_dining"

def get_mysql_url_crowd():
    # MySQL is shared; per-student isolation is the *database name* in the URL.
    return (f"jdbc:mysql://mysql-svc.{_NS}:3306/{get_mysql_db_crowd()}"
            f"?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai")

def get_mysql_url_dining():
    return (f"jdbc:mysql://mysql-svc.{_NS}:3306/{get_mysql_db_dining()}"
            f"?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai")

def get_mysql_url_legacy_dining():
    """Legacy MYSQL_URL helper (used by the old single-tenant default MySQL sink target).

    For per-student runs this is the dining DB; for the global teacher run it
    is exactly the original MYSQL_URL constant value.
    """
    if SID:
        return (f"jdbc:mysql://mysql-svc.{_NS}:3306/db_course_dining_{SID}"
                f"?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai")
    return (f"jdbc:mysql://mysql-svc.{_NS}:3306/db_course_dining"
            f"?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai")

def get_hbase_table_packet():
    """Table name (no namespace) CrowdComputeJob writes to: <id>_packet / crowd_packet."""
    return f"{SID}_packet" if SID else "crowd_packet"

def get_hbase_table_tag():
    return f"{SID}_tag" if SID else "crowd_tag"

def get_hbase_table_als_rec():
    """ALS HBase table for per-student isolation."""
    return f"{SID}_als_rec" if SID else "als_rec"

def get_flink_group_id():
    # Flink consumer group uses dashes to match the topic naming.
    return f"flink-track-etl-{SID}" if SID else "flink-track-etl"

def get_hive_db_ods():
    return f"{SID}_ods" if SID else "ods"

def get_hive_db_dwd():
    return f"{SID}_dwd" if SID else "dwd"

def get_hive_db_dws():
    return f"{SID}_dws" if SID else "dws"

def get_hive_db_ads():
    return f"{SID}_ads" if SID else "ads"

def get_hdfs_track_event_path():
    """Flink/Hive ODS path for the per-student events directory."""
    if SID:
        return f"{HDFS_NN}/db-course/{SID}/warehouse/ods/track_event"
    return f"{HDFS_NN}/warehouse/ods/track_event"

def get_spark_jar_hdfs_path():
    if SID:
        return f"{HDFS_NN}/db-course/{SID}/jars/db-course-spark-1.0.0.jar"
    return SPARK_JAR_PATH

def get_project_name():
    if SID:
        return f"db-course-{SID}"
    return GLOBAL_PROJECT_NAME

def get_project_code():
    """Resolve the project code from --student-id.

    For per-student runs we look up the project by name (created earlier by
    ds-onboard-student.py).  For the global path we use the well-known code.
    Returns None if the student project can't be found — main() will abort.
    """
    if not SID:
        return GLOBAL_PROJECT_CODE
    name = get_project_name()
    res = api_get(f"/projects/query-by-name", params={"projectName": name})
    if res.get("code") == 0 and res.get("data"):
        return res["data"].get("code")
    # Some DS 3.2 builds expose it as /projects/list or via list+search
    res = api_get("/projects/list", params={"searchVal": name, "pageSize": 50})
    if res.get("code") == 0 and res.get("data"):
        rows = res["data"] if isinstance(res["data"], list) else res["data"].get("totalList", [])
        for row in rows or []:
            if row.get("name") == name:
                return row.get("code")
    return None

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

_SPARK_LOG4J_SHELL = r'''# --- Spark log4j override (disable Kafka appender on DS worker) ---
if [ ! -f /tmp/spark-log4j2.properties ]; then
cat > /tmp/spark-log4j2.properties << 'LOG4JEOF'
rootLogger.level=INFO
rootLogger.appenderRef.console.ref=ConsoleAppender
appender.console.name=ConsoleAppender
appender.console.type=CONSOLE
appender.console.layout.type=PatternLayout
appender.console.layout.pattern=%d{yy/MM/dd HH:mm:ss} %p %c{1}: %m%n
logger.kafka.name=org.apache.kafka
logger.kafka.level=WARN
LOG4JEOF
fi
# --- end log4j override ---
'''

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
        f'--conf spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:///tmp/spark-log4j2.properties',
        f'--conf spark.executor.extraJavaOptions=-Dlog4j2.configurationFile=file:///tmp/spark-log4j2.properties',
        f'--files /tmp/spark-log4j2.properties',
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
    result = api_get(f"/projects/{get_project_code()}/task-definition/gen-task-codes", params={"genNum": count})
    if result.get("code") == 0:
        return result["data"]
    else:
        raise Exception(f"Failed to generate task codes: {result.get('msg')}")


def create_process_definition(name, description, task_relations, task_definitions, locations, timeout=0):
    """Create a process definition (workflow) in DolphinScheduler 3.2."""
    result = api_post(f"/projects/{get_project_code()}/process-definition", params={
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
    result = api_get(f"/projects/{get_project_code()}/process-definition/query-by-name", params={"name": name})
    if result.get("code") == 0 and result.get("data"):
        return result["data"]
    return None


def delete_process_definition(code):
    """Delete a process definition by code."""
    result = api_delete(f"/projects/{get_project_code()}/process-definition/{code}")
    if result.get("code") == 0:
        print(f"  Deleted workflow code={code}")
        return True
    else:
        print(f"  Failed to delete workflow code={code}: {result.get('msg', '')}")
        return False


def release_process(code, name):
    """Release (online) a process definition."""
    result = api_post(f"/projects/{get_project_code()}/process-definition/{code}/release", params={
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

    result = api_post(f"/projects/{get_project_code()}/schedules", data={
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
    result = api_post(f"/projects/{get_project_code()}/schedules/{schedule_id}/online", data={})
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

# Per-student Hive databases (legacy/global path keeps ods/dws/ads).
ODS="{get_hive_db_ods()}"
DWS="{get_hive_db_dws()}"
ADS="{get_hive_db_ads()}"

$SPARK_HOME/bin/spark-sql --master local[4] \
  --conf spark.hadoop.fs.defaultFS=$HDFS \
  --conf spark.hadoop.hive.metastore.uris={HIVE_MS} \
  --conf spark.sql.warehouse.dir=$WH \
  --conf spark.sql.catalogImplementation=hive \
  -e "
DROP DATABASE IF EXISTS $ODS CASCADE;
DROP DATABASE IF EXISTS $DWS CASCADE;
DROP DATABASE IF EXISTS $ADS CASCADE;
CREATE DATABASE $ODS LOCATION '$WH/$ODS.db';
CREATE DATABASE $DWS LOCATION '$WH/$DWS.db';
CREATE DATABASE $ADS LOCATION '$WH/$ADS.db';

CREATE TABLE IF NOT EXISTS $ODS.ods_track_event (
  event_id STRING, device_id STRING, user_id STRING, event_type STRING,
  page_url STRING, element_id STRING, restaurant_id STRING, duration_ms INT,
  city STRING, district STRING, device_type STRING, os_type STRING,
  extra_data STRING, event_time STRING, ip STRING, user_agent STRING
) PARTITIONED BY (dt STRING, hour STRING) STORED AS ORC
LOCATION '$WH/$ODS.db/ods_track_event';

CREATE TABLE IF NOT EXISTS $ODS.t_restaurant (
  restaurant_id STRING, name STRING, cuisine_type STRING, price_level INT,
  city STRING, district STRING, tags STRING, avg_rating DOUBLE
) STORED AS ORC LOCATION '$WH/$ODS.db/t_restaurant';

CREATE TABLE IF NOT EXISTS $ODS.t_menu_item (
  dish_id STRING, restaurant_id STRING, name STRING, taste_tags STRING,
  cuisine_tag STRING, meal_time_tag STRING, scene_tag STRING, tags STRING, price DOUBLE
) STORED AS ORC LOCATION '$WH/$ODS.db/t_menu_item';

CREATE TABLE IF NOT EXISTS $ODS.t_order (
  order_id STRING, user_id STRING, device_id STRING, restaurant_id STRING,
  total_amount DOUBLE, actual_amount DOUBLE, status STRING, create_time STRING
) STORED AS ORC LOCATION '$WH/$ODS.db/t_order';

CREATE TABLE IF NOT EXISTS $DWS.dws_user_tag (
  user_id STRING, device_id STRING, cuisine_tags STRING, taste_tags STRING,
  active_meal STRING, price_level INT, order_freq STRING, meal_scene STRING,
  device_type STRING, os_type STRING, total_events_30d BIGINT,
  total_orders_30d BIGINT, total_spend_30d DOUBLE, avg_order_value DOUBLE,
  city STRING, district STRING, tag_gen_date STRING
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$DWS.db/dws_user_tag';

CREATE TABLE IF NOT EXISTS $ADS.ads_crowd_packet (
  crowd_id STRING, user_id STRING, device_id STRING, crowd_name STRING,
  tags STRING, add_time TIMESTAMP
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$ADS.db/ads_crowd_packet';

CREATE TABLE IF NOT EXISTS $ADS.ads_als_rec (
  user_id STRING, device_id STRING, restaurant_id STRING,
  predicted_score DOUBLE, rank INT
) PARTITIONED BY (dt STRING) STORED AS ORC
LOCATION '$WH/$ADS.db/ads_als_rec';
"
echo "Hive tables created/verified for $ODS/$DWS/$ADS."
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

{_SPARK_LOG4J_SHELL}

{_CI_PULL_SHELL}

SPARK_JAR=hdfs://10.100.1.114:9000/db-course/t01/jars/db-course-spark-1.0.0.jar
# ci_pull skipped (jar pre-uploaded to HDFS)/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running KafkaToOdsJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.6 \
  --conf spark.jars.ivy=/tmp/ivy \
  --class com.db.course.spark.KafkaToOdsJob \
  $SPARK_JAR \
  --dt $DT --bootstrap-servers {KAFKA_BROKERS} --topic {get_kafka_raw_topic()} \
  --ods-db {get_hive_db_ods()} --student-id {SID}
echo "KafkaToOdsJob completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "kafka_to_ods", kafka_to_ods_shell, retry_times=1, retry_interval=10),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="kafka-to-ods",
        description=f"Kafka→ODS: KafkaToOdsJob on YARN, 消费{get_kafka_raw_topic()}写入Hive {get_hive_db_ods()}",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 3: mysql-to-ods-dim  (MySQLToOdsJob on YARN, sync dimensions)
# ============================================================

def create_mysql_to_ods_dim_workflow():
    """Sync dimension tables (restaurant/menu/order) from MySQL dining db to Hive ODS."""
    print("\n=== Creating mysql-to-ods-dim Workflow ===")

    codes = gen_task_codes(2)

    yarn_base = spark_yarn_base(executor_instances=2, executor_cores=2,
                                executor_memory="2g", driver_memory="1g")

    migrate_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export SPARK_HOME=/opt

# Recreate <hive_ods>.t_menu_item with meal_time_tag column.
# ALTER TABLE ADD COLUMNS doesn't support AFTER in Hive, and positional
# INSERT INTO would misalign if we just append the column at the end.
# Dropping and recreating is safe because mysql-to-ods-dim will immediately
# repopulate the table via INSERT OVERWRITE.
HIVE_ODS={get_hive_db_ods()}
echo "=== Migrating Hive schema: recreating $HIVE_ODS.t_menu_item with meal_time_tag ==="
$SPARK_HOME/bin/spark-sql --master local[2] \
  --conf spark.hadoop.fs.defaultFS={HDFS_NN} \
  --conf spark.hadoop.hive.metastore.uris={HIVE_MS} \
  --conf spark.sql.warehouse.dir={HDFS_NN}/user/hive/warehouse \
  --conf spark.sql.catalogImplementation=hive \
  -e "DROP TABLE IF EXISTS $HIVE_ODS.t_menu_item; CREATE TABLE $HIVE_ODS.t_menu_item (dish_id STRING, restaurant_id STRING, name STRING, taste_tags STRING, cuisine_tag STRING, meal_time_tag STRING, scene_tag STRING, tags STRING, price DOUBLE) STORED AS ORC LOCATION '{HDFS_NN}/user/hive/warehouse/$HIVE_ODS.db/t_menu_item';"
echo "Schema migration completed (exit=$?)"
'''

    sync_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export SPARK_HOME=/opt
DT=$(date +%Y%m%d)

{_SPARK_LOG4J_SHELL}

{_CI_PULL_SHELL}

SPARK_JAR=hdfs://10.100.1.114:9000/db-course/t01/jars/db-course-spark-1.0.0.jar
# ci_pull skipped (jar pre-uploaded to HDFS)/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running MySQLToOdsJob (dimension sync) for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.MySQLToOdsJob \
  $SPARK_JAR --dt $DT \
  --mysql-url "{get_mysql_url_dining()}" \
  --mysql-user {MYSQL_USER} --mysql-password {MYSQL_PASS} --hive-db {get_hive_db_ods()} --student-id {SID}
echo "MySQLToOdsJob completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "migrate_menu_item_schema", migrate_shell, retry_times=1, retry_interval=10),
        make_shell_task(codes[1], "mysql_to_ods_dim", sync_shell, retry_times=1, retry_interval=10),
    ]
    task_relations = [
        make_start_relation(codes[0]),
        {"preTaskCode": codes[0], "preTaskVersion": 1, "postTaskCode": codes[1], "postTaskVersion": 1},
    ]
    locations = [make_location(codes[0], 200, 100), make_location(codes[1], 400, 100)]

    return create_process_definition(
        name="mysql-to-ods-dim",
        description="维度同步: MySQLToOdsJob on YARN, 从MySQL同步餐厅/菜品/订单维度到Hive ODS",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 3.5: dwd-build  (DwdJob on YARN, daily 02:20 — ODS→DWD 明细清洗)
# ============================================================

def create_dwd_build_workflow():
    """Create the ODS→DWD cleansing workflow (DwdJob on YARN).

    Reads raw track events from the ODS layer, applies field-level cleansing
    (de-duplication, null/encoding fixes, normalization) and writes the
    DWD-level fact table consumed by downstream DWS/ADS jobs.
    """
    print("\n=== Creating dwd-build Workflow ===")

    codes = gen_task_codes(1)

    yarn_base = spark_yarn_base(executor_instances=2, executor_cores=2,
                                executor_memory="4g", driver_memory="2g")

    dwd_build_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk
export SPARK_HOME=/opt
DT=$(date +%Y%m%d)

{_SPARK_LOG4J_SHELL}

SPARK_JAR=hdfs://10.100.1.114:9000/db-course/{SID}/jars/db-course-spark-1.0.0.jar

{yarn_base}

echo "=== Running DwdJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.DwdJob \
  $SPARK_JAR \
  --dt $DT --ods-db {get_hive_db_ods()} --dwd-db {get_hive_db_dwd()} --student-id {SID}
echo "DwdJob completed (exit=$?)"
'''

    tasks = [
        make_shell_task(codes[0], "dwd_build", dwd_build_shell, retry_times=1, retry_interval=10),
    ]

    task_relations = [make_start_relation(codes[0])]
    locations = [make_location(codes[0], 200, 100)]

    return create_process_definition(
        name="dwd-build",
        description=f"ODS→DWD: DwdJob on YARN, 清洗 {get_hive_db_ods()}.ods_track_event 写入 {get_hive_db_dwd()}.dwd_track_event",
        task_relations=task_relations,
        task_definitions=tasks,
        locations=locations,
    )


# ============================================================
# Workflow 4: tag-extraction  (TagExtractionJob on YARN, daily 02:30)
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

{_SPARK_LOG4J_SHELL}

{_CI_PULL_SHELL}

SPARK_JAR=hdfs://10.100.1.114:9000/db-course/t01/jars/db-course-spark-1.0.0.jar
# ci_pull skipped (jar pre-uploaded to HDFS)/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running TagExtractionJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.TagExtractionJob \
  $SPARK_JAR --dt $DT --hive-db {get_hive_db_dws()} --ods-db {get_hive_db_ods()} --dwd-db {get_hive_db_dwd()} --student-id {SID}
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

{_SPARK_LOG4J_SHELL}

{_CI_PULL_SHELL}

SPARK_JAR=hdfs://10.100.1.114:9000/db-course/t01/jars/db-course-spark-1.0.0.jar
# ci_pull skipped (jar pre-uploaded to HDFS)/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running CrowdComputeJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.CrowdComputeJob \
  $SPARK_JAR --dt ${{DT}} \
  --hbase-namespace default --hbase-table {get_hbase_table_packet()} \
  --hbase-zookeeper-quorum {HBASE_ZK} --zookeeper-znode-parent {HBASE_ZK_ZNODE} \
  --mysql-url "{get_mysql_url_crowd()}" --mysql-user {MYSQL_USER} --mysql-password {MYSQL_PASS} \
  --hive-db {get_hive_db_dws()} --ads-db {get_hive_db_ads()} --student-id {SID}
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
# NOTE: GraphBuildJob reads dining tables from the student's MySQL db.
# Neo4j node-level student isolation (label/property) is handled inside the
# Neo4j jobs themselves — out of scope here; we only point GraphBuildJob at
# the right MySQL database name.
$JAVA_HOME/bin/java -jar $NEO4J_JAR \
  --dt $DT \
  --neo4j-uri {NEO4J_URI} \
  --neo4j-user {NEO4J_USER} \
  --neo4j-password {NEO4J_PASS} \
  --mysql-url "jdbc:mysql://mysql-svc.{_NS}:3306/{get_mysql_db_dining()}?user={MYSQL_USER}&password={MYSQL_PASS}&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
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

{_SPARK_LOG4J_SHELL}

{_CI_PULL_SHELL}

SPARK_JAR=hdfs://10.100.1.114:9000/db-course/t01/jars/db-course-spark-1.0.0.jar
# ci_pull skipped (jar pre-uploaded to HDFS)/target/db-course-spark-1.0.0.jar" "backend-build" "$SPARK_JAR"

{yarn_base}

echo "=== Running ALSRecJob for dt=$DT ==="
$SPARK_HOME/bin/spark-submit $SPARK_YARN_BASE \
  --class com.db.course.spark.ALSRecJob \
  $SPARK_JAR --dt ${{DT}} \
  --rec-window 30 --als-rank 10 --als-iter 10 --top-n 50 \
  --hbase-namespace default --hbase-table-crowd {get_hbase_table_packet()} --hbase-table-als {get_hbase_table_als_rec()} \
  --hive-ads-db {get_hive_db_ads()} --student-id {SID} \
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

# t_crowd_meta lives in the crowd db (CrowdComputeJob writes it there).
# Per-student isolation: db name carries the student id.
CROWD_ID=$(mysql -h mysql-svc.bigdata-infra-mxk.svc.cluster.local -u {MYSQL_USER} -p{MYSQL_PASS} {get_mysql_db_crowd()} -N -e \
  "SELECT crowd_id FROM t_crowd_meta WHERE storage_type='hbase' ORDER BY gen_time DESC LIMIT 1" 2>/dev/null)

if [ -z "$CROWD_ID" ]; then
  echo "No crowd_id found in {get_mysql_db_crowd()}.t_crowd_meta. Skipping crowd expand."
  exit 0
fi

OUTPUT_ID="crowd_expand_co_visit_${{DT}}_$((RANDOM % 65536))"

echo "=== Running CrowdExpandProcedure ==="
echo "  Source crowd: $CROWD_ID"
echo "  Output crowd: $OUTPUT_ID"

$JAVA_HOME/bin/java -cp $NEO4J_JAR \
  com.db.course.neo4j.job.CrowdExpandProcedure \
  "$CROWD_ID" 2 co_visit 500000 "$OUTPUT_ID" \
  --hbase-table default:{get_hbase_table_packet()} \
  --hbase-zk-quorum {HBASE_ZK} \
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

    Submits TrackEventEtlJob to the standalone Flink cluster on K8s via REST API.
    Flink 1.13 has a known bug (FLINK-24634) with YARN mode on serverless YARN
    (K8s-based NodeManagers cannot access the client's local filesystem for
    localResource localization). Using standalone K8s deployment avoids this.

    The Flink cluster (JobManager + 2 TaskManagers) runs in bigdata-infra-mxk
    namespace and is deployed via deploy/k8s/infra/flink-deploy.yaml.
    """
    print("\n=== Creating flink-streaming-etl Workflow ===")

    codes = gen_task_codes(2)

    FLINK_JM = f"flink-jobmanager.{_NS}:8081"

    # Step 1: Cancel any existing running job (idempotent restart)
    cancel_shell = rf'''#!/bin/bash
set -e
echo "=== Cancelling existing Flink ETL job (if any) ==="
FLINK_JM="http://{FLINK_JM}"

# Get running jobs
RUNNING=$(curl -sf "$FLINK_JM/jobs/overview" 2>/dev/null | python3 -c "
import sys, json
data = json.load(sys.stdin)
jobs = data.get('jobs', [])
for j in jobs:
    if j.get('state') == 'RUNNING' and 'Track Event ETL' in j.get('name', ''):
        print(j['jid'])
" 2>/dev/null || echo "")

if [ -n "$RUNNING" ]; then
  for JID in $RUNNING; do
    echo "Cancelling job $JID..."
    curl -sf "$FLINK_JM/jobs/$JID?mode=cancel" 2>/dev/null && echo "Cancelled" || echo "Cancel failed (may already be stopped)"
    sleep 5
  done
else
  echo "No running ETL job found."
fi
echo "Cancel step completed."
'''

    # Step 2: Upload JAR and submit new job
    submit_shell = rf'''#!/bin/bash
set -e
export JAVA_HOME=/opt/java/openjdk

FLINK_JM="http://{FLINK_JM}"

{_CI_PULL_SHELL}

FLINK_JAR=/tmp/db-course-flink.jar
ci_pull "db-course-flink/target/db-course-flink-1.0.0.jar" "backend-build" "$FLINK_JAR"

echo "=== Uploading JAR to Flink cluster ==="
UPLOAD_RESP=$(curl -sf -X POST "$FLINK_JM/jars/upload" \
  -F "jarfile=@$FLINK_JAR" 2>/dev/null)
echo "Upload response: $UPLOAD_RESP"

JAR_ID=$(echo "$UPLOAD_RESP" | python3 -c "import sys,json; print(json.load(sys.stdin).get('filename','').split('/')[-1])" 2>/dev/null)
if [ -z "$JAR_ID" ]; then
  echo "ERROR: Failed to upload JAR"
  exit 1
fi
echo "JAR uploaded: $JAR_ID"

echo "=== Submitting Flink TrackEventEtlJob ==="
SUBMIT_RESP=$(curl -sf -X POST "$FLINK_JM/jars/$JAR_ID/run" \
  -H "Content-Type: application/json" \
  -d '{{
    "entryClass": "com.db.course.flink.TrackEventEtlJob",
    "programArgs": "--bootstrap-servers {KAFKA_BROKERS} --topic {get_kafka_raw_topic()} --sink-topic {get_kafka_clean_topic()} --output-path {get_hdfs_track_event_path()} --start-position group-offsets --group-id {get_flink_group_id()} --student-id {SID} --mysql-url {get_mysql_url_dining()} --mysql-user {MYSQL_USER} --mysql-password {MYSQL_PASS}",
    "parallelism": 16,
    "allowNonRestoredState": true
  }}' 2>/dev/null)
echo "Submit response: $SUBMIT_RESP"

JOB_ID=$(echo "$SUBMIT_RESP" | python3 -c "import sys,json; print(json.load(sys.stdin).get('jobid',''))" 2>/dev/null)
if [ -z "$JOB_ID" ]; then
  echo "ERROR: Failed to submit job"
  exit 1
fi

echo "Job submitted: $JOB_ID"
sleep 10

# Verify job is running
STATUS=$(curl -sf "$FLINK_JM/jobs/$JOB_ID" 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin).get('state',''))" 2>/dev/null || echo "UNKNOWN")
echo "Job state: $STATUS"
if [ "$STATUS" = "RUNNING" ]; then
  echo "Flink TrackEventEtlJob is running!"
else
  echo "WARNING: Job state is $STATUS, check Flink UI at $FLINK_JM"
fi
'''

    tasks = [
        make_shell_task(codes[0], "cancel_existing_flink_job", cancel_shell, retry_times=0, retry_interval=0),
        make_shell_task(codes[1], "submit_flink_etl_job", submit_shell, priority="HIGH", retry_times=2, retry_interval=30),
    ]

    task_relations = [
        make_start_relation(codes[0]),
        make_task_relation(codes[0], 1, codes[1]),
    ]
    locations = [
        make_location(codes[0], 200, 100),
        make_location(codes[1], 400, 100),
    ]

    return create_process_definition(
        name="flink-streaming-etl",
        description="Flink流式ETL: 提交TrackEventEtlJob到K8s standalone集群 (Kafka→HDFS+Redis)",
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

    data_gen_shell = rf'''#!/bin/bash
set -e

echo "=== Running Data Generator ==="

if command -v node &> /dev/null; then
  echo "Node.js found, running data generator..."
  cd /opt/data-generator
  node master-coordinator.js --profile demo --api-base http://dining-api-svc.{_NS}:8080 --mode http
  echo "Data generator completed (exit=$?)"
else
  echo "Node.js not found. Attempting Docker-based execution..."
  if command -v docker &> /dev/null; then
    docker run --rm --network host \
      harbor.bbt.sspu.edu.cn/sspu/data-generator:latest \
      --profile demo --api-base http://dining-api-svc.{_NS}:8080 --mode http
    echo "Data generator completed via Docker (exit=$?)"
  else
    echo "ERROR: Neither Node.js nor Docker is available."
    exit 1
  fi
fi
'''

    verify_data_shell = rf'''#!/bin/bash
set -e

echo "=== Verifying generated data ==="

mysql -h mysql-svc.bigdata-infra-mxk.svc.cluster.local -u {MYSQL_USER} -p{MYSQL_PASS} {get_mysql_db_dining()} -e "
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
    result = api_get(f"/projects/{get_project_code()}/process-definition", params={
        "searchVal": "", "pageNo": 1, "pageSize": 100
    })
    if result.get("code") == 0 and result["data"].get("totalList"):
        for wf in result["data"]["totalList"]:
            code = wf["code"]
            name = wf["name"]
            release_state = wf.get("releaseState")
            if release_state == "ONLINE":
                api_post(f"/projects/{get_project_code()}/process-definition/{code}/release", params={
                    "releaseState": "OFFLINE",
                    "name": name,
                })
                print(f"  Offlined: {name}")
            delete_process_definition(code)


# ============================================================
# Main Orchestration
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="Orchestrate DB Course big data pipeline in DolphinScheduler. "
                    "Pass --student-id <id> to generate per-student workflows "
                    "(track-raw-<id>, db_course_crowd_<id>, crowd:<id>_packet, ...) "
                    "inside project db-course-<id>. Omit it for the legacy "
                    "single-tenant (global teacher) run.")
    parser.add_argument("--student-id", default="",
                        help="Student id (e.g. t01). Drives Kafka topic / MySQL db / "
                             "HBase table / Hive db / Redis key / Flink group / DS project "
                             "naming. Empty = legacy global run.")
    parser.add_argument("--skip-schedule", action="store_true", help="Skip schedule creation")
    parser.add_argument("--skip-release", action="store_true", help="Skip workflow release/online")
    parser.add_argument("--clean", action="store_true", help="Delete all existing workflows first")
    args = parser.parse_args()

    # ---- Per-student naming: publish --student-id into the module-level SID so
    # every getter (get_kafka_raw_topic / get_mysql_url_crowd / etc.) and the
    # rf-string workflow templates resolve to the per-student resources.
    # We assign via the module global so the helper functions pick it up.
    global SID
    SID = (args.student_id or "").strip()

    print("=" * 70)
    print("  DolphinScheduler Orchestration for DB Course Big Data Pipeline")
    print(f"  YARN: {YARN_RM}  |  HDFS: {HDFS_NN}")
    if SID:
        print(f"  Student ID:  {SID}")
        print(f"  Project:     {get_project_name()}")
        print(f"  Kafka topic: {get_kafka_raw_topic()} / {get_kafka_clean_topic()}")
        print(f"  Flink group: {get_flink_group_id()}")
        print(f"  MySQL:       {get_mysql_db_dining()} / {get_mysql_db_crowd()}")
        print(f"  HBase:       default:{get_hbase_table_packet()} / default:{get_hbase_table_tag()}")
        print(f"  Hive:        {get_hive_db_ods()} / {get_hive_db_dws()} / {get_hive_db_ads()}")
        print(f"  Spark jar:   {get_spark_jar_hdfs_path()}")
    else:
        print("  Mode: GLOBAL (legacy single-tenant, no --student-id)")
    print("=" * 70)

    # Resolve the target DS project code now (after SID is set). For per-student
    # runs the project is assumed to already exist (created by
    # ds-onboard-student.py); abort with a clear hint if it's missing.
    project_code = get_project_code()
    if project_code is None:
        print(f"\n  ERROR: DolphinScheduler project {get_project_name()!r} not found.")
        if SID:
            print(f"  Run ds-onboard-student.py {SID} first to create the project + user.")
        sys.exit(1)

    # Step 0: Verify connectivity
    print("\n=== Verifying DolphinScheduler connectivity ===")
    result = api_get(f"/projects/{project_code}", params={})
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

    # Step 3: Create all 11 workflows
    print("\n=== Creating Process Definitions (Workflows) ===")

    workflows = {}

    # --- Batch pipeline tasks (split from old daily-batch-pipeline) ---
    wf = create_init_hive_tables_workflow()
    if wf: workflows["init-hive-tables"] = wf

    wf = create_kafka_to_ods_workflow()
    if wf: workflows["kafka-to-ods"] = wf

    wf = create_mysql_to_ods_dim_workflow()
    if wf: workflows["mysql-to-ods-dim"] = wf

    wf = create_dwd_build_workflow()
    if wf: workflows["dwd-build"] = wf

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
            "mysql-to-ods-dim":   "10 0 2 * * ?",    # 02:10 daily (after kafka-to-ods)
            "dwd-build":          "20 0 2 * * ?",    # 02:20 daily (after mysql-to-ods-dim, before tag-extraction)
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
    print("    - mysql-to-ods-dim:   Every day at 02:10 (Asia/Shanghai)")
    print("    - dwd-build:          Every day at 02:20 (Asia/Shanghai)")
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
