#!/usr/bin/env python3
"""
DolphinScheduler student onboarding:
  1. Create DS user  student-<id>      (initial password printed)
  2. Create project  db-course-<id>
  3. Grant the project to the user     (DS 3.2 — best-effort, friendly degrade)
  4. Generate & deploy workflows by calling dolphinscheduler-orchestrate.py
     --student-id <id> (per-student naming: track-raw-<id>, db_course_crowd_<id>,
     crowd:<id>_packet, <id>_ods/dws/ads, flink-track-etl-<id>, project db-course-<id>)

This script only talks to DolphinScheduler. It does NOT create MySQL databases,
HBase tables, Kafka topics, HDFS dirs, Hive DBs, Mongo DBs or Neo4j labels —
those are created by deploy/helm/onboard-student.sh.

参考 scripts/dolphinscheduler-orchestrate.py 的 API 封装。
用法:
    python3 ds-onboard-student.py <student-id> [--dry-run]
    python3 ds-onboard-student.py <student-id> --skip-workflows   # 只建账号/project
    python3 ds-onboard-student.py <student-id> --skip-grant       # 只建账号/project/workflow

配置来源(优先级):
  环境变量 DS_URL / DS_TOKEN  >  默认值
"""
import argparse
import json
import os
import ssl
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

DS_URL = os.environ.get("DS_URL", "http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler")
DS_TOKEN = os.environ.get("DS_TOKEN", "")
PROJECT_PREFIX = os.environ.get("DS_PROJECT_PREFIX", "db-course")

# dolphinscheduler-orchestrate.py lives next to this script.
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
ORCHESTRATE_SCRIPT = os.path.join(SCRIPT_DIR, "dolphinscheduler-orchestrate.py")

# Default tenant for student users (DS ships a "default" tenant out of the box).
DS_TENANT_ID = int(os.environ.get("DS_TENANT_ID", "1"))

# Initial password for student DS accounts (DS 3.3 requires non-empty).
# Students should change it on first login. Override via DS_STUDENT_INIT_PASSWORD env.
DS_STUDENT_INIT_PASSWORD = os.environ.get("DS_STUDENT_INIT_PASSWORD", "dbcourse123")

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


def _short(msg, n=120):
    s = str(msg or "")
    return s if len(s) <= n else s[:n] + "..."


def find_user_by_name(username):
    """Look up a DS user by userName via /users/list or /users/list-all.

    DS 3.2 exposes both; we try list-all first (no paging) then paged list.
    Returns the user dict (with id) or None.
    """
    for path in ("/users/list-all", "/users/list"):
        for search_key in ("userName", "searchVal"):
            res = api("GET", path, params={search_key: username})
            data = res.get("data")
            if not data:
                continue
            rows = data if isinstance(data, list) else data.get("totalList") or []
            for row in rows:
                if row.get("userName") == username:
                    return row
    return None


def find_project_by_name(project_name):
    """Resolve project {name, code} by name.

    Tries /projects/query-by-name (single-result endpoint) and falls back to
    /projects/list with searchVal.
    """
    res = api("GET", "/projects/query-by-name", params={"projectName": project_name})
    if res.get("code") == 0 and res.get("data"):
        return res["data"]
    res = api("GET", "/projects/list", params={"searchVal": project_name, "pageSize": 50})
    data = res.get("data")
    rows = data if isinstance(data, list) else (data or {}).get("totalList") or []
    for row in rows:
        if row.get("name") == project_name:
            return row
    return None


def grant_project_to_user(project_code, user_id):
    """Grant a project to a user.

    DolphinScheduler 3.2 has a few grant surfaces and the exact endpoint can
    vary between point releases. We try the documented paths in order and
    degrade gracefully (try/except + clear log) so onboarding is never blocked
    by a DS version mismatch — the project will still be usable by admins.

    Returns True on the first successful grant, False if every attempt failed.
    """
    attempts = [
        # 1. /projects/{code}/grant — explicit grant endpoint (DS 3.2 GA).
        ("POST", f"/projects/{project_code}/grant", {"userId": user_id}),
        # 2. /projects/grant — some 3.x builds take code in the body.
        ("POST", "/projects/grant", {"projectCode": project_code, "userId": user_id}),
        # 3. /user/update — re-PUT the user with projectCodes appended (rare).
        #    Skipped: would clobber existing grants; left as a comment.
    ]
    for method, path, payload in attempts:
        try:
            res = api(method, path, data=payload)
            if res.get("code") == 0:
                print(f"  [grant] OK via {method} {path}: userId={user_id}, projectCode={project_code}")
                return True
            # Log and try the next variant; DS returns non-zero codes for
            # unknown endpoints which we treat as "try next".
            print(f"  [grant] {method} {path} -> code={res.get('code')} {_short(res.get('msg'))}")
        except Exception as e:
            print(f"  [grant] {method} {path} raised {e}")
    print(f"  [grant] WARNING: no grant variant succeeded (DS version mismatch?).")
    print(f"  [grant] Admin can grant manually in DS UI: project code={project_code} → user id={user_id}.")
    return False


def deploy_workflows(student_id, skip_schedule):
    """Invoke dolphinscheduler-orchestrate.py --student-id <id> to build the 11
    per-student workflows inside project db-course-<id>.

    Uses subprocess so the orchestrate module's module-level SID plumbing kicks
    in cleanly (it reads --student-id in main()). We pass --skip-schedule by
    default so onboarding stays idempotent and the student can trigger
    workflows manually; pass skip_schedule=False to also install cron schedules.
    """
    cmd = [sys.executable, ORCHESTRATE_SCRIPT, "--student-id", student_id]
    if skip_schedule:
        cmd.append("--skip-schedule")
    # Don't hard-fail onboarding if workflow deploy has a transient issue:
    # the user/project already exist and can be retried later.
    print(f"\n  Spawning: {' '.join(cmd)}")
    try:
        proc = subprocess.run(cmd, check=False)
    except FileNotFoundError:
        print(f"  [workflows] ERROR: orchestrate script not found at {ORCHESTRATE_SCRIPT}")
        return False
    if proc.returncode != 0:
        print(f"  [workflows] orchestrate exited with code={proc.returncode} (onboarding continues).")
        return False
    print(f"  [workflows] deployed for student {student_id}.")
    return True


def main():
    ap = argparse.ArgumentParser(description="Onboard a student in DolphinScheduler: create user + project + grant + workflows.")
    ap.add_argument("student_id", help="Student id, e.g. t01 (drives project db-course-<id>, user student-<id>)")
    ap.add_argument("--dry-run", action="store_true", help="Only print what would be created; send no requests")
    ap.add_argument("--skip-grant", action="store_true", help="Skip project grant step")
    ap.add_argument("--skip-workflows", action="store_true", help="Skip deploying workflows (only create user/project)")
    ap.add_argument("--skip-schedule", action="store_true", help="Pass --skip-schedule to the orchestrate subprocess (default already passes it)")
    args = ap.parse_args()

    sid = args.student_id.strip()
    if not sid:
        print("ERROR: student_id is required")
        return 2
    username = f"student-{sid}"
    project = f"{PROJECT_PREFIX}-{sid}"

    # Dry-run summary (also used when DS_TOKEN is unset).
    if args.dry_run or not DS_TOKEN:
        print(f"[dry-run] user    = {username}")
        print(f"[dry-run] project = {project}")
        print(f"[dry-run] tenant  = {DS_TENANT_ID}")
        print(f"[dry-run] would grant project to user (DS 3.2 /projects/<code>/grant)")
        print(f"[dry-run] would call: {sys.executable} {ORCHESTRATE_SCRIPT} --student-id {sid} --skip-schedule")
        if not DS_TOKEN:
            print("[WARN] DS_TOKEN not set in environment; only dry-run is possible.")
        return 0

    print(f"=== Onboarding student {sid} ===")
    print(f"  user     : {username}")
    print(f"  project  : {project}")

    # 1. Create user (idempotent: DS returns the existing user if userName is taken).
    existing_user = find_user_by_name(username)
    if existing_user:
        print(f"  user already exists (id={existing_user.get('id')}) — skipping create")
        user_id = existing_user.get("id")
    else:
        r = api("POST", "/users/create", data={
            "userName": username,
            "userPassword": DS_STUDENT_INIT_PASSWORD,  # initial password (DS 3.3 requires non-empty)
            "tenantId": DS_TENANT_ID,
            "email": f"{username}@db-course.local",
            "phone": "",
            "state": 1,
        })
        if r.get("code") != 0:
            print(f"  [user] create FAILED: code={r.get('code')} {_short(r.get('msg'))}")
            return 1
        user_data = r.get("data") or {}
        user_id = user_data.get("id")
        print(f"  [user] created: id={user_id}")

    if user_id is None:
        print("  [user] ERROR: could not resolve user id; aborting.")
        return 1

    # 2. Create project (idempotent — look up first).
    proj = find_project_by_name(project)
    if proj:
        project_code = proj.get("code")
        print(f"  [project] already exists (code={project_code}) — skipping create")
    else:
        r = api("POST", "/projects", data={"projectName": project, "description": f"Student {sid} workspace"})
        if r.get("code") != 0:
            print(f"  [project] create FAILED: code={r.get('code')} {_short(r.get('msg'))}")
            return 1
        proj = r.get("data") or {}
        project_code = proj.get("code")
        print(f"  [project] created: code={project_code}")

    if project_code is None:
        print("  [project] ERROR: could not resolve project code; aborting.")
        return 1

    # 3. Grant project to user (best-effort).
    if args.skip_grant:
        print("  [grant] skipped (--skip-grant)")
    else:
        grant_project_to_user(project_code, user_id)

    # 4. Generate workflows (calls dolphinscheduler-orchestrate.py --student-id <id>).
    if args.skip_workflows:
        print("  [workflows] skipped (--skip-workflows)")
    else:
        deploy_workflows(sid, skip_schedule=True)

    print(f"\n=== Done. Student {sid} can log in to DolphinScheduler as {username} ===")
    print(f"    Project: {project} (code={project_code})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
