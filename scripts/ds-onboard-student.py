#!/usr/bin/env python3
"""
DolphinScheduler 学生 onboarding:
  为每个学生创建 DS 用户 + project 并授权。

参考 scripts/dolphinscheduler-orchestrate.py 的 API 封装。
用法: python3 ds-onboard-student.py <student-id> [--dry-run]

配置来源(优先级):
  环境变量 DS_URL / DS_TOKEN  >  默认值
"""
import argparse
import json
import os
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request

DS_URL = os.environ.get("DS_URL", "http://dolphinscheduler.bbt.sspu.edu.cn/dolphinscheduler")
DS_TOKEN = os.environ.get("DS_TOKEN", "")
PROJECT_PREFIX = os.environ.get("DS_PROJECT_PREFIX", "db-course")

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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("student_id")
    ap.add_argument("--dry-run", action="store_true", help="只打印将创建的资源, 不发请求")
    args = ap.parse_args()
    sid = args.student_id
    username = f"student-{sid}"
    project = f"{PROJECT_PREFIX}-{sid}"

    if args.dry_run or not DS_TOKEN:
        print(f"[dry-run] 将创建: 用户={username}, project={project}")
        if not DS_TOKEN:
            print("[WARN] DS_TOKEN 未设置 (需从环境变量注入), 仅 dry-run")
        return 0

    # 1. 创建用户 (DS 3.2 /users/create-or-update)
    r = api("POST", "/users/create-or-update", data={
        "userName": username, "userPassword": "", "tenantId": 1,
        "email": f"{username}@db-course.local", "phone": "", "state": 1,
    })
    print(f"  user={username}: code={r.get('code')} {str(r.get('msg',''))[:80]}")

    # 2. 创建 project
    r = api("POST", "/projects", data={"projectName": project, "description": f"Student {sid} workspace"})
    print(f"  project={project}: code={r.get('code')} {str(r.get('msg',''))[:80]}")

    # 3. 授权 (project grant user) — DS 版本相关, 框架, 实现时按 DS API 文档补全
    print(f"  [note] grant project {project} to {username} — 按 DS 版本 API 补全 (见 dolphinscheduler-orchestrate.py)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
