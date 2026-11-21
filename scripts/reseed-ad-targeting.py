#!/usr/bin/env python3
"""reseed-ad-targeting.py — 把广告创意的 targeting.crowd_ids 指向**真实** crowd_id。

seed 广告的 targeting.crowd_ids 是占位名(crowd_breakfast_lover),但实际人群 id 带
日期+hash 后缀(crowd_breakfast_lover_20260705_35bd),直接匹配不上。本脚本从
t_crowd_meta 拉 N 个真实 crowd_id,写进 ad creatives 的 targeting.crowd_ids,
让定向投放有真实命中。同时更新 MySQL(t_ad_creative)和 Mongo(ad_creatives)。

用 argv 列表执行 kubectl exec(不走 sh -c),规避 SQL/JSON 嵌套引号的 shell 转义地狱。

用法:
    python3 scripts/reseed-ad-targeting.py            # 默认 top 5 人群
    python3 scripts/reseed-ad-targeting.py --top 8
"""
import argparse, json, os, subprocess

NS_DEFAULT = "bigdata-infra-mxk"
MYSQL_POD = "mysql-0"
MONGO_POD = "mongodb-0"
MYSQL_DB = "db_course_crowd"
MONGO_DB = "db_course_crowd"
MYSQL_PW = os.environ.get("MYSQL_PASSWORD", "")
MONGO_USER = os.environ.get("MONGO_USER", "admin")
MONGO_PW = os.environ.get("MONGO_PASSWORD", "")


def mysql(ns, sql, capture=True):
    """kubectl exec mysql-0 -- mysql ... -e <sql>(argv,不走 shell)。"""
    args = ["kubectl", "-n", ns, "exec", MYSQL_POD, "--",
            "mysql", f"-uroot", f"--password={MYSQL_PW}", "-N", "-B", MYSQL_DB, "-e", sql]
    r = subprocess.run(args, capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise RuntimeError(f"mysql failed: {r.stderr.strip()}")
    return r.stdout


def mongosh(ns, eval_js):
    """kubectl exec mongodb-0 -- mongosh --eval <js>(argv)。"""
    args = ["kubectl", "-n", ns, "exec", MONGO_POD, "--",
            "mongosh", "-u", MONGO_USER, "-p", MONGO_PW,
            "--authenticationDatabase", "admin", "--quiet", "--eval", eval_js]
    r = subprocess.run(args, capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise RuntimeError(f"mongosh failed: {r.stderr.strip()}")
    return r.stdout


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--top", type=int, default=5)
    ap.add_argument("--ns", default=NS_DEFAULT)
    args = ap.parse_args()

    # 1. 拉 top crowd_ids
    out = mysql(args.ns,
                f"SELECT crowd_id FROM t_crowd_meta WHERE user_count > 100 "
                f"ORDER BY user_count DESC LIMIT {args.top}")
    crowd_ids = [l.strip() for l in out.splitlines() if l.strip()]
    if not crowd_ids:
        raise SystemExit("no crowd_ids found (run the pipeline first)")
    print(f"top {len(crowd_ids)} crowd_ids: {crowd_ids}")

    # 2. 更新 MySQL:t_ad_creative.targeting.crowd_ids = JSON_ARRAY(...)
    #    SQL 单引号是 SQL 语法,作为 mysql -e 的一个 argv 直传,不经 shell,不会冲突。
    sql_array = "JSON_ARRAY(" + ",".join(f"'{c}'" for c in crowd_ids) + ")"
    upd_sql = (f"UPDATE t_ad_creative SET targeting = "
               f"JSON_SET(targeting, '$.crowd_ids', {sql_array}) WHERE status='active'")
    mysql(args.ns, upd_sql)
    n = mysql(args.ns, "SELECT COUNT(*) FROM t_ad_creative WHERE status='active'").strip()
    print(f"MySQL t_ad_creative targeting.crowd_ids updated ({n} active rows)")

    # 3. 更新 Mongo:ad_creatives.targeting.crowd_ids
    js_array = json.dumps(crowd_ids, ensure_ascii=False)
    eval_js = (f'db.getSiblingDB("{MONGO_DB}").ad_creatives.updateMany('
               f'{{status:"active"}}, {{$set:{{"targeting.crowd_ids": {js_array}}}}}).matchedCount')
    mout = mongosh(args.ns, eval_js).strip()
    print(f"Mongo {MONGO_DB}.ad_creatives targeting.crowd_ids updated (matched={mout})")
    print("\nDONE. 广告现在定向到真实人群,定向投放 serve 会命中。")


if __name__ == "__main__":
    main()
