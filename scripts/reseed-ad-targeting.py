#!/usr/bin/env python3
"""reseed-ad-targeting.py — 把广告创意的 targeting.crowd_ids 指向**真实** crowd_id。

问题:seed 广告的 targeting.crowd_ids 是占位名(crowd_breakfast_lover),但实际算出的
人群 id 是 crowd_breakfast_lover_20260705_35bd(带日期+hash 后缀)—— 直接匹配不上,
定向投放永远命中不了。本脚本从 t_crowd_meta 拉 N 个真实 crowd_id(user_count 高的),
写进 ad creatives 的 targeting.crowd_ids,让定向匹配有真实命中。

同时更新 MySQL(db_course_crowd.t_ad_creative.targeting)和 Mongo
(db_course_crowd.ad_creatives.targeting),crowd-api 两个后端读到一致的定向。

用法:
    python3 scripts/reseed-ad-targeting.py            # 默认 top 5 人群
    python3 scripts/reseed-ad-targeting.py --top 8    # 取 top 8
    python3 scripts/reseed-ad-targeting.py --ns bigdata-infra-mxk
"""
import argparse, json, subprocess, shlex

NS = "bigdata-infra-mxk"
MYSQL_POD = "mysql-0"
MONGO_POD = "mongodb-0"
MYSQL_DB = "db_course_crowd"
MONGO_DB = "db_course_crowd"
MYSQL_PW = "dbcourse123"
MONGO_USER, MONGO_PW = "admin", "mongodb123"


def sh(cmd: str, timeout=60) -> str:
    """kubectl exec ... -- sh -c '<cmd>'。"""
    full = ["kubectl", "-n", NS, "exec", MYSQL_POD, "--", "sh", "-c", cmd]
    r = subprocess.run(full, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"cmd failed: {cmd}\n{r.stderr}")
    return r.stdout


def mongo_sh(cmd: str, timeout=60) -> str:
    full = ["kubectl", "-n", NS, "exec", MONGO_POD, "--", "sh", "-c", cmd]
    r = subprocess.run(full, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"mongo cmd failed: {cmd}\n{r.stderr}")
    return r.stdout


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--top", type=int, default=5, help="取 user_count 最高的 N 个 crowd_id")
    ap.add_argument("--ns", default=NS)
    args = ap.parse_args()
    global NS
    NS = args.ns

    # 1. 拉 top crowd_ids
    sql = (f"MYSQL_PWD='{MYSQL_PW}' mysql -uroot -N -B {MYSQL_DB} -e "
           f"\"SELECT crowd_id FROM t_crowd_meta WHERE user_count > 100 "
           f"ORDER BY user_count DESC LIMIT {args.top}\"")
    out = sh(sql)
    crowd_ids = [l.strip() for l in out.splitlines() if l.strip()]
    if not crowd_ids:
        raise SystemExit("no crowd_ids found (run the pipeline first to populate t_crowd_meta)")
    print(f"top {len(crowd_ids)} crowd_ids: {crowd_ids}")

    json_arr = json.dumps(crowd_ids, ensure_ascii=False)
    # MySQL JSON 字面量:CAST('["a","b"]' AS JSON)
    mysql_json = json_arr.replace("'", "''")

    # 2. 更新 MySQL t_ad_creative.targeting.crowd_ids
    upd = (f"MYSQL_PWD='{MYSQL_PW}' mysql -uroot {MYSQL_DB} -e "
           f"\"UPDATE t_ad_creative SET targeting = JSON_SET(targeting, "
           f"'$.crowd_ids', CAST('{mysql_json}' AS JSON)) WHERE status='active';\"")
    n = sh(upd + " && MYSQL_PWD='" + MYSQL_PW + "' mysql -uroot -N -B " + MYSQL_DB +
           " -e \"SELECT ROW_COUNT()\"").strip()
    print(f"MySQL t_ad_creative targeting.crowd_ids updated (affected≈{n})")

    # 3. 更新 Mongo ad_creatives.targeting.crowd_ids
    # mongosh --eval 需要 JS 字面量;crowd_ids 转成 JS 数组
    js_arr = "[" + ",".join(f'"{c}"' for c in crowd_ids) + "]'
    mg = (f"mongosh -u {MONGO_USER} -p {MONGO_PW} --authenticationDatabase admin --quiet "
          f"--eval 'db.getSiblingDB(\"{MONGO_DB}\").ad_creatives.updateMany("
          f"{{status:\"active\"}}, {{$set:{{\"targeting.crowd_ids\": {js_arr}}}}}).matchedCount'")
    mout = mongo_sh(mg).strip()
    print(f"Mongo {MONGO_DB}.ad_creatives targeting.crowd_ids updated (matched={mout})")

    print("\nDONE. 广告现在定向到真实人群,定向投放 serve 会命中。")


if __name__ == "__main__":
    main()
