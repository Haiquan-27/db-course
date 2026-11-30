#!/bin/bash
# =============================================================================
# 跑一个 Spark stage：填参 → apply Job → 跟日志 → 报结果
# =============================================================================
#   bash scripts/jobs/run-stage.sh <stage> [--dt-from D] [--dt-to D] [--dry-run] \
#                                 [--no-wait] [-- ARGS...]
#
#   bash scripts/jobs/run-stage.sh dwd-build --dt-from today-30 --dt-to today-1
#   bash scripts/jobs/run-stage.sh dataset-to-ods --extra '--dt-from 2026-10-27 --dt-to 2026-11-25'
#   bash scripts/jobs/run-stage.sh ads-to-mysql --dry-run          # 只看会写什么
#   bash scripts/jobs/run-stage.sh ads-build --extra '--tables overview,funnel'
#
# 第二行要留意：`dataset-to-ods` 的 ARGS 里没有 @DT@，所以 `--dt-from/--dt-to` 对它
# **静默无效**，要限窗口只能走 `--extra`。传错的表现不是报错，是安静地装了整份 71GB
# （脚本会打一行提醒，见下面的 DT_GIVEN）。
#
# ---------------------------------------------------------------------------
# 这张表就是"哪个作业吃什么参数、给多少资源"的全部
# ---------------------------------------------------------------------------
# 底座（pod spec 的 95%）在 deploy/k8s/spark/spark-stage-job.yaml.tmpl 里，只有这一份。
# 这里只放每个 stage **真正不同**的东西。新增一个 stage = 在 STAGES 里加一行 + 一条 case。
#
# 日期写法（三个都认）：today / today-N / yyyyMMdd / yyyy-MM-dd。
# 默认窗口是 [yesterday, yesterday] —— 整条链路的目标时效是 T+1，所以"跑今天的作业"
# 默认指的是"处理昨天这一天的数据"。
#
# ---------------------------------------------------------------------------
# 为什么不用 envsubst
# ---------------------------------------------------------------------------
# envsubst 认 ${...}，而这个模板里要填的位置同时也是 YAML/bash 会看到的东西 ——
# 用 __XXX__ 这种不会和任何语言撞车的标记更安全，替换用 sed 时把
# `\`、`&`、`|` 三个字符转义即可（`&` 在替换串里是"整个匹配"，JDBC URL 里到处都是）。
# =============================================================================
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TEMPLATE="$REPO_ROOT/deploy/k8s/spark/spark-stage-job.yaml.tmpl"
NS="${NS:-advisor-bbt}"
KCTL="${KCTL:-kubectl}"

usage() { sed -n '2,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 1; }
[ $# -ge 1 ] || usage
STAGE="$1"; shift

DT_FROM="today-1"; DT_TO="today-1"
DRY_RUN="0"; WAIT="1"; EXTRA=""; DT_GIVEN="0"
while [ $# -gt 0 ]; do
  case "$1" in
    --dt-from) DT_FROM="$2"; DT_GIVEN="1"; shift 2 ;;
    --dt-to)   DT_TO="$2";   DT_GIVEN="1"; shift 2 ;;
    --dry-run) DRY_RUN="1";  shift ;;
    --no-wait) WAIT="0";     shift ;;
    --extra)   EXTRA="$2";   shift 2 ;;
    --ns)      NS="$2";      shift 2 ;;
    -h|--help) usage ;;
    *) echo "未知参数: $1" >&2; usage ;;
  esac
done

# today / today-N / yyyyMMdd / yyyy-MM-dd → yyyy-MM-dd（脚本和作业都按带横线的形式说话，
# 因为 Hive 的 dt 分区、Spark 的 to_date() 都认它，而 yyyyMMdd 只在老脚本里出现过）
#
# 这个脚本跑在**运维自己的机器**上（不是 pod 里），所以日期换算必须同时兼容
# GNU date（Linux）和 BSD date（macOS 的 `date` 没有 -d，只有 -v）—— 上一版
# run-batch.sh 跑在 pod 里可以无脑用 `date -d`，这份不行。写错的表现是脚本第一行就
# `date: illegal option -- d` 然后带着空日期继续往下跑。
dt_shift() {  # dt_shift <yyyy-MM-dd> <±N> 天
  if date -u -d "$1 $2 day" +%Y-%m-%d >/dev/null 2>&1; then
    date -u -d "$1 $2 day" +%Y-%m-%d
  else
    date -u -j -f %Y-%m-%d -v"$2"d "$1" +%Y-%m-%d
  fi
}
norm_dt() {
  local v="$1"
  case "$v" in
    today)   date -u +%Y-%m-%d ;;
    today-*) dt_shift "$(date -u +%Y-%m-%d)" "-${v#today-}" ;;
    [0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9])
             printf '%s-%s-%s\n' "${v:0:4}" "${v:4:2}" "${v:6:2}" ;;
    *)       printf '%s\n' "$v" ;;
  esac
}
DT_FROM="$(norm_dt "$DT_FROM")"
DT_TO="$(norm_dt "$DT_TO")"

# ---------------------------------------------------------------------------
# stage 表
# ---------------------------------------------------------------------------
# 字段：JOB_CLASS / ARGS / DEADLINE / 资源 /
#       PACKAGES（空=不需要 --packages 现拉）/ S3A_COMMITTER / DATASET_PVC
#
# 资源规格的取值理由（都是实测出来的，不是拍的）：
#   dataset-to-ods  —— 全量 71GB。executor 多给（重写文件是纯 I/O），deadline 12h
#                      （写 8629 个文件的 commit 在 rustfs 上慢一个量级）。
#   id-map          —— 整窗口 events ∪ orders 按 (device, user) 聚合再按设备取最新，
#                      是一次大 shuffle；规模落在 dwd 之下、dws 之上，所以给 8。
#                      结果只有几百万行（设备数），一次跑完两处物化（Hive + HBase）。
#   dim-to-hbase    —— 写 HBase 是逐行 Put，瓶颈在 region server，executor 给少一点
#                      免得把 HBase 打爆；维表本身只有 144 万行。
#   dwd-build       —— 17 亿行事件去重，整条链上最重的一步。12 executor × 4 core。
#   dws-build       —— 聚合，读 dwd 全量、写结果很小。
#   ads-build       —— 从 dws/dwd 出 9 张小表，轻。
#   ads-to-mysql    —— 只搬数据，driver 单核也够；给 2 executor 是给 JDBC 写入并行度。
#
# ⚠️ executor 最多能用多少内存 = **EXEC_MEM + EXEC_OVERHEAD** 这一个和，别的都不是旋钮。
#    Spark 建 executor pod 时会把 pod 模板里那个容器的 resources 整个覆盖成
#    heap+overhead（requests 和 limits 都写同一个值），所以模板里写多少都不生效，
#    LimitRange 的比值约束也就不适用（恒为 1）。堆外（S3A 的 disk buffer、ORC 写入的
#    列式/编码缓冲、shuffle 读的 direct buffer）只有 EXEC_OVERHEAD 这么多。
#    默认 overhead 是 max(384Mi, 0.1×heap)，8g 堆只剩 0.9g 给堆外 —— 写大表必被杀
#    （2026-11-30 装 ad_impressions 时实测：容器 10Gi，写盘 stage 开跑一分钟就 exit 137）。
#    driver 的 requests/limits 走下面的 DRIVER_*，仍受 LimitRange 的 memory 比值 ≤ 4 约束。
case "$STAGE" in
  dataset-to-ods)
    JOB_CLASS=com.db.course.spark.DatasetToOdsJob
    DEADLINE=43200
    # overhead 12g：写 11.6 亿行、52 个 256MB 文件时，4 个并发 task 的堆外
    # （S3A disk buffer + ORC 编码 + shuffle direct buffer）实测超过 2g（默认值）就被
    # 容器 OOMKilled。堆 8g 不动，堆外给到 12g ⇒ 容器 20Gi。
    EXEC_INSTANCES=10; EXEC_CORES=4; EXEC_MEM=8g; EXEC_OVERHEAD=12g; DRIVER_MEM=8g
    DRIVER_REQ_CPU=4; DRIVER_REQ_MEM=6Gi; DRIVER_LIM_MEM=12Gi
    DATASET_PVC=1; S3A_COMMITTER=magic; PACKAGES=""
    ARGS="--dataset-root /data --target-file-mb 256"
    # 没有 @DT@ —— 这一条 stage 默认整份装载，且**不会**因为命令行给了窗口就变小
    # （传了也无效，脚本会打提醒）。理由：ODS 是数据集的镜像，末尾要对 manifest 的
    # 行数；只有 events 是分区表，窗口从 dwd-build 起才有意义。
    # 想只装一段（首次打通链路、省掉 64GB 的 events）：
    #   --extra '--dt-from 2026-10-27 --dt-to 2026-11-25'
    # 对账是**按窗口**的：events 的期望行数取 manifest 里窗口内各文件的 rows 之和
    # （只有 events 是分区表），所以窗口装载照样能对平、作业退 0。
    ;;
  id-map)
    JOB_CLASS=com.db.course.spark.IdMapBuildJob
    DEADLINE=10800
    EXEC_INSTANCES=8; EXEC_CORES=4; EXEC_MEM=8g; EXEC_OVERHEAD=6g; DRIVER_MEM=8g
    DRIVER_REQ_CPU=4; DRIVER_REQ_MEM=6Gi; DRIVER_LIM_MEM=12Gi
    DATASET_PVC=0; S3A_COMMITTER=magic; PACKAGES=""
    ARGS="@DT@ --ods-db ods --dwd-db dwd --hbase-zk-quorum hbase-master-svc:2181"
    # 不开数据集 PVC：从 ods.* 读（事件已装进 Hive）。窗口既决定 dwd.dwd_id_map
    # 的覆盖率，也决定实时腿能补回多少匿名事件 —— 跑 "今天-1" 就只有昨天的设备。
    ;;
  dim-to-hbase)
    JOB_CLASS=com.db.course.spark.DimToHBaseJob
    DEADLINE=7200
    EXEC_INSTANCES=4; EXEC_CORES=2; EXEC_MEM=4g; EXEC_OVERHEAD=2g; DRIVER_MEM=4g
    DRIVER_REQ_CPU=2; DRIVER_REQ_MEM=4Gi; DRIVER_LIM_MEM=8Gi
    DATASET_PVC=0; S3A_COMMITTER=""; PACKAGES=""
    ARGS="--ods-db ods --hbase-zk-quorum hbase-master-svc:2181"
    ;;
  dwd-build)
    JOB_CLASS=com.db.course.spark.DwdBuildJob
    DEADLINE=21600
    EXEC_INSTANCES=12; EXEC_CORES=4; EXEC_MEM=8g; EXEC_OVERHEAD=8g; DRIVER_MEM=8g
    DRIVER_REQ_CPU=4; DRIVER_REQ_MEM=6Gi; DRIVER_LIM_MEM=12Gi
    # 不用 magic：dwd 全是按 dt 分区的表，magic 不支持动态分区覆盖（见 SparkSupport.session 的注释）。
    DATASET_PVC=0; S3A_COMMITTER=""; PACKAGES=""
    ARGS="@DT@ --ods-db ods --dwd-db dwd"
    ;;
  dws-build)
    JOB_CLASS=com.db.course.spark.DwsBuildJob
    DEADLINE=14400
    EXEC_INSTANCES=10; EXEC_CORES=4; EXEC_MEM=8g; EXEC_OVERHEAD=6g; DRIVER_MEM=8g
    DRIVER_REQ_CPU=4; DRIVER_REQ_MEM=6Gi; DRIVER_LIM_MEM=12Gi
    # 同上：dws 也是分区表，走 Spark 默认 committer。
    DATASET_PVC=0; S3A_COMMITTER=""; PACKAGES=""
    ARGS="@DT@ --dwd-db dwd --dws-db dws"
    ;;
  ads-build)
    JOB_CLASS=com.db.course.spark.AdsBuildJob
    DEADLINE=10800
    EXEC_INSTANCES=8; EXEC_CORES=4; EXEC_MEM=8g; EXEC_OVERHEAD=4g; DRIVER_MEM=8g
    DRIVER_REQ_CPU=4; DRIVER_REQ_MEM=6Gi; DRIVER_LIM_MEM=12Gi
    # 同上：ads 也是分区表，走 Spark 默认 committer。
    DATASET_PVC=0; S3A_COMMITTER=""; PACKAGES=""
    ARGS="@DT@ --dws-db dws --dwd-db dwd --ads-db ads"
    ;;
  ads-to-mysql)
    JOB_CLASS=com.db.course.spark.AdsToMySQLJob
    DEADLINE=3600
    EXEC_INSTANCES=2; EXEC_CORES=2; EXEC_MEM=4g; EXEC_OVERHEAD=2g; DRIVER_MEM=4g
    DRIVER_REQ_CPU=2; DRIVER_REQ_MEM=4Gi; DRIVER_LIM_MEM=8Gi
    DATASET_PVC=0; S3A_COMMITTER=""; PACKAGES=""
    ARGS="@DT@ --ads-db ads --mysql-url jdbc:mysql://mysql-svc:3306/db_course_analytics?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC --mysql-user root --mysql-password root"
    ;;
  *) echo "未知 stage: $STAGE" >&2; usage ;;
esac

# @DT@ 展开成 --dt-from/--dt-to；作业只认区间，不认单日。
ARGS="${ARGS//@DT@/--dt-from $DT_FROM --dt-to $DT_TO}"
# 写成 if 而不是 `[ -n "$EXTRA" ] && ARGS=…`：后者在 set -e 下虽然因为
# "&& 列表里非末位的命令"这一条豁免不会让脚本退出，但读的人每次都要停下来想一遍
# 它到底会不会退出 —— 这种需要想的地方就是将来出错的地方。
if [ -n "$EXTRA" ]; then ARGS="$ARGS $EXTRA"; fi
if [ "$DRY_RUN" = "1" ]; then ARGS="$ARGS --dry-run"; fi

# 提醒：这个 stage 的 ARGS 里没有 @DT@，命令行给的窗口被丢掉了。
# 为什么值得单独喊一声：`dataset-to-ods` 就是这样（它整份装载数据集，只有 ods.events
# 分区，窗口从 dwd-build 起才起作用）。而 `run-all.sh --dt-from today-30 --dt-to today-1`
# 会把窗口转发给每一个 stage —— docs 里的例子也是这么写的。用户以为跑了 30 天，
# 实际 ODS 装了整份 71GB，而且**不会报任何错**。属于本仓最讨厌的那类"安静地做了别的事"。
if [ "$DT_GIVEN" = "1" ] && [[ "$ARGS" != *"--dt-from"* ]]; then
  echo "!! $STAGE 不吃 --dt-from/--dt-to（ARGS 里没有 @DT@），你给的 $DT_FROM .. $DT_TO 已被丢弃。"
  echo "!! 该 stage 会按自己的默认范围跑（dataset-to-ods 就是整份数据集）。"
  echo "!! 要限窗口请用 --extra '--dt-from ... --dt-to ...'。"
fi

JOB_NAME="spark-$(printf '%s' "$STAGE" | tr '_' '-')"

# ---------------------------------------------------------------------------
# 填参
# ---------------------------------------------------------------------------
subst() {
  # sed 替换串里的三个特殊字符：`\`（转义引导）、`&`（"整个匹配"）、`|`（本函数用的分隔符）。
  # JDBC URL 里 `&` 是常客（?useSSL=false&allowPublicKeyRetrieval=true），漏了它
  # 参数会被悄悄改写成"匹配到的占位符本身"，作业拿到一串垃圾参数才报错，很难查。
  local val="${1//\\/\\\\}"
  val="${val//&/\\&}"
  val="${val//|/\\|}"
  printf '%s' "$val"
}

rendered="$(sed \
  -e "s|__JOB_NAME__|$(subst "$JOB_NAME")|g" \
  -e "s|__STAGE__|$(subst "$STAGE")|g" \
  -e "s|__JOB_CLASS__|$(subst "$JOB_CLASS")|g" \
  -e "s|__JOB_ARGS__|$(subst "$ARGS")|g" \
  -e "s|__DEADLINE__|$(subst "$DEADLINE")|g" \
  -e "s|__EXEC_INSTANCES__|$(subst "$EXEC_INSTANCES")|g" \
  -e "s|__EXEC_CORES__|$(subst "$EXEC_CORES")|g" \
  -e "s|__EXEC_MEM__|$(subst "$EXEC_MEM")|g" \
  -e "s|__EXEC_OVERHEAD__|$(subst "$EXEC_OVERHEAD")|g" \
  -e "s|__DRIVER_MEM__|$(subst "$DRIVER_MEM")|g" \
  -e "s|__DRIVER_REQ_CPU__|$(subst "$DRIVER_REQ_CPU")|g" \
  -e "s|__DRIVER_REQ_MEM__|$(subst "$DRIVER_REQ_MEM")|g" \
  -e "s|__DRIVER_LIM_MEM__|$(subst "$DRIVER_LIM_MEM")|g" \
  -e "s|__S3A_COMMITTER__|$(subst "$S3A_COMMITTER")|g" \
  -e "s|__PACKAGES__|$(subst "$PACKAGES")|g" \
  -e "s|__DATASET_PVC__|$(subst "$DATASET_PVC")|g" \
  "$TEMPLATE")"

if grep -q '__[A-Z_]\{2,\}__' <<<"$rendered"; then
  echo "!!! 模板里还有没被替换的占位符 —— run-stage.sh 加字段时漏了对应的 sed 分支：" >&2
  grep -o '__[A-Z_]\{2,\}__' <<<"$rendered" | sort -u >&2
  exit 1
fi

# ---------------------------------------------------------------------------
# apply
# ---------------------------------------------------------------------------
echo "=============================================================="
echo " stage      $STAGE"
echo " job        $JOB_NAME  ($JOB_CLASS)"
echo " 窗口       $DT_FROM .. $DT_TO"
echo " 参数       $ARGS"
echo " 资源       drv ${DRIVER_REQ_CPU}core/${DRIVER_MEM}  exec ${EXEC_INSTANCES}×${EXEC_CORES}core/${EXEC_MEM}"
echo "=============================================================="

# 同名 Job 是**不可变**的（spec.template 不能改），重跑必须删了重建。
# 用 --cascade=foreground 等 pod 真的没了再返回：background 删除会留下正在跑的
# driver pod，它会继续持有 executor 并往同一个数据集/表里写 —— 新老两个作业同时
# 写同一批 dt 分区，结果不可预期。
#
# ⚠️ foreground 删除要把 job 挂上 foregroundDeletion finalizer，由 kube 的 GC
# controller 删完 dependents 再摘掉它。这个集群的 GC 会积压：实测 2026-11-30
# 连删三个已完成的 Job 都卡住 10+ 分钟（job.batch ... deleted 已经打印，对象却
# 还在，`deletionTimestamp` 挂着 finalizer）。所以这里加一个兜底：等 75 秒还没
# 返回、且确实**没有残留 pod**（说明 dependents 已经清干净，只是 finalizer 没
# 被摘），就手动清 finalizer 解卡。有残留 pod 时不动 —— 那种时候摘掉 finalizer
# 会让旧 driver 变成孤儿继续写表，正是上面那段要防的事。
if $KCTL get job "$JOB_NAME" -n "$NS" >/dev/null 2>&1; then
  echo "→ 删除已存在的 Job $JOB_NAME（等 pod 真正退出）"
  $KCTL delete job "$JOB_NAME" -n "$NS" --cascade=foreground --ignore-not-found &
  del_pid=$!
  for _ in $(seq 1 15); do
    kill -0 "$del_pid" 2>/dev/null || break
    sleep 5
  done
  if kill -0 "$del_pid" 2>/dev/null; then
    # 只把 Running/Pending（含 Terminating）算作"还没退出"；Completed/Error 的 pod
    # 已经不会再写任何东西，它们清不掉同样是 GC 积压，不该挡住解卡。
    left=$($KCTL get pods -n "$NS" -l "job-name=$JOB_NAME" \
             -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' 2>/dev/null \
           | grep -cE '^(Running|Pending)$' || true)
    if [ "${left:-0}" = "0" ]; then
      echo "→ foreground 删除卡在 GC finalizer（无残留 pod），手动清 finalizer 解卡"
      $KCTL patch job "$JOB_NAME" -n "$NS" --type=merge \
        -p '{"metadata":{"finalizers":null}}' >/dev/null
    else
      echo "→ foreground 删除仍在等 $left 个残留 pod 退出（不动 finalizer）"
    fi
    wait "$del_pid" 2>/dev/null || true
  fi
fi

printf '%s' "$rendered" | $KCTL apply -f - -n "$NS"

if [ "$WAIT" = "0" ]; then echo "→ --no-wait，已提交"; exit 0; fi

# ---------------------------------------------------------------------------
# 等结果
# ---------------------------------------------------------------------------
# 不 `kubectl logs -f` 直接等原因有两个：
#   1) pod 还没起来时 logs -f 会立刻报 NotFound 退出（要重试循环）
#   2) 需要的是**最终成败**，日志只是过程
# 所以轮询 Job 的 condition，期间不打印日志；失败时再抓日志 —— 失败日志是排障
# 需要的，成功日志没人看（要看的话 kubectl logs 随时可查，pod 保留 1 天）。
echo "→ 等待 Job 完成（driver pod 起来约 1-2 分钟：3 个 initContainer，其中 Spark 发行包 410MB）"
while :; do
  cond="$($KCTL get job "$JOB_NAME" -n "$NS" -o jsonpath='{.status.conditions[*].type}' 2>/dev/null || true)"
  case "$cond" in
    *Complete*) echo "✓ $STAGE 完成";   exit 0 ;;
    *Failed*)   echo "✗ $STAGE 失败";   break ;;
  esac
  phase="$($KCTL get pods -n "$NS" -l stage="$STAGE" -o jsonpath='{.items[0].status.phase}' 2>/dev/null || true)"
  case "$phase" in
    Failed)  echo "✗ driver pod Failed（没有 Job condition —— 多半是镜像拉不动或 pod 建不出来）"; break ;;
  esac
  sleep 20
done

echo "--------------------------------------------------------------"
echo "最近 200 行日志："
$KCTL logs -n "$NS" -l stage="$STAGE" --tail=200 2>&1 || true
echo "--------------------------------------------------------------"
echo "pod 事件（FailedCreate / OOMKilled / ImagePullBackOff 只会出现在这里）："
$KCTL get events -n "$NS" --field-selector involvedObject.name="$JOB_NAME" 2>&1 | tail -20 || true
exit 1
