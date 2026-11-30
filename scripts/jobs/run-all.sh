#!/bin/bash
# =============================================================================
# 按依赖顺序把批腿的七个 stage 全跑一遍
# =============================================================================
#   bash scripts/jobs/run-all.sh --dt-from today-30 --dt-to today-1
#   bash scripts/jobs/run-all.sh --dt-from 2025-11-26 --dt-to 2026-11-25 --skip dataset-to-ods
#   bash scripts/jobs/run-all.sh --from dws-build          # 从中间某一步接着跑
#
# ---------------------------------------------------------------------------
# 为什么要一份"顺序"的显式声明
# ---------------------------------------------------------------------------
# 后面的 stage 读前面写的表。顺序错了不会报"顺序错"，只会报表不存在或者（更糟）
# 读到上一次运行留下的旧分区 —— 后者不报错，只是数字不对，而数字不对是这个系统里
# 最难被发现的一类故障。
#
#   dataset-to-ods  数据集 parquet → Hive ods.*（读 PVC）
#   id-map          ods.events ∪ ods.orders → dwd.dwd_id_map + HBase dim:id_map
#                   （device_id → user_id；补回数据集里缺失的 user_id，两腿共用）
#   dim-to-hbase    ods 维表 → HBase dim:*（Flink 实时腿的 id-mapping 用）
#   dwd-build       ods → dwd.*（去重、规整、维表衍生列、漏斗步）
#   dws-build       dwd → dws.*（用户/餐厅粒度的汇总）
#   ads-build       dws+dwd → ads.*（九张分析结果表）
#   ads-to-mysql    ads.* → MySQL（前端毫秒查的那一层）
#
# **失败即停**：某个 stage 挂了就停在原地，不带着半截数据往下走。下游全部依赖上游，
# 继续跑只会把错误的数据往下传播，而每个 stage 动辄半小时 —— 早停早发现。
# =============================================================================
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ALL_STAGES=(dataset-to-ods id-map dim-to-hbase dwd-build dws-build ads-build ads-to-mysql)

FROM=""; SKIP=(); PASS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --from) FROM="$2"; shift 2 ;;
    --skip) SKIP+=("$2"); shift 2 ;;
    -h|--help) sed -n '2,24p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) PASS+=("$1"); shift ;;
  esac
done

if [ -n "$FROM" ]; then
  # 先校验 --from 拼对了没有。不校验的话写错一个字母（--from dwsbuld）会**安静地
  # 什么都不跑**然后打印"全部 stage 完成" —— 最坏的一种失败：看起来成功了。
  found=0
  for s in "${ALL_STAGES[@]}"; do [ "$s" = "$FROM" ] && found=1; done
  if [ "$found" != "1" ]; then
    echo "!!! --from $FROM 不在 stage 列表里：${ALL_STAGES[*]}" >&2
    exit 1
  fi
fi

running=0
[ -z "$FROM" ] && running=1
for s in "${ALL_STAGES[@]}"; do
  [ "$s" = "$FROM" ] && running=1
  [ "$running" = "1" ] || continue
  for k in ${SKIP+"${SKIP[@]}"}; do
    [ "$k" = "$s" ] && { echo "── 跳过 $s（--skip）"; continue 2; }
  done
  echo ""
  echo "########################  $s  ########################"
  bash "$HERE/run-stage.sh" "$s" ${PASS+"${PASS[@]}"}
done

echo ""
echo "全部 stage 完成。"
