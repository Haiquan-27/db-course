// stress-timer.js — 压测时长的停止时刻与过期判定（纯函数，无副作用，便于单测）。
//
// 语义：durationSec<=0 / undefined / null → 不限（stopAt=0，跑到手动 /stop）。
// 被 realtime-generator.js 的 runLoop / _workerLoop / getStatus 调用。

export function computeStopAt(durationSec, now = Date.now()) {
  return durationSec > 0 ? now + durationSec * 1000 : 0
}

export function isExpired(stopAt, now = Date.now()) {
  return stopAt > 0 && now >= stopAt
}

export function remainingSec(stopAt, now = Date.now()) {
  if (!stopAt) return null
  return Math.max(0, Math.round((stopAt - now) / 1000))
}
