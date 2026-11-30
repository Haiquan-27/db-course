'use strict';

/**
 * 回放节奏。两个独立的闸门，取更慢的那个：
 *
 *   --speed N   按事件时间加速 N 倍。数据集里一天的 460 万条事件横跨 24 小时，
 *               --speed 86400 就是"一天 1 秒"。这是演示用的：让看板在短时间里
 *               看到一整天的数字往上跳，而不用等一整天。
 *   --rate N    每秒最多吐 N 条。这是**保护集群**用的：回放器不限速时能把
 *               Kafka 打成背压，Flume 的 channel 塞满，Flink 反压到源头，
 *               最后表现成"回放器卡住"（其实是被下游堵住了）。
 *
 * 实现刻意不用"每条事件一个 setTimeout/Promise"：4.6M 条事件那样会每秒造几百万个
 * 定时器。这里算**目标墙钟时刻**（虚拟时间轴上的位置），只在落后超过 1ms 时才 sleep
 * 一次 —— 单条事件的调度成本近乎为零。
 */
class Pacer {
  constructor({ speed = 0, rate = 0 } = {}) {
    this.speed = speed > 0 ? speed : 0;
    this.rate = rate > 0 ? rate : 0;
    this.originEventMs = null; // 第一条事件的 event_time
    this.originWallMs = null; // 吐第一条事件的墙钟
    this.count = 0;
    this.sleptMs = 0;
  }

  /** 每条事件调用一次；内部按需 sleep。 */
  async tick(eventMs) {
    if (Number.isFinite(eventMs)) {
      if (this.originEventMs === null) this.originEventMs = eventMs;
    }
    if (this.originWallMs === null) this.originWallMs = Date.now();

    this.count += 1;

    let target = -Infinity;

    if (this.speed > 0 && Number.isFinite(eventMs) && Number.isFinite(this.originEventMs)) {
      target = Math.max(
        target,
        this.originWallMs + (eventMs - this.originEventMs) / this.speed
      );
    }
    if (this.rate > 0) {
      target = Math.max(target, this.originWallMs + (this.count / this.rate) * 1000);
    }
    if (target === -Infinity) return; // 不限速

    const wait = target - Date.now();
    if (wait > 1) {
      this.sleptMs += wait;
      await sleep(wait);
    }
  }

  describe() {
    const parts = [];
    parts.push(this.speed > 0 ? `加速 ${this.speed}x` : '不限速（尽快）');
    if (this.rate > 0) parts.push(`上限 ${this.rate} 条/秒`);
    return parts.join('，');
  }
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

module.exports = { Pacer, sleep };
