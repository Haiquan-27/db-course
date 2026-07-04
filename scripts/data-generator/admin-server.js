// admin-server.js
// Express admin API for the realtime generator. Started by realtime-generator.js
// when --admin-port > 0. Allows crowd-frontend benchmark page to start/stop the
// load, switch the stressed student, and read status/config.
//
// Endpoints:
//   POST /start   {studentId?, qps?, concurrency?, durationSec?} -> ... + runLoop(durationSec)
//   POST /stop                              -> stop()
//   GET  /status                            -> getStatus()
//   POST /config   {studentId?, qps?, concurrency?} -> apply without starting
import express from 'express';

export function startAdminServer(sim, port) {
  const app = express();
  app.use(express.json());

  app.post('/start', async (req, res) => {
    try {
      const { studentId, qps, concurrency, durationSec } = req.body || {};
      // 显式传 studentId（含空串）才覆盖：空串 = 不归属任何学生 → 压测老师的
      // 无前缀表（crowd-api 走公共默认、dining-api 走固定库）。undefined 表示调用方
      // 未指定，保持原值。旧实现 `if (studentId)` 把空串当"不设"，会残留上一次的学生 ID。
      if (studentId !== undefined) sim.setStudentId(studentId);
      if (qps) sim.setQps(qps);
      if (concurrency) sim.concurrency = concurrency;
      // durationSec<=0 / undefined → 不限（runLoop 内 computeStopAt 返回 0）
      // Kick off the worker loop in the background — runLoop resolves only when
      // sim.running flips to false, so we must NOT await it here (would hang the
      // response until /stop). _runLoopGuarded's _loopRunning guard makes this
      // re-entrant safe.
      if (!sim.running) {
        sim.runLoop(durationSec).catch(e => console.error('[admin] runLoop error:', e.message));
      }
      res.json({ ok: true, status: sim.getStatus() });
    } catch (e) {
      res.status(500).json({ ok: false, error: e.message });
    }
  });

  app.post('/stop', (req, res) => {
    sim.stop();
    res.json({ ok: true, status: sim.getStatus() });
  });

  app.get('/status', (req, res) => res.json(sim.getStatus()));

  app.post('/config', (req, res) => {
    const { studentId, qps, concurrency } = req.body || {};
    if (studentId !== undefined) sim.setStudentId(studentId);
    if (qps) sim.setQps(qps);
    if (concurrency) sim.concurrency = concurrency;
    res.json({ ok: true, status: sim.getStatus() });
  });

  app.listen(port, () => console.log(`[admin] listening on :${port}`));
  return app;
}
