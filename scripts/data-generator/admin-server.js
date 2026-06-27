// admin-server.js
// Express admin API for the realtime generator. Started by realtime-generator.js
// when --admin-port > 0. Allows crowd-frontend benchmark page to start/stop the
// load, switch the stressed student, and read status/config.
//
// Endpoints:
//   POST /start   {studentId?, qps?}        -> setStudentId/setQps + runLoop if not running
//   POST /stop                              -> stop()
//   GET  /status                            -> getStatus()
//   POST /config   {studentId?, qps?, concurrency?} -> apply without starting
import express from 'express';

export function startAdminServer(sim, port) {
  const app = express();
  app.use(express.json());

  app.post('/start', async (req, res) => {
    try {
      const { studentId, qps } = req.body || {};
      if (studentId) sim.setStudentId(studentId);
      if (qps) sim.setQps(qps);
      // Kick off the worker loop in the background — runLoop resolves only when
      // sim.running flips to false, so we must NOT await it here (would hang the
      // response until /stop). _runLoopGuarded's _loopRunning guard makes this
      // re-entrant safe.
      if (!sim.running) {
        sim.runLoop().catch(e => console.error('[admin] runLoop error:', e.message));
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
    if (studentId) sim.setStudentId(studentId);
    if (qps) sim.setQps(qps);
    if (concurrency) sim.concurrency = concurrency;
    res.json({ ok: true, status: sim.getStatus() });
  });

  app.listen(port, () => console.log(`[admin] listening on :${port}`));
  return app;
}
