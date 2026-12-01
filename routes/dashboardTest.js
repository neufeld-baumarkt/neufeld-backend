const { randomBytes, randomUUID } = require('node:crypto');
const express = require('express');

const durationMs = 5 * 60_000;

function mountDashboardTest(app, { env, verifyToken, now = Date.now }) {
  const adminId = Number(env.DASHBOARD_TEST_ADMIN_ID ?? env.CARD_PAYMENTS_BETA_PETER_ID);
  if (env.DASHBOARD_TEST_ENABLED !== 'true' || !Number.isSafeInteger(adminId) || adminId < 1) return;

  let run = null;
  const router = express.Router();
  const isOwner = (user) => user.role === 'Admin' && user.id === adminId;
  const isAhaus = (user) => user.filiale?.trim().toLowerCase() === 'ahaus';

  function currentRun() {
    if (run && run.expiresAt <= now()) run = null;
    return run;
  }

  function getStatus(req) {
    const active = currentRun();
    const owner = isOwner(req.user);
    const tablet = active?.tablet;
    const joined = Boolean(tablet && req.user.id === tablet.userId && isAhaus(req.user)
      && req.body?.deviceToken === tablet.token);
    return {
      canStart: owner,
      canJoin: Boolean(active && !owner && isAhaus(req.user) && !tablet),
      test: active && (owner || joined) ? {
        id: active.id,
        expiresAt: active.expiresAt,
        ...(owner ? { joinCode: tablet ? null : active.joinCode, tabletJoined: Boolean(tablet) } : {}),
      } : null,
    };
  }

  router.use(verifyToken(), (req, res, next) => {
    res.set('Cache-Control', 'no-store');
    if (!isOwner(req.user) && !isAhaus(req.user)) return res.sendStatus(403);
    next();
  });

  router.post('/status', (req, res) => res.json(getStatus(req)));

  router.post('/start', (req, res) => {
    if (!isOwner(req.user)) return res.sendStatus(403);
    if (!currentRun()) {
      run = { id: randomUUID(), expiresAt: now() + durationMs, joinCode: randomBytes(6).toString('hex').toUpperCase(), tablet: null };
    }
    return res.json(getStatus(req));
  });

  router.post('/join', (req, res) => {
    const active = currentRun();
    const code = typeof req.body?.code === 'string' ? req.body.code.trim().toUpperCase() : '';
    const deviceToken = typeof req.body?.deviceToken === 'string' ? req.body.deviceToken : '';
    const validDevice = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(deviceToken);
    if (validDevice && getStatus(req).test && !isOwner(req.user)) return res.json(getStatus(req));
    if (!validDevice || !active || active.tablet || isOwner(req.user) || !isAhaus(req.user) || code !== active.joinCode) {
      return res.status(409).json({ message: 'Testcode ungültig, abgelaufen oder bereits verwendet.' });
    }
    active.tablet = { userId: req.user.id, token: deviceToken };
    active.joinCode = null;
    return res.json(getStatus(req));
  });

  router.post('/stop', (req, res) => {
    if (!isOwner(req.user)) return res.sendStatus(403);
    run = null;
    return res.json(getStatus(req));
  });

  app.use('/api/dashboard-test', router);
}

module.exports = { mountDashboardTest };
