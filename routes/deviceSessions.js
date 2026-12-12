const { sessionView } = require('../lib/deviceSessions');

function mountDeviceSessions(app, { verifyToken, sessions, allowAdministration }) {
  const sessionUser = verifyToken({ allowForcePasswordChange: true });
  const handle = (action) => async (req, res) => {
    try { await action(req, res); }
    catch (error) {
      const status = error.statusCode || 500;
      if (status >= 500) console.error('[DEVICE_SESSIONS]', error.code || error.name);
      res.status(status).json({
        message: status >= 500 ? 'Gerätesitzung konnte nicht verarbeitet werden.' : error.message,
        ...(status < 500 && error.code ? { code: error.code } : {}),
      });
    }
  };
  app.post('/api/session/activity', sessionUser, handle(async (req, res) => {
    const updated = await sessions.touch(req.deviceSession.id, req.user);
    res.json({ deviceSession: sessionView(updated) });
  }));
  app.post('/api/session/logout', sessionUser, handle(async (req, res) => {
    await sessions.end(req.deviceSession.id, req.user);
    res.sendStatus(204);
  }));
  if (!allowAdministration) return;
  const admin = verifyToken('Admin');
  app.get('/api/admin/device-sessions', admin, handle(async (req, res) => {
    res.json({ sessions: await sessions.list(), currentSessionId: req.deviceSession.id });
  }));
  app.patch('/api/admin/devices/:id', admin, handle(async (req, res) => {
    await sessions.configure(req.params.id, req.body);
    res.sendStatus(204);
  }));
  app.delete('/api/admin/device-sessions/:id', admin, handle(async (req, res) => {
    await sessions.end(req.params.id, null, 'revoked');
    res.sendStatus(204);
  }));
}

module.exports = { mountDeviceSessions };
