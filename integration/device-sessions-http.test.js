const assert = require('node:assert/strict');
const { randomBytes, randomUUID } = require('node:crypto');
const { once } = require('node:events');
const test = require('node:test');
const { readFile } = require('node:fs/promises');
const path = require('node:path');
const { PGlite } = require('@electric-sql/pglite');
const bcrypt = require('bcrypt');
const express = require('express');
const jwt = require('jsonwebtoken');
const { createAuthHandlers } = require('../lib/auth');
const { createDeviceSessions } = require('../lib/deviceSessions');
const { createVerifyToken } = require('../middleware/verifyToken');
const { mountDeviceSessions } = require('../routes/deviceSessions');

test('Gerätesitzungen mit dem Produktionsschema und lokalen Testdaten', async (t) => {
  const db = new PGlite();
  t.after(() => db.close());
  await db.exec(`
    CREATE SCHEMA core;
    CREATE TABLE public.users (
      id integer PRIMARY KEY, name text NOT NULL, password text NOT NULL, role text NOT NULL,
      filiale text, email text, force_password_change boolean NOT NULL DEFAULT false,
      active boolean NOT NULL DEFAULT true, token_version integer NOT NULL DEFAULT 0
    );
    CREATE TABLE core.app_runtime_control (control_key text PRIMARY KEY, mode text, session_epoch bigint);
    INSERT INTO core.app_runtime_control VALUES ('global','normal',0);
    CREATE TABLE public.user_security_audit (
      actor_user_id integer, actor_name text, target_user_id integer, target_name text,
      action text NOT NULL, details jsonb
    );
  `);
  const fixturePass = randomBytes(18).toString('hex');
  const hash = await bcrypt.hash(fixturePass, 4);
  await db.query(`INSERT INTO public.users (id,name,password,role)
    VALUES (1,'sandbox-admin',$1,'Admin'),(2,'sandbox-tour',$1,'User')`, [hash]);
  await db.exec(await readFile(path.join(__dirname, '../migrations/072_device_sessions.sql'), 'utf8'));
  const pool = {
    query: db.query.bind(db),
    connect: async () => ({ query: db.query.bind(db), release() {} }),
  };
  const jwtSecret = randomBytes(32).toString('hex');
  const deviceSessions = createDeviceSessions(pool);
  const verifyToken = createVerifyToken({ pool, jwtSecret, deviceSessions });
  const auth = createAuthHandlers({ pool, jwtSecret, deviceSessions });
  const app = express();
  app.use(express.json());
  app.post('/api/login', auth.login);
  app.get('/api/session', verifyToken({ allowForcePasswordChange: true }), auth.session);
  app.post('/api/users/me/change-password', verifyToken({ allowForcePasswordChange: true }), auth.changePassword);
  app.get('/api/filialen', verifyToken(), (_req, res) => res.json([]));
  mountDeviceSessions(app, { verifyToken, sessions: deviceSessions, allowAdministration: true });
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => server.close(resolve)));
  const origin = `http://127.0.0.1:${server.address().port}`;

  async function request(path, { method = 'GET', token, body, agent } = {}) {
    const response = await fetch(origin + path, {
      method, signal: AbortSignal.timeout(8000), body: body && JSON.stringify(body),
      headers: { ...(token && { Authorization: `Bearer ${token}` }), ...(body && { 'Content-Type': 'application/json' }),
        ...(agent && { 'User-Agent': agent }) },
    });
    return { status: response.status, body: await response.json().catch(() => null) };
  }
  async function login(name, pass, installationKey = randomUUID(), { agent, isPwa = false } = {}) {
    const result = await request('/api/login', {
      method: 'POST', agent, body: { name, password: pass, installationKey, isPwa },
    });
    assert.equal(result.status, 200, JSON.stringify(result.body));
    return result.body;
  }

  const admin = await login('sandbox-admin', fixturePass);
  const tour = fixturePass;
  const installation = randomUUID();
  const computer = await login('sandbox-tour', tour, installation, { agent: 'Mozilla/5.0 (Windows NT 10.0) Chrome/133.0 Safari/537.36' });
  const tablet = await login('sandbox-tour', tour, randomUUID(), { agent: 'Mozilla/5.0 (iPad) Version/17.0 Safari/605.1', isPwa: true });
  const sessionA = computer.deviceSession;
  const sessionB = tablet.deviceSession;
  const adminHeaders = { token: admin.token };
  const authA = { token: computer.token };
  const authB = { token: tablet.token };
  const deviceA = `/api/admin/devices/${sessionA.deviceId}`;
  const readSession = (auth) => request('/api/session', auth);
  const activity = (auth) => request('/api/session/activity', { ...auth, method: 'POST' });
  const both = await request('/api/admin/device-sessions', adminHeaders);
  assert.equal(both.status, 200, JSON.stringify(both.body));
  const listed = both.body.sessions.find(session => session.id === sessionB.id);
  assert.deepEqual([listed.deviceType, listed.browser, listed.isPwa, listed.status], ['tablet', 'Safari', true, 'active']);
  assert.notEqual(sessionA.deviceId, sessionB.deviceId);
  assert.notEqual(sessionA.deviceId, installation);
  assert.equal((await request('/api/admin/device-sessions', authA)).status, 403);
  assert.equal((await request(deviceA, { ...authA, method: 'PATCH', body: { autoLogoutEnabled: false } })).status, 403);
  const oldClaims = jwt.decode(computer.token);
  const tokenWithoutSession = jwt.sign({
    id: oldClaims.id, tokenVersion: oldClaims.tokenVersion, sessionEpoch: oldClaims.sessionEpoch,
  }, jwtSecret, { expiresIn: 600 });
  assert.equal((await readSession({ token: tokenWithoutSession })).status, 401);

  await t.test('Hintergrundabfragen setzen die Frist nicht zurück, Benutzeraktivität schon', async () => {
    assert.equal((await readSession(authA)).body.deviceSession.lastActivityAt, sessionA.lastActivityAt);
    assert.equal((await request('/api/filialen', authA)).status, 200);
    assert.equal((await readSession(authA)).body.deviceSession.revision, sessionA.revision);
    const touched = await activity(authA);
    assert.equal(touched.status, 200, JSON.stringify(touched.body));
    const info = touched.body.deviceSession;
    assert.ok(Date.parse(info.lastActivityAt) > Date.parse(sessionA.lastActivityAt));
    assert.ok(Math.abs(Date.parse(info.idleExpiresAt) - Date.parse(info.lastActivityAt) - 600_000) <= 1);
    assert.equal(info.expiresAt, sessionA.expiresAt);
    assert.equal((await readSession(authB)).body.deviceSession.revision, sessionB.revision);
  });

  await t.test('Admin beendet gezielt nur eine Sitzung desselben Benutzers', async () => {
    assert.equal((await request(`/api/admin/device-sessions/${sessionB.id}`, { ...adminHeaders, method: 'DELETE' })).status, 204);
    assert.equal((await activity(authB)).body.code, 'SESSION_REVOKED');
    assert.equal((await readSession(authA)).status, 200);
  });

  await t.test('nach Standby und Fristüberschreitung kann keine Aktivität die Sitzung wieder öffnen', async () => {
    await pool.query(`UPDATE core.auth_device_sessions SET last_activity_at=clock_timestamp()-INTERVAL '10 minutes',
      idle_expires_at=clock_timestamp() WHERE id=$1`, [sessionA.id]);
    assert.equal((await readSession(authA)).body.code, 'SESSION_IDLE');
    assert.equal((await request('/api/filialen', authA)).status, 401);
    assert.equal((await activity(authA)).body.code, 'SESSION_IDLE');
    assert.equal((await request(deviceA, { ...adminHeaders, method: 'PATCH', body: { name: 'Tagesplan-Test', autoLogoutEnabled: false } })).status, 204);
    assert.equal((await readSession(authA)).body.code, 'SESSION_IDLE');
  });

  await t.test('Geräteausnahme bleibt beim erneuten Login bestehen und die absolute Frist gilt weiter', async () => {
    const display = await login('sandbox-tour', tour, installation);
    const info = display.deviceSession;
    const displayAuth = { token: display.token };
    assert.equal(info.deviceId, sessionA.deviceId);
    assert.notEqual(info.id, sessionA.id);
    assert.equal(info.autoLogoutEnabled, false);
    await pool.query(`UPDATE core.auth_device_sessions SET last_activity_at=clock_timestamp()-INTERVAL '1 hour' WHERE id=$1`, [info.id]);
    assert.equal((await readSession(displayAuth)).status, 200);
    assert.equal((await request('/api/admin/device-sessions', adminHeaders)).body.sessions
      .find(session => session.id === info.id).deviceName, 'Tagesplan-Test');
    await pool.query('UPDATE core.auth_device_sessions SET expires_at=clock_timestamp() WHERE id=$1', [info.id]);
    assert.equal((await readSession(displayAuth)).body.code, 'SESSION_EXPIRED');
    assert.equal((await request(deviceA, { ...adminHeaders, method: 'PATCH', body: { autoLogoutEnabled: true } })).status, 204);
    const returned = await login('sandbox-tour', tour, installation);
    assert.equal(returned.deviceSession.autoLogoutEnabled, true);
    assert.equal((await request('/api/session/logout', { token: returned.token, method: 'POST' })).status, 204);
    assert.equal((await readSession({ token: returned.token })).body.code, 'SESSION_REVOKED');
  });

  await t.test('Passwortwechsel erneuert das Token und lässt andere Sitzungen ablaufen', async () => {
    const current = await login('sandbox-tour', tour, installation);
    const other = await login('sandbox-tour', tour);
    const newPassword = randomBytes(18).toString('hex');
    const changed = await request('/api/users/me/change-password', {
      token: current.token, method: 'POST', body: { oldPassword: tour, newPassword },
    });
    assert.equal(changed.status, 200, JSON.stringify(changed.body));
    assert.equal(changed.body.deviceSession.id, current.deviceSession.id);
    assert.equal((await readSession({ token: changed.body.token })).status, 200);
    assert.equal((await readSession({ token: current.token })).status, 401);
    assert.equal((await readSession({ token: other.token })).status, 401);
  });
});
