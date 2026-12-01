const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const express = require('express');
const { mountDashboardTest } = require('./dashboardTest');

const users = {
  owner: { id: 100, role: 'Admin' },
  anotherAdmin: { id: 101, role: 'Admin' },
  tabletUser: { id: 200, role: 'Filiale', filiale: 'Ahaus' },
  anotherAhaus: { id: 201, role: 'Filiale', filiale: 'Ahaus' },
  otherBranch: { id: 300, role: 'Filiale', filiale: 'Telgte' },
};

async function setup(t, config = { DASHBOARD_TEST_ENABLED: 'true', DASHBOARD_TEST_ADMIN_ID: '100' }) {
  let time = Date.UTC(2026, 11, 1, 13);
  const app = express();
  app.use(express.json());
  mountDashboardTest(app, {
    env: config,
    now: () => time,
    verifyToken: () => (req, res, next) => {
      req.user = users[req.get('Authorization')?.slice(7)];
      if (!req.user) return res.sendStatus(401);
      next();
    },
  });
  const server = await new Promise((resolve) => {
    const listener = app.listen(0, '127.0.0.1', () => resolve(listener));
  });
  t.after(() => new Promise((resolve) => server.close(resolve)));

  const call = async (action, user, payload = {}) => {
    const response = await fetch(`http://127.0.0.1:${server.address().port}/api/dashboard-test/${action}`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${user}`, 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const data = (response.headers.get('content-type') || '').includes('application/json') ? await response.json() : null;
    return { status: response.status, data, cache: response.headers.get('cache-control') };
  };
  return { call, advance: (ms) => { time += ms; } };
}

test('test controls are disabled by default and the pilot requires an authenticated allowlisted admin', async (t) => {
  const disabled = await setup(t, {});
  assert.equal((await disabled.call('start', 'owner')).status, 404);
  const unavailable = await setup(t, { DASHBOARD_TEST_ENABLED: 'true' });
  assert.equal((await unavailable.call('start', 'owner')).status, 404);
  const { call } = await setup(t, { DASHBOARD_TEST_ENABLED: 'true', CARD_PAYMENTS_BETA_PETER_ID: '100' });
  assert.equal((await call('start', 'anonymous')).status, 401);
  for (const login of ['anotherAdmin', 'otherBranch', 'tabletUser']) {
    assert.equal((await call('start', login)).status, 403);
  }
  assert.equal((await call('status', 'owner')).data.test, null);
});

test('only the owner across devices and the one approved Ahaus tablet get the test notification', async (t) => {
  const { call, advance } = await setup(t);
  const tablet = randomUUID();
  const start = await call('start', 'owner');
  const first = start.data.test;
  assert.equal(start.cache, 'no-store');
  assert.equal((await call('start', 'owner')).data.test.id, first.id);
  assert.equal((await call('status', 'owner')).data.test.id, first.id);
  assert.equal((await call('status', 'tabletUser')).data.test, null);
  assert.equal((await call('status', 'otherBranch')).status, 403);
  assert.equal((await call('join', 'otherBranch', { code: first.joinCode, deviceToken: tablet })).status, 403);
  assert.equal((await call('join', 'tabletUser', { code: 'BAD', deviceToken: tablet })).status, 409);

  assert.equal((await call('join', 'tabletUser', { code: first.joinCode, deviceToken: tablet })).data.test.id, first.id);
  assert.equal((await call('join', 'tabletUser', { code: first.joinCode, deviceToken: tablet })).data.test.id, first.id);
  assert.equal((await call('join', 'tabletUser', { code: first.joinCode, deviceToken: randomUUID() })).status, 409);
  assert.equal((await call('join', 'anotherAhaus', { code: first.joinCode, deviceToken: randomUUID() })).status, 409);
  assert.equal((await call('status', 'anotherAhaus', { deviceToken: tablet })).data.test, null);
  assert.equal((await call('status', 'tabletUser')).data.test, null);
  assert.deepEqual((await call('status', 'tabletUser', { deviceToken: tablet })).data.test, { id: first.id, expiresAt: first.expiresAt });
  assert.equal((await call('stop', 'tabletUser')).status, 403);
  assert.equal((await call('status', 'owner')).data.test.joinCode, null);

  advance(5 * 60_000);
  assert.equal((await call('status', 'owner')).data.test, null);
  assert.equal((await call('status', 'tabletUser', { deviceToken: tablet })).data.test, null);
  assert.notEqual((await call('start', 'owner')).data.test.id, first.id);
  assert.equal((await call('stop', 'owner')).data.test, null);
});
