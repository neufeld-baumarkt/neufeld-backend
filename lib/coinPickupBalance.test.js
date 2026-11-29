const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { issueCoinCountWindow, verifyCoinCountWindow } = require('./coinPickupBalance');

test('bindet den Start der Tresorzählung an Filiale, Datum und Zeit', () => {
  const previous = process.env.JWT_SECRET;
  process.env.JWT_SECRET = randomUUID();
  try {
    const context = { branchId: 1, businessDate: '2026-11-29' };
    const window = issueCoinCountWindow(context, '2026-11-29T13:00:00.000Z');
    assert.equal(verifyCoinCountWindow(context, window), true);
    assert.equal(verifyCoinCountWindow({ ...context, branchId: 2 }, window), false);
    assert.equal(verifyCoinCountWindow({ ...context, businessDate: '2026-11-30' }, window), false);
    assert.equal(verifyCoinCountWindow(context, { ...window, countedAt: '2026-11-29T13:01:00.000Z' }), false);
    assert.equal(verifyCoinCountWindow(context, { ...window, signature: [window.signature] }), false);
  } finally {
    if (previous === undefined) delete process.env.JWT_SECRET;
    else process.env.JWT_SECRET = previous;
  }
});
