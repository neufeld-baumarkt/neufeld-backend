const { test } = require('node:test');
const assert = require('node:assert/strict');
const { mayResolveSafeDifference, resolutionValues } = require('./safeDifferencePolicy');
const { normalizeCloseException } = require('./dayCloseFinalizePolicy');

test('Tresorklärung ist an die drei zuständigen Identitäten gebunden', () => {
  const env = {
    CARD_PAYMENTS_BETA_PETER_ID: '101', CARD_PAYMENTS_BETA_ALEX_ID: '102', CARD_PAYMENTS_BETA_MIRKO_ID: '103',
  };
  for (const id of [101, 102, 103]) assert.equal(mayResolveSafeDifference({ id, role:'Supervisor' }, env), true);
  assert.equal(mayResolveSafeDifference({ id:103, role:'Filiale' }, env), false);
  assert.equal(mayResolveSafeDifference({ id:999, name:'Mirko', role:'Admin' }, env), false);
});

test('Klärung akzeptiert bestätigten Istwert oder korrigiertes Soll und verlangt Übereinstimmung', () => {
  const count = { counted_total_cents:9900, eurocontrol_total_cents:10000 };
  const reason = 'Gemeinsam nachgezählt';
  assert.deepEqual(resolutionValues(count, { actualCents:10000, physicalCountConfirmed:true, reason }), { actual:10000, target:10000, reason });
  assert.deepEqual(resolutionValues(count, { targetCents:9900, reason }), { actual:9900, target:9900, reason });
  assert.throws(() => resolutionValues(count, { actualCents:10000, reason }));
  assert.throws(() => resolutionValues(count, { targetCents:10001, reason }));
  assert.throws(() => resolutionValues(count, { targetCents:9900 }));
  assert.throws(() => resolutionValues({ counted_total_cents:0, eurocontrol_total_cents:null }, { actualCents:0, physicalCountConfirmed:true, reason }));
});

test('Abschluss bleibt mit Begründung möglich bei fehlendem Soll, fehlender Basis oder Differenz', () => {
  const count = { mode:'full_count', counted_total_cents:9900, eurocontrolTotalCents:10000, differenceCents:-100 };
  const explanation = { missingChecks:[], reason:'Differenz bleibt zur Klärung offen.' };
  assert.throws(() => normalizeCloseException([], null, count, 10000));
  assert.equal(normalizeCloseException([], explanation, count, 10000).safeDifferenceCents, -100);
  const matches = { ...count, counted_total_cents:10000, differenceCents:0 };
  assert.equal(normalizeCloseException([], null, matches, 10000), null);
  assert.throws(() => normalizeCloseException([], null, matches, 10000, true));
  assert.equal(normalizeCloseException([], explanation, matches, 10000, true).openSafeDifference, true);
  assert.throws(() => normalizeCloseException([], { ...explanation, reason:'' }, matches, 10200));
  assert.equal(normalizeCloseException([], explanation, matches, null).projectedDifference, true);
  assert.equal(normalizeCloseException([], explanation, { ...count, eurocontrolTotalCents:null, differenceCents:null }, 10000).missingEurocontrolTarget, true);
});
