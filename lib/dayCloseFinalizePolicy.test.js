const test = require('node:test');
const assert = require('node:assert/strict');
const { matchesCompletedFinalization, normalizeBabReconciliation, missingSafeChecks, normalizeCloseException } = require('./dayCloseFinalizePolicy');

test('normalisiert einen bestätigten BaB-Abgleich', () => {
  assert.deepEqual(normalizeBabReconciliation({ status:'confirmed', displayedTotalCents:12500 }, 12500), {
    status:'confirmed', displayedTotalCents:12500, eurocontrolTotalCents:12500, differenceCents:0, note:null,
  });
});

test('verlangt bei einer BaB-Abweichung Wert und Begründung', () => {
  assert.deepEqual(normalizeBabReconciliation({ status:'difference', displayedTotalCents:12500, eurocontrolTotalCents:12000, note:'500 Cent fehlen' }, 12500), {
    status:'difference', displayedTotalCents:12500, eurocontrolTotalCents:12000, differenceCents:-500, note:'500 Cent fehlen',
  });
  assert.throws(() => normalizeBabReconciliation({ status:'difference', displayedTotalCents:12500, eurocontrolTotalCents:12000, note:'' }, 12500));
});

test('erkennt eine identische wiederholte V2-Finalisierung', () => {
  assert.equal(matchesCompletedFinalization({ workflowVersion:'v2', finalSafeCount:{ id:91 } }, { safeCountId:91 }), true);
  assert.equal(matchesCompletedFinalization({ workflowVersion:'v2', finalSafeCount:{ id:91 } }, { safeCountId:92 }), false);
});

test('prüft auf Morgenzählung und nachfolgende Übergabe', () => {
  const morning = { count_type:'morning', completed_at:'2026-11-29T08:00:00Z' };
  const handover = { count_type:'handover', completed_at:'2026-11-29T12:00:00Z' };
  assert.deepEqual(missingSafeChecks([morning, handover]), []);
  assert.deepEqual(missingSafeChecks([morning, { ...handover, completed_at:'2026-11-29T07:00:00Z' }]), ['handover']);
  assert.deepEqual(missingSafeChecks([]), ['morning','handover']);
});

test('verlangt die offene Kontrolle, Begründung und volle Abendzählung für die Ausnahme', () => {
  const exception = { missingChecks:['handover'], reason:'  Krankheitsausfall  ' };
  const count = { mode:'full_count', eurocontrolTotalCents:0 };
  assert.deepEqual(normalizeCloseException(['handover'], exception, count), {
    missingChecks:['handover'], reason:'Krankheitsausfall',
  });
  assert.throws(() => normalizeCloseException(['morning'], exception, count));
  assert.throws(() => normalizeCloseException(['handover'], exception, { ...count, eurocontrolTotalCents:null }));
});
