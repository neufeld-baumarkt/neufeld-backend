const { createHash } = require('node:crypto');

function problem(message, statusCode = 400) {
  return Object.assign(new Error(message), { statusCode });
}

function lockDayCloseInputs(client, branchId) {
  return client.query('SELECT pg_advisory_xact_lock($1,$2)', [branchId, 424242]);
}

function dayCloseRevision(inputs) {
  return createHash('sha256').update(JSON.stringify(inputs)).digest('hex');
}

function dayCloseChanged() {
  return Object.assign(problem('Die Abrechnungsdaten haben sich geändert. Bitte öffnet den Tagesabschluss neu und prüft die Werte.', 409), {
    code: 'DAY_CLOSE_CHANGED',
  });
}

function assertDayCloseRevision(context, revision) {
  if (typeof revision !== 'string' || context.dayRevision !== revision) throw dayCloseChanged();
}

async function verifyDayCloseDraft(client, { branchId, businessDate, userId, revision, context, metrics }) {
  const { rows: [draft] } = await client.query(`SELECT revision,updated_by_user_id,state FROM controlling.cash_workflow_drafts
    WHERE filiale_id=$1 AND business_date=$2 AND workflow_type='day_close' AND draft_key='active' AND status='active'
    FOR SHARE`, [branchId, businessDate]);
  if (!draft || !Number.isSafeInteger(revision) || Number(draft.revision) !== revision
      || Number(draft.updated_by_user_id) !== Number(userId) || draft.state?.dayRevision !== context.dayRevision
      || Object.entries(metrics).some(([field, value]) => draft.state?.reportData?.[field] !== value)) {
    throw dayCloseChanged();
  }
}

function nonNegativeCents(value, label) {
  const cents = Number(value);
  if (!Number.isSafeInteger(cents) || cents < 0) throw problem(`${label} ist ungültig.`);
  return cents;
}

function normalizeBabReconciliation(input, expectedTotalCents) {
  const expected = nonNegativeCents(expectedTotalCents, 'Die aufgelaufene Gesamtsumme BaB');
  if (!input || typeof input !== 'object' || Array.isArray(input)) {
    throw problem('Der BaB-Kontrollabgleich fehlt.', 409);
  }
  const displayed = nonNegativeCents(input.displayedTotalCents, 'Die angezeigte Gesamtsumme BaB');
  if (displayed !== expected) throw problem('Die angezeigte Gesamtsumme BaB ist nicht mehr aktuell.', 409);
  const status = String(input.status || '');
  if (status === 'confirmed') {
    return { status, displayedTotalCents: expected, eurocontrolTotalCents: expected, differenceCents: 0, note: null };
  }
  if (status !== 'difference') throw problem('Der BaB-Kontrollabgleich ist ungültig.');
  const eurocontrolTotalCents = nonNegativeCents(input.eurocontrolTotalCents, 'Der BaB-Wert aus EuroControl');
  if (eurocontrolTotalCents === expected) throw problem('Bei identischen BaB-Werten bitte „Jo, passt!“ verwenden.');
  const note = String(input.note || '').trim();
  if (note.length < 3 || note.length > 500) throw problem('Bitte die BaB-Abweichung kurz beschreiben.');
  return {
    status,
    displayedTotalCents: expected,
    eurocontrolTotalCents,
    differenceCents: eurocontrolTotalCents - expected,
    note,
  };
}

function matchesCompletedFinalization(report, input = {}) {
  return report?.workflowVersion === 'v2'
    && Boolean(report?.finalSafeCount?.id)
    && String(report.finalSafeCount.id) === String(input.safeCountId || '');
}

function missingSafeChecks(counts) {
  const morning = counts.find((count) => count.count_type === 'morning');
  const handover = counts.find((count) => count.count_type === 'handover');
  const missing = [];
  if (!morning) missing.push('morning');
  if (!handover || (morning && new Date(handover.completed_at) < new Date(morning.completed_at))) missing.push('handover');
  return missing;
}

function normalizeCloseException(missingChecks, input, safeCount, expectedSafe = undefined, openSafeDifference = false) {
  const difference = Number(safeCount.differenceCents ?? 0);
  const missingEurocontrolTarget = safeCount.eurocontrolTotalCents == null && expectedSafe !== undefined;
  const projectedDifference = expectedSafe !== undefined && (expectedSafe === null
    || (!missingEurocontrolTarget && expectedSafe !== Number(safeCount.eurocontrolTotalCents)));
  if (!missingChecks.length && !difference && !projectedDifference && !missingEurocontrolTarget && !openSafeDifference && input == null) return null;
  const reason = typeof input?.reason === 'string' ? input.reason.trim() : '';
  if (!Array.isArray(input?.missingChecks) || missingChecks.join(',') !== input.missingChecks.join(',')) {
    throw problem('Die Tresorkontrollen haben sich geändert. Bitte prüft den Abschluss erneut.', 409);
  }
  if (reason.length < 3 || reason.length > 500) {
    throw problem('Bitte gebt für den Ausnahmeabschluss einen Grund ein.', 409);
  }
  if (safeCount.mode !== 'full_count' || (safeCount.eurocontrolTotalCents == null && !missingEurocontrolTarget)) {
    throw problem('Für den Ausnahmeabschluss sind eine vollständige Abendzählung und der EuroControl-Bestand erforderlich.', 409);
  }
  if (difference || projectedDifference || missingEurocontrolTarget || openSafeDifference) {
    return { missingChecks, reason, safeDifferenceCents: difference, projectedDifference, missingEurocontrolTarget, openSafeDifference, expectedSafeCents:expectedSafe ?? null };
  }
  return missingChecks.length ? { missingChecks, reason } : null;
}

module.exports = {
  assertDayCloseRevision, dayCloseChanged, dayCloseRevision, lockDayCloseInputs, matchesCompletedFinalization,
  normalizeBabReconciliation, missingSafeChecks, normalizeCloseException, verifyDayCloseDraft,
};
