const test = require('node:test');
const assert = require('node:assert/strict');

const { ALLOWED_CORS_HEADERS, CASH_BRANCH_HEADER, CASH_BUSINESS_DATE_HEADER } = require('./corsPolicy');

test('erlaubt die temporäre Filialzuordnung im Browser-Preflight', () => {
  assert.equal(CASH_BRANCH_HEADER, 'x-cash-branch');
  assert.ok(ALLOWED_CORS_HEADERS.includes(CASH_BRANCH_HEADER));
});

test('erlaubt das ausgewählte Geschäftsdatum im Browser-Preflight', () => {
  assert.equal(CASH_BUSINESS_DATE_HEADER, 'x-cash-business-date');
  assert.ok(ALLOWED_CORS_HEADERS.includes(CASH_BUSINESS_DATE_HEADER));
});

test('Abnahme nur für die exakte Adresse bis einschließlich 31.01.2027 in Berlin', () => {
  const { isAcceptanceOrigin } = require('./corsPolicy');
  const origin = 'https://neufeld-4-abnahme.netlify.app';
  const end = Date.parse('2027-01-31T23:00:00Z');
  assert.equal(isAcceptanceOrigin(origin, end - 1), true);
  assert.equal(isAcceptanceOrigin(origin, end), false);
  assert.equal(isAcceptanceOrigin(origin, end + 1), false);
  for (const other of [origin + '.invalid', origin + '/', origin.replace('https:', 'http:'),
    'https://preview--neufeld-4-abnahme.netlify.app', 'https://app.neufeldbaumarkt.de', null]) {
    assert.equal(isAcceptanceOrigin(other, end - 1), false);
  }
});
