const test = require('node:test');
const assert = require('node:assert/strict');
const { getIsoWeeksInYear } = require('./isoCalendar');

test('ISO-Jahre besitzen je nach Jahresbeginn 52 oder 53 Wochen', () => {
  assert.equal(getIsoWeeksInYear(2020), 53);
  assert.equal(getIsoWeeksInYear(2026), 53);
  assert.equal(getIsoWeeksInYear(2027), 52);
  assert.equal(getIsoWeeksInYear(2028), 52);
});
