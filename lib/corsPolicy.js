const CASH_BRANCH_HEADER = 'x-cash-branch';
const CASH_BUSINESS_DATE_HEADER = 'x-cash-business-date';

const ALLOWED_CORS_HEADERS = Object.freeze([
  'Content-Type',
  'Authorization',
  'x-filiale',
  'x-file-name',
  CASH_BRANCH_HEADER,
  CASH_BUSINESS_DATE_HEADER,
]);

const ACCEPTANCE_ORIGIN = 'https://neufeld-4-abnahme.netlify.app';
const ACCEPTANCE_END = Date.parse('2027-02-01T00:00:00+01:00');

function isAcceptanceOrigin(origin, now = Date.now()) {
  return origin === ACCEPTANCE_ORIGIN && now < ACCEPTANCE_END;
}

module.exports = { isAcceptanceOrigin, ALLOWED_CORS_HEADERS, CASH_BRANCH_HEADER, CASH_BUSINESS_DATE_HEADER };
