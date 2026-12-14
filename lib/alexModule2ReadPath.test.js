const test = require('node:test');
const assert = require('node:assert/strict');
const { readFile } = require('node:fs/promises');
const path = require('node:path');

test('Alex Modul 2 synchronisiert beim Import und nicht in GET-Lesepfaden', async () => {
  const routeSource = await readFile(path.join(__dirname, '..', 'routes', 'controlling.js'), 'utf8');
  const importSource = await readFile(path.join(__dirname, 'qlikImport.js'), 'utf8');
  const migrationSource = await readFile(path.join(__dirname, '..', 'migrations', '038_alex_module_2_read_model_indexes.sql'), 'utf8');
  const classicStart = routeSource.indexOf("router.get('/ec-cash/month'");
  const classicEnd = routeSource.indexOf("router.get('/payment-days'", classicStart);
  const overviewStart = routeSource.indexOf("router.get('/v2/overview'");
  const overviewEnd = routeSource.indexOf("router.patch('/v2/reviews'", overviewStart);

  assert.doesNotMatch(routeSource.slice(classicStart, classicEnd), /synchronizeQlikPaymentDays/);
  assert.doesNotMatch(routeSource.slice(overviewStart, overviewEnd), /synchronizeQlikPaymentDays/);
  assert.match(importSource, /synchronizeAlexModule2/);
  assert.match(migrationSource, /idx_payment_days_module2_month_read/);
  assert.match(migrationSource, /idx_payment_transfers_module2_month_read/);
});

test('Klassik und V2 liefern nur Geschäftstage mit positivem Umsatz', async () => {
  const routeSource = await readFile(path.join(__dirname, '..', 'routes', 'controlling.js'), 'utf8');
  const migrationSource = await readFile(path.join(__dirname, '..', 'migrations', '041_alex2_positive_sales_read_model.sql'), 'utf8');
  const classicStart = routeSource.indexOf('function buildEcCashMonthResponse');
  const classicEnd = routeSource.indexOf("router.get('/ec-cash/month'");
  const overviewStart = routeSource.indexOf("router.get('/v2/overview'");
  const overviewEnd = routeSource.indexOf("router.patch('/v2/reviews'", overviewStart);

  assert.match(routeSource.slice(classicStart, classicEnd), /block\.tage\.filter\(classicDayHasPositiveRevenue\)/);
  assert.match(routeSource.slice(overviewStart, overviewEnd), /positive_day\.qlik_amount_cents>0/);
  assert.match(routeSource.slice(overviewStart, overviewEnd), /filterPositiveRevenueItems/);
  assert.match(migrationSource, /WHERE qlik_amount_cents > 0/);
});

test('gelöschte Sammelüberweisungen sind in Klassik, V2, Export und Match-Aktionen ausgeschlossen', async () => {
  const routeSource = await readFile(path.join(__dirname, '..', 'routes', 'controlling.js'), 'utf8');
  const classicStart = routeSource.indexOf("router.get('/ec-cash/month'");
  const classicEnd = routeSource.indexOf("router.get('/payment-days'", classicStart);
  const transfersStart = routeSource.indexOf('async function loadMonthlyTransfers');
  const exportStart = routeSource.indexOf("router.get('/v2/transfer-report/:format'");
  const exportEnd = routeSource.indexOf("router.post('/v2/transfers'", exportStart);
  const transfersEnd = routeSource.indexOf("router.get('/v2/mappings'", transfersStart);
  const autoMatchStart = routeSource.indexOf('async function createAutomaticMatchSuggestion');
  const autoMatchEnd = routeSource.indexOf("router.put('/transfers/classic'", autoMatchStart);

  assert.match(routeSource.slice(classicStart, classicEnd), /ptf\.deleted_at IS NULL/);
  assert.equal((routeSource.slice(transfersStart, transfersEnd).match(/deleted_at IS NULL/g) || []).length, 5);
  assert.match(routeSource.slice(transfersStart, transfersEnd), /period_item\.match_id = m\.id\s+AND period_day\.datum >= make_date/);
  assert.match(routeSource.slice(exportStart, exportEnd), /loadMonthlyTransfers\(year, month, \{ includeSalesMonth: true \}\)/);
  assert.match(routeSource.slice(autoMatchStart, autoMatchEnd), /t\.deleted_at IS NULL/);
});
