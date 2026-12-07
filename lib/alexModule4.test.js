const assert = require('node:assert/strict');
const test = require('node:test');
const { buildHoreYear } = require('./alexModule4');

const branches = ['Telgte', 'Ahaus', 'Vreden', 'Münster'];
const row = (filiale, business_date, qlik_cents, branch_cents) => ({ filiale, business_date, qlik_cents, branch_cents });
const fourMarkets = (date, qlik, branch = qlik) => branches.map((name) => row(name, date, qlik, branch));
const yearInput = { year: 2026, today: '2026-03-10', branches };

function januarySales(year, closedDays, values) {
  return Array.from({ length: 31 }, (_, index) => index + 1)
    .filter((day) => !closedDays.includes(day))
    .flatMap((day) => fourMarkets(`${year}-01-${String(day).padStart(2, '0')}`, ...values(day)));
}

test('HoRe sums the four market plans and verified actuals, including explicit zero', () => {
  const plans = branches.map((filiale, index) => ({ filiale, month_start: '2026-01-01', plan_cents: String(index * 100) }));
  const result = buildHoreYear({
    ...yearInput, plans,
    dailyRevenue: [
      ...januarySales(2025, [1, 5, 12, 19, 26], (day) => [day === 2 ? '100' : '0', null]),
      ...januarySales(2026, [1, 4, 11, 18, 25], (day) => [day === 2 ? '200' : '0']),
      ...fourMarkets('2026-03-02', '110'),
    ],
  });
  const january = result.months[0];
  assert.equal(january.total.planCents, 600);
  assert.equal(january.total.actualCents, 800);
  assert.equal(january.total.priorRate, 1);
  assert.equal(january.total.differenceCents, 200);
  assert.equal(january.total.verified, true);
  assert.equal(january.markets[0].expectedDays, 26);
  assert.equal(january.markets[0].planCents, 0);
  assert.equal(january.markets[0].differenceRate, null);
  assert.equal(result.months[1].total.actualCents, null);
  assert.equal(result.months[1].total.verified, false);
  assert.equal(result.months[2].total.actualCents, 440);
  assert.equal(result.months[2].total.differenceCents, null);
  assert.equal(result.months[2].markets[0].expectedDays, 8);
  assert.equal(result.months[2].total.verified, false);
  assert.equal(result.summary.actualCents, 800);
  assert.equal(result.summary.reportedMonths, 1);
  assert.equal(result.summary.yearPlanCents, null);
});

test('opposing daily differences never cancel verification and missing sources remain open', () => {
  const result = buildHoreYear({
    ...yearInput, plans: [],
    dailyRevenue: [
      row('Telgte', '2026-01-02', '100', 110),
      row('Telgte', '2026-01-03', '100', 90),
      row('Ahaus', '2026-01-03', '0', null),
      row('Ahaus', '2026-01-05', '100', 100),
      row('Vreden', '2026-01-03', null, 0),
    ],
  });
  const { markets, total } = result.months[0];
  assert.equal(markets[0].actualCents, 200);
  assert.equal(markets[0].verified, false);
  assert.deepEqual(markets[0].exceptions.filter((day) => day.status === 'DEVIATION').map((day) => day.differenceCents), [10, -10]);
  assert.equal(markets[1].exceptions[1].status, 'MISSING_APP_VALUE');
  assert.equal(markets[2].exceptions[1].status, 'MISSING_QLIK');
  assert.equal(total.verified, false);
  assert.equal(total.actualCents, null);
  assert.equal(total.differingDays, 2);
  assert.equal(result.summary.actualCents, null);
});

test('a missing selling day blocks verification and an incomplete prior month cannot be compared', () => {
  const complete = januarySales(2026, [1, 4, 11, 18, 25], () => ['100']);
  const plans = branches.map((filiale) => ({ filiale, month_start: '2026-01-01', plan_cents: '2400' }));
  const partial = buildHoreYear({
    ...yearInput, plans, dailyRevenue: complete.filter((entry) => entry.business_date !== '2026-01-02'),
  }).months[0];
  assert.equal(partial.markets[0].reportedDays, 25);
  assert.equal(partial.markets[0].expectedDays, 26);
  assert.deepEqual(partial.markets[0].exceptions.map(({ date, status }) => [date, status]), [['2026-01-02', 'MISSING_QLIK']]);
  assert.equal(partial.total.verified, false);
  assert.equal(partial.total.differenceCents, null);

  const compared = buildHoreYear({
    ...yearInput, plans, dailyRevenue: [...complete, ...fourMarkets('2025-01-02', '100', null)],
  }).months[0];
  assert.equal(compared.total.verified, true);
  assert.equal(compared.total.differenceCents, 800);
  assert.equal(compared.total.priorCents, null);
  assert.equal(compared.total.priorRate, null);
});

test('historical Qlik-only markets stay visible without becoming verified', () => {
  const allHistorical = januarySales(2026, [1, 4, 11, 18, 25], () => ['100', null]);
  const first = buildHoreYear({ ...yearInput, plans: [], dailyRevenue: allHistorical });
  assert.equal(first.months[0].total.onlyQlik, true);
  assert.equal(first.months[0].total.actualCents, 10400);
  assert.equal(first.months[0].total.verified, false);
  assert.equal(first.summary.actualCents, null);
  assert.deepEqual(first.months[0].markets[0].exceptions, []);

  const missingRevenue = allHistorical.map((entry) => entry.filiale === 'Telgte' && entry.business_date === '2026-01-02'
    ? { ...entry, has_app_closing: true } : entry);
  const withClosing = buildHoreYear({ ...yearInput, plans: [], dailyRevenue: missingRevenue }).months[0];
  assert.equal(withClosing.markets[0].onlyQlik, false);
  assert.equal(withClosing.markets[0].verified, false);
  assert.equal(withClosing.markets[0].exceptions[0].status, 'MISSING_APP_VALUE');
  assert.equal(withClosing.markets[0].exceptions[0].hasAppClosing, true);

  const partial = buildHoreYear({
    ...yearInput, plans: [], dailyRevenue: [
      ...allHistorical.filter((entry) => entry.business_date !== '2026-01-02'),
      row('Telgte', '2026-01-03', '100', 100),
      ...fourMarkets('2026-03-02', '110', null),
    ],
  });
  assert.equal(partial.months[0].total.onlyQlik, false);
  assert.equal(partial.months[0].total.qlikOnlyMarkets, 3);
  assert.equal(partial.months[0].markets[1].actualCents, 2500);
  assert.deepEqual(partial.months[0].markets[1].exceptions.map(({ date }) => date), ['2026-01-02']);
  assert.equal(partial.months[2].total.qlikOnlyMarkets, 0);
});

test('only 2026 uses complete Qlik for the plan comparison of an ended month', () => {
  const planFor = (year) => branches.map((filiale) => ({ filiale, month_start: `${year}-01-01`, plan_cents: '2000' }));
  const qlik2026 = januarySales(2026, [1, 4, 11, 18, 25], () => ['100', null]);
  const qlik2025 = januarySales(2025, [1, 5, 12, 19, 26], () => ['90', null]);
  const input = { ...yearInput, plans: planFor(2026), dailyRevenue: [...qlik2025, ...qlik2026] };
  const result = buildHoreYear(input);
  const january = result.months[0];
  assert.equal(result.qlikPlanException, true);
  assert.equal(january.markets[0].differenceCents, 600);
  assert.equal(january.markets[0].differenceRate, 0.3);
  assert.equal(january.total.differenceCents, 2400);
  assert.equal(january.total.differenceRate, 0.3);
  assert.equal(january.total.onlyQlik, true);
  assert.equal(january.total.verified, false);
  assert.equal(january.total.priorRate, null);
  assert.equal(result.summary.differenceCents, 2400);
  assert.equal(result.summary.comparedMonths, 1);
  assert.equal(result.summary.actualCents, null);
  assert.equal(result.marketSummaries.Telgte.differenceCents, 600);

  const mixed = buildHoreYear({
    ...input, dailyRevenue: [...input.dailyRevenue, row('Telgte', '2026-01-02', '100', 110)],
  }).months[0];
  assert.equal(mixed.markets[0].onlyQlik, false);
  assert.equal(mixed.markets[0].differingDays, 1);
  assert.equal(mixed.total.verified, false);
  assert.equal(mixed.total.differenceCents, 2400);

  const incomplete = buildHoreYear({
    ...input, dailyRevenue: input.dailyRevenue.filter((entry) => entry.filiale !== 'Ahaus' || entry.business_date !== '2026-01-02'),
  }).months[0];
  assert.equal(incomplete.markets[0].differenceCents, 600);
  assert.equal(incomplete.markets[1].differenceCents, null);
  assert.equal(incomplete.total.differenceCents, null);

  const noPlan = buildHoreYear({ ...input, plans: input.plans.slice(1) }).months[0];
  assert.equal(noPlan.markets[0].differenceCents, null);
  assert.equal(noPlan.total.differenceCents, null);
  assert.equal(buildHoreYear({ ...input, today: '2026-01-31' }).months[0].total.differenceCents, null);

  const after = buildHoreYear({
    ...input, year: 2027, today: '2027-02-01', plans: planFor(2027),
    dailyRevenue: januarySales(2027, [1, 3, 10, 17, 24, 31], () => ['100', null]),
  });
  assert.equal(after.qlikPlanException, false);
  assert.equal(after.months[0].total.covered, true);
  assert.equal(after.months[0].total.differenceCents, null);
});

test('closed NRW holidays and Sundays are excluded, but a holiday with turnover must be reconciled', () => {
  const april = buildHoreYear({
    ...yearInput, today: '2026-05-01', plans: [], dailyRevenue: [
      ...fourMarkets('2026-04-03', '0', null),
      row('Telgte', '2026-04-06', '200', null),
      row('Ahaus', '2026-04-06', null, 200),
      ...fourMarkets('2026-04-05', '100'),
      ...fourMarkets('2026-04-07', '100'),
    ],
  }).months[3].markets;
  assert.deepEqual(april.map(({ expectedDays }) => expectedDays), [25, 25, 24, 24]);
  assert.deepEqual(april.map(({ actualCents }) => actualCents), [300, 100, 100, 100]);
  assert.equal(april[0].exceptions.find(({ date }) => date === '2026-04-06').status, 'MISSING_APP_VALUE');
  assert.equal(april[1].exceptions.find(({ date }) => date === '2026-04-06').status, 'MISSING_QLIK');
  assert.ok(april.every(({ exceptions }) => !exceptions.some(({ date }) => ['2026-04-03', '2026-04-05'].includes(date))));
});
