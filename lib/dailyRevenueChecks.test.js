const assert = require('node:assert/strict');
const { readFile } = require('node:fs/promises');
const path = require('node:path');
const test = require('node:test');
const { PGlite } = require('@electric-sql/pglite');
const {
  mayReviewDailyRevenue, assertPlausibleDailyRevenue, loadDailyRevenueCases,
  lockDailyRevenueCase, saveDailyRevenueCorrection,
} = require('./dailyRevenueChecks');

test('Umsatzkorrekturen sind auf die beiden konfigurierten Konten begrenzt', () => {
  const env = { CARD_PAYMENTS_BETA_PETER_ID:'1', CARD_PAYMENTS_BETA_MIRKO_ID:'2', CARD_PAYMENTS_BETA_ALEX_ID:'3' };
  assert.equal(mayReviewDailyRevenue({ id:1, role:'Geschäftsführer' }, env), true);
  assert.equal(mayReviewDailyRevenue({ id:2, role:'Manager-1' }, env), true);
  assert.equal(mayReviewDailyRevenue({ id:3, role:'Admin' }, env), false);
  assert.equal(mayReviewDailyRevenue({ id:1, role:'Filiale' }, env), false);
  assert.throws(() => assertPlausibleDailyRevenue({ dailyRevenueCents:60000, customerCount:20, averageReceiptCents:2500 }),
    error => error.statusCode === 422);
});

test('ein historischer Vreden-Abschluss erhält eine verbindliche, protokollierte Korrektur', async t => {
  const db = new PGlite();
  t.after(() => db.close());
  await db.exec(`
    CREATE SCHEMA core;
    CREATE SCHEMA controlling;
    CREATE TABLE public.users (id integer PRIMARY KEY);
    CREATE TABLE public.filialen (id integer PRIMARY KEY, name text NOT NULL);
    CREATE TABLE core.cash_business_days (id bigint PRIMARY KEY, branch_id int REFERENCES public.filialen,
      business_date date NOT NULL, status text NOT NULL, final_report jsonb);
    CREATE TABLE controlling.final_sales_corrections (business_day_id bigint PRIMARY KEY REFERENCES core.cash_business_days,
      revenue_cents bigint NOT NULL, customer_count bigint NOT NULL, average_receipt_cents bigint NOT NULL,
      reason text NOT NULL, recorded_by name NOT NULL DEFAULT current_user, recorded_at timestamptz NOT NULL DEFAULT now());
    CREATE TABLE controlling.canonical_daily_metric_values (branch_id integer, business_date date,
      metric_code text, qlik_numeric_value numeric);
    INSERT INTO public.users VALUES (2);
    INSERT INTO public.filialen VALUES (1,'Vreden');
    INSERT INTO core.cash_business_days VALUES (50,1,'2000-01-03','finalized',
      '{"dailyMetrics":{"dailyRevenueCents":50000,"customerCount":20,"averageReceiptCents":2500,"eurocontrolBankCents":500}}');
  `);
  const migration = path.resolve(__dirname, '../migrations/073_final_sales_correction_audit.sql');
  await db.exec(await readFile(migration, 'utf8'));
  assert.deepEqual(await loadDailyRevenueCases(db, '2026-12-15'), []);
  await db.exec("INSERT INTO controlling.canonical_daily_metric_values VALUES (1,'2000-01-03','GESAMTUMSATZ_QLIK',49999)");
  const [before] = await loadDailyRevenueCases(db, '2026-12-15');
  assert.equal(before.businessDate, '2000-01-03');
  assert.equal(before.qlikRevenueCents, 49999);
  const corrected = { ...before.values, dailyRevenueCents:49999 };
  await db.exec('BEGIN');
  const locked = await lockDailyRevenueCase(db, before.id);
  assert.equal(locked.revision, before.revision);
  assert.equal(await saveDailyRevenueCorrection(db, locked, corrected, 'Centbetrag geprüft', 2), null);
  await db.exec('COMMIT');
  assert.deepEqual(await loadDailyRevenueCases(db, '2026-12-15'), []);
  const { rows:[audit] } = await db.query('SELECT actor_user_id,previous_values,corrected_values FROM controlling.final_sales_correction_audit');
  assert.deepEqual(audit, { actor_user_id:2, previous_values:before.values, corrected_values:corrected });
  const { rows:[saved] } = await db.query(`SELECT c.revenue_cents,d.final_report FROM controlling.final_sales_corrections c
    JOIN core.cash_business_days d ON d.id=c.business_day_id WHERE c.business_day_id=50`);
  assert.equal(Number(saved.revenue_cents), 49999);
  assert.deepEqual(saved.final_report.dailyMetrics, { ...before.values, eurocontrolBankCents:500 });
  await assert.rejects(db.exec('DELETE FROM controlling.final_sales_correction_audit'), /unveränderbar/);
});
