const { createHash } = require('node:crypto');
const { dailyAverageReceiptCents } = require('./dashboardSales');

const MAX_SALES_VALUE = 9999999999;
const CHECK_VALUES_MESSAGE = 'Bitte prüft Tagesumsatz, Kundenanzahl und Ø-Bon.';

function mayReviewDailyRevenue(user, env = process.env) {
  if (!['Admin', 'Supervisor', 'Manager-1', 'Geschäftsführer'].includes(user?.role)) return false;
  return [env.CARD_PAYMENTS_BETA_PETER_ID, env.CARD_PAYMENTS_BETA_MIRKO_ID]
    .some(id => /^[1-9]\d*$/.test(id || '') && id === String(user.id));
}

function assessDailyRevenue({ dailyRevenueCents, customerCount, averageReceiptCents }) {
  const valid = [dailyRevenueCents, customerCount, averageReceiptCents]
    .every(value => Number.isSafeInteger(value) && value >= 0 && value <= MAX_SALES_VALUE);
  const expected = valid ? dailyAverageReceiptCents(dailyRevenueCents, customerCount, null) ?? 0 : null;
  return { valid, expected, plausible: valid && expected === averageReceiptCents
    && (customerCount > 0 || dailyRevenueCents === 0) };
}

function assertPlausibleDailyRevenue(values) {
  const { valid, plausible } = assessDailyRevenue(values);
  if (!plausible) throw Object.assign(new Error(CHECK_VALUES_MESSAGE), { statusCode: valid ? 422 : 400 });
}

const qlikRevenueFilter = `q.metric_code='GESAMTUMSATZ_QLIK'
  AND q.qlik_numeric_value BETWEEN 0 AND ${MAX_SALES_VALUE}
  AND q.qlik_numeric_value=trunc(q.qlik_numeric_value)`;

const appAmount = (key, correctedColumn) => `COALESCE(c.${correctedColumn},
  CASE WHEN d.final_report #>> '{dailyMetrics,${key}}' ~ '^[0-9]{1,10}$'
    THEN (d.final_report #>> '{dailyMetrics,${key}}')::bigint END)`;

const valuesSql = `
  SELECT d.id::text AS id, f.name AS branch, TO_CHAR(d.business_date,'YYYY-MM-DD') AS business_date,
    ${appAmount('dailyRevenueCents', 'revenue_cents')} AS daily_revenue_cents,
    ${appAmount('customerCount', 'customer_count')} AS customer_count,
    ${appAmount('averageReceiptCents', 'average_receipt_cents')} AS average_receipt_cents,
    c.recorded_at, q.qlik_numeric_value::bigint AS qlik_revenue_cents
  FROM core.cash_business_days d
  JOIN public.filialen f ON f.id=d.branch_id
  LEFT JOIN controlling.final_sales_corrections c ON c.business_day_id=d.id
  LEFT JOIN controlling.canonical_daily_metric_values q
    ON q.branch_id=d.branch_id AND q.business_date=d.business_date AND ${qlikRevenueFilter}
  WHERE d.status='finalized'`;

function dailyRevenueCase(row) {
  if ([row.daily_revenue_cents, row.customer_count, row.average_receipt_cents].some(value => value == null)) return null;
  const values = {
    dailyRevenueCents: Number(row.daily_revenue_cents),
    customerCount: Number(row.customer_count),
    averageReceiptCents: Number(row.average_receipt_cents),
  };
  const qlikRevenueCents = row.qlik_revenue_cents == null ? null : Number(row.qlik_revenue_cents);
  const { plausible, expected } = assessDailyRevenue(values);
  if (plausible && (qlikRevenueCents === null || values.dailyRevenueCents === qlikRevenueCents)) return null;
  const revision = createHash('sha256').update(JSON.stringify([
    row.id, values, row.recorded_at, qlikRevenueCents,
  ])).digest('hex');
  return { id: row.id, branch: row.branch, businessDate: row.business_date, values, qlikRevenueCents,
    expectedAverageReceiptCents: plausible ? null : expected, revision };
}

async function loadDailyRevenueCases(db, throughDate) {
  const { rows } = await db.query(`SELECT * FROM (${valuesSql} AND d.business_date <= $1::date) v
    WHERE daily_revenue_cents IS NOT NULL AND customer_count IS NOT NULL AND average_receipt_cents IS NOT NULL
      AND (daily_revenue_cents<>qlik_revenue_cents
        OR average_receipt_cents<>COALESCE(ROUND(daily_revenue_cents::numeric/NULLIF(customer_count,0)),0)
        OR (customer_count=0 AND daily_revenue_cents<>0))
    ORDER BY business_date DESC,branch,id`, [throughDate]);
  return rows.map(dailyRevenueCase).filter(Boolean);
}

async function loadDailyRevenueCase(db, id) {
  const { rows } = await db.query(`${valuesSql} AND d.id=$1`, [id]);
  return rows[0] ? dailyRevenueCase(rows[0]) : null;
}

async function lockDailyRevenueCase(db, id) {
  const locked = await db.query(`SELECT id FROM core.cash_business_days WHERE id=$1 AND status='finalized' FOR UPDATE`, [id]);
  return locked.rowCount ? loadDailyRevenueCase(db, id) : null;
}

async function saveDailyRevenueCorrection(db, current, values, reason, userId) {
  const { id, qlikRevenueCents } = current;
  await db.query(`INSERT INTO controlling.final_sales_corrections
      (business_day_id,revenue_cents,customer_count,average_receipt_cents,reason,recorded_at)
    VALUES ($1,$2,$3,$4,$5,clock_timestamp())
    ON CONFLICT (business_day_id) DO UPDATE SET revenue_cents=EXCLUDED.revenue_cents,
      customer_count=EXCLUDED.customer_count,average_receipt_cents=EXCLUDED.average_receipt_cents,
      reason=EXCLUDED.reason,recorded_by=current_user,recorded_at=EXCLUDED.recorded_at`,
  [id, values.dailyRevenueCents, values.customerCount, values.averageReceiptCents, reason]);
  await db.query(`INSERT INTO controlling.final_sales_correction_audit
    (business_day_id,actor_user_id,previous_values,corrected_values,qlik_revenue_cents,reason)
    VALUES ($1,$2,$3::jsonb,$4::jsonb,$5,$6)`,
  [id, userId, JSON.stringify(current.values), JSON.stringify(values), qlikRevenueCents, reason]);
  return loadDailyRevenueCase(db, id);
}

module.exports = {
  CHECK_VALUES_MESSAGE, mayReviewDailyRevenue, assessDailyRevenue, assertPlausibleDailyRevenue,
  loadDailyRevenueCases, lockDailyRevenueCase, saveDailyRevenueCorrection,
};
