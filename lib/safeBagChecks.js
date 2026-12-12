const depositSafeOpened = (day) => `COALESCE(${day}.final_report->'depositSafeOpened',
  CASE WHEN EXISTS (SELECT 1 FROM core.cash_safe_bag_count_followups followup
    WHERE followup.business_day_id=${day}.id) THEN 'false'::jsonb END)`;

const pendingSafeBagControl = `day.status='finalized'
  AND (day.final_report->'babReport'->>'bookedCents') IS DISTINCT FROM '0'
  AND ${depositSafeOpened('day')}='false'::jsonb
  AND release.business_day_id IS NULL`;

const safeBagReleaseJoin = `LEFT JOIN core.cash_bank_releases release ON release.business_day_id=day.id`;

const receiptExpectedCents = `COALESCE(
  CASE WHEN ${depositSafeOpened('day')}='false'::jsonb
      OR day.final_report ? 'safeBagControl'
    THEN (day.final_report->'babReport'->>'bookedCents')::bigint END,
  (day.final_report->'totals'->>'bankPayoutCents')::bigint,0)`;

async function pendingSafeBagDays(client, branchId) {
  const { rows } = await client.query(`SELECT day.id::text AS id,TO_CHAR(day.business_date,'YYYY-MM-DD') AS "businessDate"
    FROM core.cash_business_days day ${safeBagReleaseJoin}
    WHERE day.branch_id=$1 AND ${pendingSafeBagControl}
    AND NOT EXISTS (SELECT 1 FROM core.cash_deposit_receipt_business_days link WHERE link.business_day_id=day.id)
    ORDER BY day.business_date,day.id`, [branchId]);
  return rows;
}

module.exports = { depositSafeOpened, pendingSafeBagControl, pendingSafeBagDays, safeBagReleaseJoin, receiptExpectedCents };
