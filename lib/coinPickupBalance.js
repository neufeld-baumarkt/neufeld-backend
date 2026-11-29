const { createHmac, timingSafeEqual } = require('node:crypto');

function countWindowSignature({ branchId, businessDate }, countedAt) {
  return createHmac('sha256', process.env.JWT_SECRET)
    .update(JSON.stringify(['cash_coin_pickup', branchId, businessDate, countedAt]))
    .digest('hex');
}

function issueCoinCountWindow(context, countedAt = new Date().toISOString()) {
  return { countedAt, signature: countWindowSignature(context, countedAt) };
}

function verifyCoinCountWindow(context, window) {
  if (typeof window?.signature !== 'string' || !/^[a-f0-9]{64}$/.test(window.signature)
      || typeof window.countedAt !== 'string' || !Number.isFinite(Date.parse(window.countedAt))) return false;
  const expected = countWindowSignature(context, window.countedAt);
  return timingSafeEqual(Buffer.from(expected, 'hex'), Buffer.from(window.signature, 'hex'));
}

async function loadCoinPickupBalance(client, { branchId }, { depositDate, depositTime }, countedAt) {
  const { rows: [result] } = await client.query(`
    WITH boundary AS (
      SELECT (($2::date + $3::time) AT TIME ZONE 'Europe/Berlin') AS receipt_at,
        $4::timestamptz AS counted_at
    ), prior_counts AS (
      SELECT s.id::text, s.completed_at AS measured_at, s.counted_total_cents, 'safe_count' AS source
      FROM core.cash_safe_counts s CROSS JOIN boundary
      WHERE s.branch_id=$1 AND s.completed_at<receipt_at AND s.status='completed'
        AND (s.count_type IN ('morning','handover') OR EXISTS (
          SELECT 1 FROM core.cash_business_days day
          WHERE day.branch_id=$1 AND day.status='finalized'
            AND day.final_report->'finalSafeCount'->>'id'=s.id::text
        ))
      UNION ALL
      SELECT p.id::text, p.counted_at, p.counted_total_cents, 'coin_pickup'
      FROM core.cash_coin_pickups p CROSS JOIN boundary
      WHERE p.branch_id=$1 AND p.counted_at<receipt_at
        AND p.counted_total_cents=p.expected_total_cents
    ), baseline AS (
      SELECT * FROM prior_counts ORDER BY measured_at DESC, id DESC LIMIT 1
    ), movements AS (
      SELECT c.id, c.closed_at AS booked_at, c.loose_change_cents::bigint AS amount_cents,
        'drawer_closing' AS source
      FROM core.cash_drawer_closings c WHERE c.branch_id=$1 AND c.record_kind='original' AND c.loose_change_cents<>0
      UNION ALL
      SELECT day.id, s.completed_at,
        -(CASE WHEN day.final_report->>'looseChangePayoutConfirmed'='true'
               THEN COALESCE((day.final_report->'totals'->>'looseChangePayoutCents')::bigint,0) ELSE 0 END
          + CASE WHEN day.final_report->>'additionalSafeSkimConfirmed'='true'
                 THEN COALESCE((day.final_report->'totals'->>'additionalSafeSkimCents')::bigint,0) ELSE 0 END),
        'day_close'
      FROM core.cash_business_days day
      JOIN core.cash_safe_counts s ON s.branch_id=day.branch_id AND s.id::text=day.final_report->'finalSafeCount'->>'id'
      WHERE day.branch_id=$1 AND day.status='finalized'
    ), selected_movements AS (
      SELECT movements.id,booked_at,amount_cents,movements.source FROM movements CROSS JOIN baseline CROSS JOIN boundary
      WHERE booked_at>measured_at AND booked_at<=counted_at AND amount_cents<>0
    )
    SELECT receipt_at<=counted_at AS receipt_before_count,
      (SELECT to_jsonb(baseline) FROM baseline) AS baseline,
      COALESCE((SELECT jsonb_agg(to_jsonb(m) ORDER BY m.booked_at,m.id) FROM selected_movements m),'[]'::jsonb) AS movements,
      (SELECT b.counted_total_cents + COALESCE((SELECT SUM(m.amount_cents) FROM selected_movements m),0)
        FROM baseline b) AS expected_total_cents,
      EXISTS (SELECT 1 FROM movements m WHERE m.booked_at>counted_at AND m.amount_cents<>0)
      OR EXISTS (SELECT 1 FROM core.cash_safe_counts s WHERE s.branch_id=$1 AND s.completed_at>counted_at)
      OR EXISTS (SELECT 1 FROM core.cash_coin_pickups p WHERE p.branch_id=$1 AND p.created_at>boundary.counted_at AND p.counted_total_cents=p.expected_total_cents)
      OR EXISTS (SELECT 1 FROM core.cash_business_days day WHERE day.branch_id=$1 AND day.finalized_at>counted_at)
      AS changed_after_count_started
    FROM boundary`, [branchId, depositDate, depositTime, countedAt]);
  return {
    baseline: result.baseline,
    movements: result.movements,
    expectedTotalCents: result.expected_total_cents == null ? null : Number(result.expected_total_cents),
    receiptBeforeCount: result.receipt_before_count,
    changedAfterCountStarted: result.changed_after_count_started,
  };
}

module.exports = { issueCoinCountWindow, verifyCoinCountWindow, loadCoinPickupBalance };
