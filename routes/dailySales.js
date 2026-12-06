const dailySalesSql = `
WITH candidates AS (
  SELECT branch_id, business_date, final_report->'dailyMetrics' AS metrics, 0 AS priority
  FROM core.cash_business_days
  WHERE status = 'finalized' AND business_date <= $2::date
    AND ($1::date IS NULL OR business_date = $1::date)
  UNION ALL
  SELECT filiale_id, business_date, state->'reportData', 1
  FROM controlling.cash_workflow_drafts
  WHERE workflow_type = 'day_close' AND draft_key = 'active' AND status = 'active'
    AND business_date <= $2::date AND ($1::date IS NULL OR business_date = $1::date)
), reports AS (
  SELECT DISTINCT ON (branch_id, business_date) branch_id, business_date, metrics
  FROM candidates
  WHERE metrics->>'dailyRevenueCents' ~ '^[0-9]{1,10}$'
    AND metrics->>'customerCount' ~ '^[0-9]{1,10}$'
    AND metrics->>'averageReceiptCents' ~ '^[0-9]{1,10}$'
  ORDER BY branch_id, business_date, priority
), selected_day AS (
  SELECT COALESCE($1::date, MAX(business_date), $2::date) AS business_date FROM reports
)
SELECT TO_CHAR(s.business_date, 'YYYY-MM-DD') AS business_date, b.*
FROM selected_day s
LEFT JOIN LATERAL (
  SELECT f.id AS branch_id, f.name AS branch,
    r.metrics->>'dailyRevenueCents' AS revenue_cents,
    r.metrics->>'customerCount' AS customer_count,
    r.metrics->>'averageReceiptCents' AS average_receipt_cents
  FROM public.filialen f
  LEFT JOIN reports r ON r.branch_id = f.id AND r.business_date = s.business_date
  WHERE f.aktiv = true OR r.branch_id IS NOT NULL
) b ON true
ORDER BY CASE b.branch WHEN 'Telgte' THEN 1 WHEN 'Ahaus' THEN 2
  WHEN 'Vreden' THEN 3 WHEN 'Münster' THEN 4 ELSE 5 END, b.branch, b.branch_id
`;

function mountDailySales(app, { pool, verifyToken }) {
  app.get('/api/tageskasse/dashboard/daily-sales', verifyToken(), async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const today = new Intl.DateTimeFormat('sv-SE', { timeZone: 'Europe/Berlin' }).format();
    const requestedDate = req.query.businessDate;

    if (requestedDate !== undefined) {
      if (typeof requestedDate !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(requestedDate)
          || requestedDate < '0001-01-01' || requestedDate > today) {
        return res.status(400).json({ message: 'Der Geschäftstag ist ungültig.' });
      }
      const date = new Date(`${requestedDate}T00:00:00Z`);
      if (Number.isNaN(date.getTime()) || date.toISOString().slice(0, 10) !== requestedDate) {
        return res.status(400).json({ message: 'Der Geschäftstag ist ungültig.' });
      }
    }

    try {
      const { rows } = await pool.query(dailySalesSql, [requestedDate ?? null, today]);
      return res.json({
        businessDate: rows[0].business_date,
        today,
        branches: rows.filter(row => row.branch_id !== null).map(row => ({
          id: row.branch_id,
          name: row.branch,
          metrics: row.revenue_cents === null ? null : {
            revenueCents: Number(row.revenue_cents),
            customerCount: Number(row.customer_count),
            averageReceiptCents: Number(row.average_receipt_cents),
          },
        })),
      });
    } catch (error) {
      console.error('[DAILY_SALES_ERROR]', error.code || error.name);
      return res.status(500).json({ message: 'Tagesumsätze konnten nicht geladen werden.' });
    }
  });
}

module.exports = { mountDailySales };
