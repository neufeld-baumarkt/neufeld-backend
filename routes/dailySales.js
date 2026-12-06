const { comparisonDates, dailyAverageReceiptCents, isSalesDate, previousSalesDate, salesDays, salesPeriodRange, salesPeriodReport } = require('../lib/dashboardSales');
const { closedSalesHoliday } = require('../lib/nrwSalesHolidays');
const { canEnterDashboardSales, createDashboardManualSalesRouter } = require('./dashboardManualSales');

const dailySalesSql = `
WITH selected_day AS (
  SELECT COALESCE($1::date, MAX(business_date), $2::date) AS business_date
  FROM controlling.dashboard_sales_daily_values
  WHERE business_date <= $2::date
)
SELECT TO_CHAR(s.business_date, 'YYYY-MM-DD') AS business_date, b.*
FROM selected_day s
LEFT JOIN LATERAL (
  SELECT f.id AS branch_id, f.name AS branch, f.aktiv AS active,
    v.daily_revenue_cents AS revenue_cents, v.customer_count, v.reported_average_receipt_cents AS average_receipt_cents
  FROM public.filialen f
  LEFT JOIN controlling.dashboard_sales_daily_values v ON v.filiale_id = f.id AND v.business_date = s.business_date
  WHERE f.aktiv = true OR v.filiale_id IS NOT NULL
) b ON true
ORDER BY CASE b.branch WHEN 'Telgte' THEN 1 WHEN 'Ahaus' THEN 2
  WHEN 'Vreden' THEN 3 WHEN 'Münster' THEN 4 ELSE 5 END, b.branch, b.branch_id
`;

const salesRangeSql = `
SELECT f.id AS branch_id, f.name AS branch, TO_CHAR(v.business_date, 'YYYY-MM-DD') AS business_date,
  v.daily_revenue_cents AS revenue_cents, v.customer_count, v.reported_average_receipt_cents AS average_receipt_cents
FROM public.filialen f
LEFT JOIN controlling.dashboard_sales_daily_values v ON v.filiale_id = f.id
  AND (v.business_date BETWEEN $2::date AND $3::date OR v.business_date BETWEEN $4::date AND $5::date)
WHERE f.id = ANY($1::integer[])
`;

const dailySalesPath = '/api/tageskasse/dashboard/daily-sales';
const localDate = new Intl.DateTimeFormat('sv-SE', { timeZone: 'Europe/Berlin' });

function salesError(res, error) {
  console.error('[DAILY_SALES_ERROR]', error.code || error.name);
  return res.status(500).json({ message: 'Tagesumsätze konnten nicht geladen werden.' });
}

function salesNumber(value) {
  return value == null ? null : Number(value);
}

function mountDailySales(app, { pool, verifyToken }) {
  app.use('/api/tageskasse/dashboard/manual-sales', createDashboardManualSalesRouter({ pool, verifyToken }));
  app.get(dailySalesPath, verifyToken(), async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const today = localDate.format();
    const requestedDate = req.query.businessDate;

    if (requestedDate !== undefined && (!isSalesDate(requestedDate) || requestedDate > today)) {
      return res.status(400).json({ message: 'Der Geschäftstag ist ungültig.' });
    }

    try {
      const { rows } = await pool.query(dailySalesSql, [requestedDate ?? null, today]);
      const businessDate = rows[0].business_date;
      const comparisonDate = previousSalesDate(businessDate);
      const branches = rows.filter(row => row.branch_id !== null).map(row => {
        const closedHoliday = closedSalesHoliday(businessDate, row.revenue_cents);
        return {
          id: row.branch_id,
          name: row.branch,
          metrics: row.revenue_cents === null && row.customer_count === null && row.average_receipt_cents === null
            ? null : {
              revenueCents: salesNumber(row.revenue_cents),
              customerCount: salesNumber(row.customer_count),
              averageReceiptCents: dailyAverageReceiptCents(
                salesNumber(row.revenue_cents), salesNumber(row.customer_count), salesNumber(row.average_receipt_cents)
              ),
            },
          ...(closedHoliday ? { closedHoliday } : {}),
        };
      });
      const reported = branches.filter(({ metrics, closedHoliday }) => metrics?.revenueCents != null && !closedHoliday);
      const previous = comparisonDate && reported.length ? await pool.query(salesRangeSql, [
        reported.map(({ id }) => id), comparisonDate, comparisonDate, null, null,
      ]) : { rows: [] };
      const previousByBranch = new Map(previous.rows
        .filter(row => row.revenue_cents !== null && !closedSalesHoliday(comparisonDate, row.revenue_cents))
        .map(row => [row.branch_id, Number(row.revenue_cents)]));

      return res.json({
        businessDate,
        today,
        comparisonDate,
        ...(canEnterDashboardSales(req.user) ? {
          manualEntry: rows.filter(row => row.active).map(row => ({ id: row.branch_id, name: row.branch })),
        } : {}),
        branches: branches.map(branch => ({
          ...branch,
          ...(previousByBranch.has(branch.id) ? { previousRevenueCents: previousByBranch.get(branch.id) } : {}),
        })),
      });
    } catch (error) {
      return salesError(res, error);
    }
  });

  app.get(dailySalesPath + '/:branchId', verifyToken(), async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const branchId = Number(req.params.branchId);
    const today = localDate.format();
    const { businessDate, period = 'week' } = req.query;
    if (!/^\d+$/.test(req.params.branchId) || !Number.isInteger(branchId) || branchId < 1 || branchId > 2147483647) {
      return res.status(400).json({ message: 'Die Filiale ist ungültig.' });
    }
    if (!isSalesDate(businessDate) || businessDate > today || !['week', 'month', 'year'].includes(period)) {
      return res.status(400).json({ message: 'Der Zeitraum ist ungültig.' });
    }

    try {
      const range = salesPeriodRange(businessDate, period, today);
      const dates = salesDays(range.startDate, range.endDate);
      const comparisons = comparisonDates(dates.filter(date => date <= range.throughDate));
      const previousDates = [...comparisons.values()].filter(Boolean);
      const { rows } = await pool.query(salesRangeSql, [
        [branchId], range.startDate, range.throughDate, previousDates[0] ?? null, previousDates.at(-1) ?? null,
      ]);
      if (!rows.length) return res.status(404).json({ message: 'Filiale wurde nicht gefunden.' });

      const amounts = new Map(rows.filter(row => row.revenue_cents !== null)
        .map(row => [row.business_date, Number(row.revenue_cents)]));
      const receipts = new Map(rows.filter(row => row.business_date !== null)
        .map(row => [row.business_date, {
          customerCount: salesNumber(row.customer_count),
          averageReceiptCents: salesNumber(row.average_receipt_cents),
        }]));
      return res.json({
        branch: rows[0].branch,
        period,
        ...range,
        ...salesPeriodReport(dates, amounts, comparisons, period, receipts),
      });
    } catch (error) {
      return salesError(res, error);
    }
  });
}

module.exports = { mountDailySales };
