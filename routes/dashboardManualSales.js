const express = require('express');
const { berlinBusinessDate } = require('../lib/businessDatePolicy');
const { dailyAverageReceiptCents, isSalesDate, nextSalesEntryDate } = require('../lib/dashboardSales');

const MAX_INTEGER = 2147483647;
const entryProblem = (status, message) => Object.assign(new Error(message), { status });
const staleEntry = () => entryProblem(409, 'Die Tageswerte wurden zwischenzeitlich geändert. Bitte neu laden.');

function canEnterDashboardSales(user, env = process.env) {
  if (user?.role !== 'Admin') return false;
  const ownerId = env.DASHBOARD_MANUAL_SALES_USER_ID;
  if (ownerId) return /^\d+$/.test(ownerId) && Number(ownerId) > 0 && user.id === Number(ownerId);
  return false;
}

function validateInput({ customerCount, averageReceiptCents, revision } = {}) {
  const field = value => value === undefined || value === null ||
    (Number.isInteger(value) && value >= 0 && value <= MAX_INTEGER);
  return Number.isInteger(revision) && revision >= 0 && revision < MAX_INTEGER &&
    field(customerCount) && field(averageReceiptCents);
}

function createDashboardManualSalesRouter({ pool, verifyToken }) {
  const router = express.Router();
  router.use(verifyToken(), (req, res, next) => {
    res.set('Cache-Control', 'private, no-store');
    if (!canEnterDashboardSales(req.user)) return res.status(403).json({ message: 'Zugriff verweigert.' });
    return next();
  });

  async function load(db, branchId, businessDate) {
    const { rows } = await db.query(`
      SELECT f.id AS branch_id, f.name AS branch_name, v.daily_revenue_cents, m.customer_count AS manual_customers,
        m.reported_average_receipt_cents AS manual_receipt, m.revision,
        v.app_customer_count AS app_customers, v.app_average_receipt_cents AS app_receipt
      FROM public.filialen f
      LEFT JOIN controlling.dashboard_sales_daily_values v ON v.filiale_id = f.id AND v.business_date = $2::date
      LEFT JOIN controlling.dashboard_manual_sales m ON m.filiale_id = f.id AND m.business_date = $2::date
      WHERE ($1::integer IS NULL OR f.id = $1) AND f.aktiv = true
      ORDER BY CASE f.name WHEN 'Telgte' THEN 1 WHEN 'Ahaus' THEN 2
        WHEN 'Vreden' THEN 3 WHEN 'Münster' THEN 4 ELSE 5 END, f.name, f.id
    `, [branchId, businessDate]);
    return rows;
  }

  function payload(row) {
    const revenueCents = row.daily_revenue_cents == null ? null : Number(row.daily_revenue_cents);
    const fromClosing = {
      customerCount: row.app_customers == null ? null : Number(row.app_customers),
      averageReceiptCents: row.app_receipt == null ? null : Number(row.app_receipt),
    };
    return {
      revenueCents,
      averageReceiptCents: dailyAverageReceiptCents(
        revenueCents, fromClosing.customerCount ?? row.manual_customers, fromClosing.averageReceiptCents ?? row.manual_receipt
      ),
      revision: row.revision ?? 0,
      manual: { customerCount: row.manual_customers, averageReceiptCents: row.manual_receipt },
      fromClosing,
    };
  }

  function dayPayload(rows, nextBusinessDate) {
    return {
      entries: rows.map(row => ({ branchId: row.branch_id, branchName: row.branch_name, ...payload(row) })),
      nextBusinessDate,
    };
  }

  function nextBusinessDay(db, businessDate) {
    return nextSalesEntryDate(businessDate, berlinBusinessDate(), async candidate => {
      const { rows } = await db.query(`
        SELECT EXISTS (
          SELECT 1 FROM controlling.dashboard_sales_daily_values v
          JOIN public.filialen f ON f.id = v.filiale_id AND f.aktiv = true
          WHERE v.business_date = $1::date AND v.daily_revenue_cents > 0
        ) AS has_revenue
      `, [candidate]);
      return rows[0].has_revenue;
    });
  }

  function failure(res, error, message) {
    if (error.status) return res.status(error.status).json({ message: error.message });
    console.error('[DASHBOARD_MANUAL_SALES]', error.code || error.name);
    return res.status(500).json({ message });
  }

  async function save(db, row, businessDate, body, userId) {
    if (!row) throw entryProblem(404, 'Filiale wurde nicht gefunden.');
    const current = payload(row);
    if (body.revision !== current.revision) throw staleEntry();
    if (Object.keys(current.fromClosing).some(key => current.fromClosing[key] !== null && body[key] !== undefined)) {
      throw entryProblem(409, 'Tagesabschlusswerte sind bereits vorhanden. Bitte neu laden.');
    }

    const customerCount = body.customerCount === undefined ? current.manual.customerCount : body.customerCount;
    const averageReceiptCents = body.averageReceiptCents === undefined ? current.manual.averageReceiptCents : body.averageReceiptCents;
    if (customerCount === null && averageReceiptCents === null) {
      throw entryProblem(400, 'Bitte gib die Kundenanzahl ein.');
    }
    if (customerCount === current.manual.customerCount && averageReceiptCents === current.manual.averageReceiptCents) return row;

    const values = [row.branch_id, businessDate, customerCount, averageReceiptCents, userId];
    const result = body.revision === 0 ? await db.query(`
      INSERT INTO controlling.dashboard_manual_sales
        (filiale_id, business_date, customer_count, reported_average_receipt_cents, created_by_user_id, updated_by_user_id)
      VALUES ($1, $2, $3, $4, $5, $5)
      ON CONFLICT (filiale_id, business_date) DO NOTHING
    `, values) : await db.query(`
      UPDATE controlling.dashboard_manual_sales
      SET customer_count = $3, reported_average_receipt_cents = $4, updated_by_user_id = $5,
        updated_at = NOW(), revision = revision + 1
      WHERE filiale_id = $1 AND business_date = $2::date AND revision = $6
    `, [...values, body.revision]);
    if (result.rowCount !== 1) throw staleEntry();
    return { ...row, revision: body.revision + 1, manual_customers: customerCount, manual_receipt: averageReceiptCents };
  }

  function validDay(date) {
    return isSalesDate(date) && date <= berlinBusinessDate();
  }

  router.route('/day/:businessDate')
    .all((req, res, next) => validDay(req.params.businessDate)
      ? next() : res.status(400).json({ message: 'Der Geschäftstag ist ungültig.' }))
    .get(async (req, res) => {
      try {
        const { businessDate } = req.params;
        const rows = await load(pool, null, businessDate);
        return res.json(dayPayload(rows, await nextBusinessDay(pool, businessDate)));
      } catch (error) {
        return failure(res, error, 'Tageswerte konnten nicht geladen werden.');
      }
    })
    .put(async (req, res) => {
      const { entries } = req.body ?? {};
      if (!Array.isArray(entries) || !entries.length
          || entries.some(entry => !entry || !Number.isInteger(entry.branchId) || entry.branchId <= 0
            || entry.branchId > MAX_INTEGER || !Number.isInteger(entry.customerCount)
            || !validateInput(entry) || entry.averageReceiptCents !== undefined)
          || new Set(entries.map(entry => entry.branchId)).size !== entries.length) {
        return res.status(400).json({ message: 'Bitte prüfe die Kundenzahlen der Filialen.' });
      }
      const { businessDate } = req.params;
      let client;
      let releaseError;
      try {
        client = await pool.connect();
        await client.query('BEGIN');
        const rows = await load(client, null, businessDate);
        if (entries.length > rows.length) throw entryProblem(400, 'Bitte prüfe die Kundenzahlen der Filialen.');
        const byId = new Map(rows.map(row => [row.branch_id, row]));
        for (const entry of [...entries].sort((a, b) => a.branchId - b.branchId)) {
          byId.set(entry.branchId, await save(client, byId.get(entry.branchId), businessDate, entry, req.user.id));
        }
        const nextBusinessDate = await nextBusinessDay(client, businessDate);
        await client.query('COMMIT');
        return res.json(dayPayload(rows.map(row => byId.get(row.branch_id)), nextBusinessDate));
      } catch (error) {
        if (client) {
          try { await client.query('ROLLBACK'); } catch (rollbackError) { releaseError = rollbackError; }
        }
        return failure(res, error, 'Tageswerte konnten nicht gespeichert werden.');
      } finally {
        client?.release(releaseError);
      }
    });

  router.route('/:branchId/:businessDate')
    .all((req, res, next) => {
      const { branchId, businessDate } = req.params;
      if (!/^\d+$/.test(branchId) || !(Number(branchId) > 0 && Number(branchId) <= MAX_INTEGER)
          || !validDay(businessDate)) {
        return res.status(400).json({ message: 'Filiale oder Geschäftstag ist ungültig.' });
      }
      return next();
    })
    .get(async (req, res) => {
      try {
        const [row] = await load(pool, Number(req.params.branchId), req.params.businessDate);
        if (!row) return res.status(404).json({ message: 'Filiale wurde nicht gefunden.' });
        return res.json(payload(row));
      } catch (error) {
        return failure(res, error, 'Tageswerte konnten nicht geladen werden.');
      }
    })
    .put(async (req, res) => {
      const body = req.body ?? {};
      if (!validateInput(body)) return res.status(400).json({ message: 'Bitte prüfe Kundenanzahl und Ø-Bon.' });

      const branchId = Number(req.params.branchId);
      const { businessDate } = req.params;
      try {
        const [row] = await load(pool, branchId, businessDate);
        return res.json(payload(await save(pool, row, businessDate, body, req.user.id)));
      } catch (error) {
        return failure(res, error, 'Tageswerte konnten nicht gespeichert werden.');
      }
    });

  return router;
}

module.exports = { canEnterDashboardSales, createDashboardManualSalesRouter };
