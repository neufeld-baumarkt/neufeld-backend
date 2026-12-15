const express = require('express');
const verifyToken = require('../middleware/verifyToken');
const { importQlikCsv } = require('../lib/qlikImport');
const { payloadSha256, verifyImportSignature } = require('../lib/qlikImportSignature');
const { verifyWorkerSignature } = require('../lib/qlikWorkerSignature');
const { loadStatus, requestJob, claimJob, updateJob } = require('../lib/qlikExportJobs');
const { mayReviewDailyRevenue } = require('../lib/dailyRevenueChecks');
const {
  CONTROLLING_ROLES,
  loadDayCloseReconciliation,
  loadDailyAggregateValues,
  loadDerivedValues,
} = require('../lib/qlikDerivedValues');

const IMPORT_PATH = '/api/qlik/internal/import';
const csvParser = express.raw({
  type: ['text/csv', 'application/csv', 'application/octet-stream'],
  limit: '1mb',
});

function createQlikImportRouter({ pool, secret, now = () => Date.now(), authenticate = verifyToken() }) {
  const router = express.Router();

  router.use((_req, res, next) => {
    res.setHeader('Cache-Control', 'no-store');
    next();
  });

  function requireControlling(req, res, next) {
    if (req.user && CONTROLLING_ROLES.has(req.user.role)) return next();
    return res.status(403).json({ message: 'Zugriff verweigert.' });
  }

  function sendReadError(res, error, fallback) {
    const status = Number(error?.statusCode) || 500;
    if (status >= 500) console.error('[QLIK_VALUE_ERROR]', error?.code || error?.message);
    return res.status(status).json({ message: status >= 500 ? fallback : error.message });
  }

  function requireWorker(req, res, next) {
    const valid = verifyWorkerSignature({
      secret,
      timestamp: req.get('x-qlik-timestamp'),
      signature: req.get('x-qlik-signature'),
      method: req.method,
      path: req.path,
      payload: req.body,
      now: now(),
    });
    if (!valid) return res.status(401).json({ message: 'Ungültige Qlik-Worker-Signatur.' });
    return next();
  }

  router.get('/export-status', authenticate, requireControlling, async (_req, res) => {
    try {
      return res.json({ ok: true, ...(await loadStatus(pool)) });
    } catch (error) {
      return sendReadError(res, error, 'Qlik-Status konnte nicht geladen werden.');
    }
  });

  router.post('/export-jobs', authenticate, requireControlling, async (req, res) => {
    try {
      const result = await requestJob(pool, {
        reportDate: req.body?.reportDate,
        userId: req.user.id,
        userName: req.user.name,
      });
      return res.status(result.created ? 201 : 200).json({ ok: true, ...result });
    } catch (error) {
      return sendReadError(res, error, 'Qlik-Lauf konnte nicht angefordert werden.');
    }
  });

  router.post('/internal/export-jobs/claim', requireWorker, async (req, res) => {
    const workerId = String(req.body?.workerId || '').trim().slice(0, 120);
    if (!workerId) return res.status(400).json({ message: 'workerId fehlt.' });
    try {
      return res.json({ ok: true, job: await claimJob(pool, workerId) });
    } catch (error) {
      return sendReadError(res, error, 'Qlik-Auftrag konnte nicht übernommen werden.');
    }
  });

  router.patch('/internal/export-jobs/:id', requireWorker, async (req, res) => {
    try {
      const job = await updateJob(pool, req.params.id, req.body || {});
      if (!job) return res.status(409).json({ message: 'Qlik-Auftrag ist nicht mehr aktiv.' });
      return res.json({ ok: true, job });
    } catch (error) {
      return sendReadError(res, error, 'Qlik-Auftragsstatus konnte nicht aktualisiert werden.');
    }
  });

  router.get('/values', authenticate, requireControlling, async (req, res) => {
    try {
      const result = await loadDerivedValues(pool, {
        branch: req.query.branch,
        businessDate: req.query.date,
        consumerCode: req.query.consumer,
      });
      return res.json({ ok: true, ...result });
    } catch (error) {
      return sendReadError(res, error, 'Qlik-Fachwerte konnten nicht geladen werden.');
    }
  });

  router.get('/reconciliation/day-close', authenticate, requireControlling, async (req, res) => {
    try {
      const result = await loadDayCloseReconciliation(pool, {
        branch: req.query.branch,
        businessDate: req.query.date,
      });
      const comparisons = mayReviewDailyRevenue(req.user)
        ? result.comparisons : result.comparisons.filter(comparison => comparison.key !== 'dailyRevenue');
      return res.json({ ok: true, ...result, comparisons });
    } catch (error) {
      return sendReadError(res, error, 'Qlik-Gegenprüfung konnte nicht geladen werden.');
    }
  });

  router.get('/aggregate-values', authenticate, requireControlling, async (req, res) => {
    try {
      const result = await loadDailyAggregateValues(pool, {
        businessDate: req.query.date,
        consumerCode: req.query.consumer,
      });
      return res.json({ ok: true, ...result });
    } catch (error) {
      return sendReadError(res, error, 'Aggregierte Qlik-Fachwerte konnten nicht geladen werden.');
    }
  });

  router.post('/internal/import', csvParser, async (req, res) => {
    const payload = req.body;
    const fileName = String(req.get('x-qlik-file-name') || '').trim();
    const suppliedHash = String(req.get('x-qlik-content-sha256') || '').toLowerCase();
    const actualHash = payloadSha256(payload);
    const signatureValid = verifyImportSignature({
      secret,
      timestamp: req.get('x-qlik-timestamp'),
      signature: req.get('x-qlik-signature'),
      method: req.method,
      path: IMPORT_PATH,
      contentSha256: suppliedHash,
      fileName,
      now: now(),
    });
    if (!signatureValid) return res.status(401).json({ message: 'Ungültige Qlik-Import-Signatur.' });
    if (!actualHash || actualHash !== suppliedHash) {
      return res.status(400).json({ message: 'Der Qlik-Dateihash stimmt nicht mit dem Dateiinhalt überein.' });
    }

    try {
      const result = await importQlikCsv({ pool, payload, fileName });
      return res.status(result.deduplicated ? 200 : 201).json({
        ok: true,
        deduplicated: result.deduplicated,
        import: {
          id: result.run.id,
          status: result.run.status,
          reportDate: result.report.date,
          rowCount: result.report.rowCount,
          customerCount: result.report.customerNumbers.length,
          paymentTypeCount: new Set(result.report.rows.map((row) => row.paymentType)).size,
          sourceSha256: suppliedHash,
          derivedValuesInserted: Number(result.materialized?.inserted_values || 0),
          sourceLinksInserted: Number(result.materialized?.inserted_sources || 0),
          aggregatesInserted: Number(result.aggregateMaterialized?.inserted_aggregates || 0),
          aggregateSourceLinksInserted: Number(result.aggregateMaterialized?.inserted_sources || 0),
          alexModule2ValuesSynchronized: Number(result.alexModule2?.synchronized || 0),
          alexModule1RevenueSynchronized: Number(result.alexModule1?.synchronized || 0),
          alexModule1RevenueStatus: result.alexModule1?.status || 'NOT_RUN',
        },
      });
    } catch (error) {
      const clientError = ['INVALID_QLIK_FILIALBERICHT', 'QLIK_IMPORT_FAILED'].includes(error?.code);
      if (!clientError) console.error('[QLIK_IMPORT_ERROR]', error?.code || error?.message);
      return res.status(clientError ? 400 : 500).json({
        message: clientError ? error.message : 'Qlik-Import fehlgeschlagen.',
      });
    }
  });

  return router;
}

module.exports = { IMPORT_PATH, createQlikImportRouter };
