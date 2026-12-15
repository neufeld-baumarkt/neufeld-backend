const { branchOrderSql } = require('../lib/branchOrder');
const { depositSafeOpened: storedDepositSafeOpened, pendingSafeBagControl, pendingSafeBagDays, safeBagReleaseJoin, receiptExpectedCents } = require('../lib/safeBagChecks');
const { blindDepositDays, banknoteTotal, bankReleaseDetails, independentRecountDetails, mayOverrideBankControl } = require('../lib/cashControlPolicy');
const { issueCoinCountWindow, verifyCoinCountWindow, loadCoinPickupBalance } = require('../lib/coinPickupBalance');
const express = require('express');
const { mayResolveSafeDifference, resolutionValues } = require('../lib/safeDifferencePolicy');
const bcrypt = require('bcrypt');
const jwt = require('jsonwebtoken');
const pool = require('../db');
const verifyToken = require('../middleware/verifyToken');
const { findActivePinMatches } = require('../lib/employeePinIdentity');
const { evaluateOpeningCoins, validateOpeningCount } = require('../lib/cashOpeningPolicy');
const { cumulativeBabTotalCents, validateCashClosing, validateCumulativeBabCheck } = require('../lib/cashClosingPolicy');
const { validateCashCorrection } = require('../lib/cashCorrectionPolicy');
const { requireOpeningReplacement } = require('../lib/cashDrawerSessionPolicy');
const { buildBabReport, calculateBusinessDayTotals, validateBusinessDayFinalization, normalizeV2FinalizationMetadata } = require('../lib/cashBusinessDayPolicy');
const { calculateSafeTotal, participantLabels, validateSafeCountPayload, validateSafeCountType } = require('../lib/cashSafePolicy');
const { canCorrectCashClosing, canUseCashModule, isCentralRole, resolveCashBranch } = require('../lib/cashModuleAccess');
const { normalizeCashBusinessDate, resolveCashBusinessDate } = require('../lib/cashBusinessDatePolicy');
const { visibleCashEmployees } = require('../lib/cashEmployeeVisibility');
const { validateDepositReceipt } = require('../lib/depositReceiptPolicy');
const { signClosingContext, verifyClosingContext } = require('../lib/cashClosingContextProof');
const { normalizeClosePayload, normalizeDraftKey, normalizeDraftPayload, normalizeWorkflowType } = require('../lib/workflowDraftPolicy');
const { openingPreview, closingPreview, safePreview, dayClosePreview } = require('../lib/cashWorkflowCalculationPolicy');
const { completeBusinessDayDrafts, lockDraftBusinessDay } = require('../lib/dayCloseDraft');
const { safeCheckChanges, notifySafeCheckChanged } = require('../lib/safeCheckChanges');
const {
  assertDayCloseRevision, dayCloseChanged, dayCloseRevision, lockDayCloseInputs, matchesCompletedFinalization,
  missingSafeChecks, normalizeCloseException, verifyDayCloseDraft,
} = require('../lib/dayCloseFinalizePolicy');
const { saveWorkflowDraftRevision } = require('../lib/workflowDraftPersistence');
const { dayCloseRollout } = require('../lib/dayCloseRollout');
const { berlinBusinessDate } = require('../lib/businessDatePolicy');
const {
  mayReviewDailyRevenue, assertPlausibleDailyRevenue, loadDailyRevenueCases,
  lockDailyRevenueCase, saveDailyRevenueCorrection,
} = require('../lib/dailyRevenueChecks');

const router = express.Router();
// A complete physical recount can legitimately take longer than ten minutes.
// Keep the proof bounded, but long enough for one uninterrupted cash workflow.
const PIN_PROOF_TTL_SECONDS = 2 * 60 * 60;
const attemptsByActor = new Map();

router.use(verifyToken());
router.use('/deposit-receipts', (_req, res, next) => {
  res.setHeader('Cache-Control', 'no-store');
  next();
});

function pinRateKey(req) {
  return `${req.user?.id || 'unknown'}:${req.ip || 'unknown'}`;
}

function consumePinAttempt(req) {
  const key = pinRateKey(req);
  const now = Date.now();
  const current = attemptsByActor.get(key);
  const entry = !current || current.resetAt <= now ? { count: 0, resetAt: now + 15 * 60_000 } : current;
  entry.count += 1;
  attemptsByActor.set(key, entry);
  return entry.count <= 10;
}

function clearPinAttempts(req) {
  attemptsByActor.delete(pinRateKey(req));
}

function receiptBusinessDayIds(value) {
  if (!Array.isArray(value) || value.length < 1 || value.length > 20) return null;
  const ids = value.map(Number);
  const uniqueIds = [...new Set(ids)];
  return uniqueIds.length === ids.length && ids.every((id) => Number.isSafeInteger(id) && id > 0)
    ? ids
    : null;
}

async function verifyReceiptEmployee(client, pinValue) {
  const pin = String(pinValue || '').trim();
  if (!/^\d{4}$/.test(pin)) {
    throw Object.assign(new Error('Der Mitarbeiter-PIN muss genau vier Ziffern haben.'), { statusCode:400 });
  }
  if (pin === '0000') {
    throw Object.assign(new Error('Bitte zuerst einen persönlichen PIN festlegen.'), { statusCode:409 });
  }
  const candidates = await client.query(`SELECT id,display_name,pin_hash,must_change_pin,locked_until
    FROM core.filiale_pins WHERE is_active=true ORDER BY id`);
  const matches = await findActivePinMatches(candidates.rows, pin, bcrypt.compare);
  if (matches.length > 1) {
    throw Object.assign(new Error('Dieser PIN ist nicht eindeutig. Bitte die PIN-Verwaltung öffnen.'), { statusCode:409 });
  }
  if (!matches[0]) throw Object.assign(new Error('PIN ungültig.'), { statusCode:401 });
  return { id:Number(matches[0].id), name:matches[0].display_name };
}

async function resolveBranch(client, req) {
  return resolveCashBranch(client, req);
}

async function ensureBusinessDay(client, branchId, businessDate = null) {
  await client.query(`INSERT INTO core.cash_business_days (branch_id,business_date)
    VALUES ($1,COALESCE($2::date,(CURRENT_TIMESTAMP AT TIME ZONE 'Europe/Berlin')::date))
    ON CONFLICT (branch_id,business_date) DO NOTHING`, [branchId,businessDate]);
  const result = await client.query(`SELECT id,business_date,status,finalized_at,final_report
    FROM core.cash_business_days
    WHERE branch_id=$1 AND business_date=COALESCE($2::date,(CURRENT_TIMESTAMP AT TIME ZONE 'Europe/Berlin')::date)`, [branchId,businessDate]);
  return result.rows[0];
}

async function ensureBusinessDayOpen(client, branchId, businessDate = null) {
  const businessDay = await ensureBusinessDay(client, branchId, businessDate);
  if (businessDay.status !== 'open') {
    throw Object.assign(new Error('Dieser Geschäftstag wurde bereits verbindlich abgeschlossen und ist vollständig Read-only.'), { statusCode:409 });
  }
  return businessDay;
}

async function loadImmediatePreviousClosing(client, branchId, drawerNumber, businessDate) {
  const result = await client.query(`SELECT id,branch_id,drawer_number,difference_cents,resolved,status,closed_at,retained_coin_cents
    FROM core.cash_drawer_closings
    WHERE branch_id=$1 AND drawer_number=$2 AND status='closed' AND business_date<=$3
    ORDER BY business_date DESC,closed_at DESC,id DESC LIMIT 1`, [branchId, drawerNumber, businessDate]);
  return result.rows[0] || null;
}

async function loadAccumulatedBabCents(client, branchId, businessDate) {
  const result = await client.query(`SELECT COALESCE(SUM(c.bank_amount_cents+c.loose_change_cents),0)::bigint AS total
    FROM core.cash_drawer_closings c
    WHERE c.branch_id=$1 AND c.business_date=$2 AND c.status='closed'
      AND NOT EXISTS (SELECT 1 FROM core.cash_drawer_closings newer WHERE newer.corrects_closing_id=c.id)`,
  [branchId,businessDate]);
  return Number(result.rows[0]?.total || 0);
}

function signPinProof(pinRow, branchId) {
  return jwt.sign({ type: 'cash-pin-proof', pinId: Number(pinRow.id), branchId: Number(branchId) }, process.env.JWT_SECRET, { expiresIn: PIN_PROOF_TTL_SECONDS });
}

function verifyPinProof(token, branchId) {
  try {
    const proof = jwt.verify(String(token || ''), process.env.JWT_SECRET);
    if (proof.type !== 'cash-pin-proof' || Number(proof.branchId) !== Number(branchId) || !Number.isInteger(Number(proof.pinId))) throw new Error('invalid proof');
    return Number(proof.pinId);
  } catch {
    throw Object.assign(new Error('Eine Mitarbeiter-PIN-Bestätigung ist abgelaufen. Bitte den Vorgang neu beginnen.'), { statusCode: 401 });
  }
}

function closingJson(row) {
  const closing = {
    id: Number(row.id), businessDate: row.business_date, drawerNumber: Number(row.drawer_number),
    responsibleEmployee: { id: Number(row.employee_pin_id), name: row.responsible_employee_name },
    closedBy: { id: Number(row.closed_by_pin_id || row.employee_pin_id), name: row.closed_by_name || row.responsible_employee_name },
    openingCountId: row.opening_count_id == null ? null : Number(row.opening_count_id),
    openingPresent: row.opening_present === true, proceededWithoutOpening: row.proceeded_without_opening === true,
    openingBalanceCents: Number(row.opening_balance_cents), countedTotalCents: Number(row.counted_total_cents),
    fullCounts: row.full_counts || {}, retainedCoinCents: Number(row.retained_coin_cents),
    looseChangeCents: Number(row.loose_change_cents), bankNoteCounts: row.bank_note_counts || {},
    bankAmountCents: Number(row.bank_amount_cents), eurocontrolTotalCents:Number(row.eurocontrol_total_cents), differenceCents: Number(row.difference_cents),
    cumulativeBabExpectedCents:row.bab_running_expected_cents == null ? null : Number(row.bab_running_expected_cents),
    cumulativeBabEurocontrolCents:row.bab_running_eurocontrol_cents == null ? null : Number(row.bab_running_eurocontrol_cents),
    cumulativeBabDifferenceCents:row.bab_running_difference_cents == null ? null : Number(row.bab_running_difference_cents),
    cumulativeBabMatches:row.bab_running_matches == null ? null : row.bab_running_matches === true,
    notificationRequired: row.notification_required === true, notificationConfirmed: row.notification_confirmed === true,
    recountAttempts: row.recount_attempts || [], resolved: row.resolved === true, status: row.status,
    recordKind: row.record_kind || 'original', revisionNumber: Number(row.revision_number || 1),
    correctsClosingId: row.corrects_closing_id == null ? null : Number(row.corrects_closing_id),
    correctionReason: row.correction_reason || null, superseded: row.superseded === true,
    businessDayStatus: row.business_day_status || 'open',
    closedAt: row.closed_at,
  };
  return enrichClosingDisplay(closing);
}

function denominationAmounts(counts = {}) {
  return Object.fromEntries(Object.entries(counts || {}).map(([denomination,quantity])=>[denomination,Number(denomination)*Number(quantity||0)]));
}

function enrichClosingDisplay(closing = {}) {
  return { ...closing,
    fullCountAmounts:denominationAmounts(closing.fullCounts),
    bankNoteAmounts:denominationAmounts(closing.bankNoteCounts),
    depositContributionCents:Number(closing.bankAmountCents||0)+Number(closing.looseChangeCents||0),
  };
}

function enrichFinalReport(report) {
  if (!report || typeof report !== 'object') return report;
  const closings=Array.isArray(report.closings)?report.closings.map(enrichClosingDisplay):[];
  return { ...report,closings,totalClosingDifferenceCents:closings.reduce((sum,item)=>sum+Number(item.differenceCents||0),0) };
}

function workflowDraftJson(row) {
  return row ? { id:row.id, workflowType:row.workflow_type, draftKey:row.draft_key, stage:row.stage,
    state:row.state||{}, revision:Number(row.revision), savedAt:row.updated_at } : null;
}

router.get('/workflow-drafts/:workflowType/:draftKey', async (req,res)=>{
  try {
    const branch=await resolveBranch(pool,req); const businessDate=resolveCashBusinessDate(req);
    const workflowType=normalizeWorkflowType(req.params.workflowType); const draftKey=normalizeDraftKey(req.params.draftKey);
    const result=await pool.query(`SELECT * FROM controlling.cash_workflow_drafts WHERE filiale_id=$1 AND business_date=$2 AND workflow_type=$3 AND draft_key=$4 AND status='active' ORDER BY updated_at DESC LIMIT 1`,[branch.id,businessDate,workflowType,draftKey]);
    return res.json({draft:workflowDraftJson(result.rows[0])});
  } catch(error){return res.status(error.statusCode||500).json({message:error.statusCode?error.message:'Entwurf konnte nicht geladen werden.'});}
});

router.put('/workflow-drafts/:workflowType/:draftKey', async (req,res)=>{
  const client=await pool.connect();
  try {
    await client.query('BEGIN');
    const branch=await resolveBranch(client,req); const businessDate=resolveCashBusinessDate(req);
    const workflowType=normalizeWorkflowType(req.params.workflowType); const draftKey=normalizeDraftKey(req.params.draftKey); const payload=normalizeDraftPayload(req.body);
    if(req.runtimeControl?.mode==='draining'&&payload.expectedRevision===0) throw Object.assign(new Error('Wartung wird vorbereitet. Es kann kein neuer Kassenprozess begonnen werden.'),{statusCode:503});
    await lockDayCloseInputs(client, branch.id);
    const dayStatus=await lockDraftBusinessDay(client,{branchId:branch.id,businessDate});
    if(dayStatus==='finalized') throw Object.assign(new Error('Dieser Geschäftstag ist bereits verbindlich abgeschlossen.'),{statusCode:409});
    const saved=await saveWorkflowDraftRevision(client,{branchId:branch.id,businessDate,workflowType,draftKey,stage:payload.stage,serializedState:payload.serialized,userId:req.user.id,expectedRevision:payload.expectedRevision});
    if(!saved.row) throw Object.assign(new Error('Der Entwurf wurde inzwischen auf einem anderen Gerät geändert. Bitte neu laden.'),{statusCode:409});
    await client.query('COMMIT');
    return res.json({draft:workflowDraftJson(saved.row)});
  } catch(error){await client.query('ROLLBACK').catch(()=>{}); return res.status(error.statusCode||500).json({message:error.statusCode?error.message:'Entwurf konnte nicht gespeichert werden.'});}
  finally {client.release();}
});

router.post('/workflow-drafts/:workflowType/:draftKey/close', async (req,res)=>{
  try {
    const branch=await resolveBranch(pool,req); const businessDate=resolveCashBusinessDate(req);
    const workflowType=normalizeWorkflowType(req.params.workflowType); const draftKey=normalizeDraftKey(req.params.draftKey); const payload=normalizeClosePayload(req.body);
    const result=await pool.query(`UPDATE controlling.cash_workflow_drafts SET status=$5,closed_at=NOW(),updated_at=NOW(),updated_by_user_id=$6,revision=revision+1 WHERE filiale_id=$1 AND business_date=$2 AND workflow_type=$3 AND draft_key=$4 AND status='active' AND revision=$7 RETURNING id,status,revision,closed_at`,[branch.id,businessDate,workflowType,draftKey,payload.status,req.user.id,payload.expectedRevision]);
    if(!result.rows[0]) throw Object.assign(new Error('Der Entwurf wurde inzwischen geändert oder bereits geschlossen. Bitte neu laden.'),{statusCode:409});
    return res.json({draft:{id:result.rows[0].id,status:result.rows[0].status,revision:Number(result.rows[0].revision),closedAt:result.rows[0].closed_at}});
  } catch(error){return res.status(error.statusCode||500).json({message:error.statusCode?error.message:'Entwurf konnte nicht geschlossen werden.'});}
});

router.post('/calculations/opening', async (req,res)=>{
  try {
    const branch=await resolveBranch(pool,req); const businessDate=resolveCashBusinessDate(req);
    const drawerNumber=Number(req.body?.drawerNumber);
    const previousClosing=[1,2].includes(drawerNumber)
      ? await loadImmediatePreviousClosing(pool,branch.id,drawerNumber,businessDate)
      : null;
    const calculation = openingPreview({ ...req.body,branchId:branch.id,drawerNumber,previousClosing });
    if (req.body?.checkCoinBalance === true && calculation.countedCents > 0 && [1,2].includes(drawerNumber)) {
      verifyPinProof(req.body?.proofToken, branch.id);
      calculation.coinWarning = evaluateOpeningCoins(req.body.counts, previousClosing);
    }
    return res.json({ calculation });
  } catch(error){return res.status(error.statusCode||400).json({message:error.message||'Die Einzählung konnte nicht berechnet werden.'});}
});

router.post('/calculations/closing', async (req,res)=>{
  try { return res.json({ calculation:closingPreview(req.body) }); }
  catch(error){return res.status(error.statusCode||400).json({message:error.message||'Die Kassenabrechnung konnte nicht berechnet werden.'});}
});

router.post('/calculations/safe-count', async (req,res)=>{
  try {
    const countType=validateSafeCountType(req.body?.countType); const branch=await resolveBranch(pool,req);
    const context=await loadSafeContext(pool,branch.id,countType,resolveCashBusinessDate(req));
    return res.json({ calculation:safePreview({ ...req.body,settings:context.settings }) });
  } catch(error){return res.status(error.statusCode||400).json({message:error.message||'Die Tresorzählung konnte nicht berechnet werden.'});}
});

router.post('/calculations/day-close', async (req,res)=>{
  try {
    let context;
    if (req.body?.demoContext && typeof req.body.demoContext === 'object') context=req.body.demoContext;
    else {
      const branch=await resolveBranch(pool,req); const businessDay=await ensureBusinessDayOpen(pool,branch.id,resolveCashBusinessDate(req));
      context=await loadBusinessDayCloseContext(pool,branch,businessDay);
    }
    return res.json({ calculation:dayClosePreview({ ...req.body,context }) });
  } catch(error){return res.status(error.statusCode||400).json({message:error.message||'Der Tagesabschluss konnte nicht berechnet werden.'});}
});

function openingJson(row) {
  return {
    id:Number(row.id), businessDate:row.business_date, drawerNumber:Number(row.drawer_number),
    employee:{ id:Number(row.employee_pin_id), name:row.employee_name },
    finalCounter:{ id:Number(row.final_counter_pin_id), name:row.final_counter_name },
    openingBalanceCents:Number(row.opening_balance_cents), openingDifferenceCents:Number(row.opening_difference_cents),
    lifecycleStatus:row.lifecycle_status || 'active', replacedByOpeningId:row.replaced_by_opening_id == null ? null : Number(row.replaced_by_opening_id),
    completedAt:row.completed_at, endedAt:row.ended_at || null,
  };
}

function safeCountJson(row) {
  return {
    id:Number(row.id), businessDate:row.business_date, countType:row.count_type,
    counter:{ id:Number(row.counter_pin_id), name:row.counter_name },
    recorder:{ id:Number(row.recorder_pin_id), name:row.recorder_name },
    participants:[
      { id:Number(row.counter_pin_id), name:row.counter_name, role:row.first_employee_role },
      { id:Number(row.recorder_pin_id), name:row.recorder_name, role:row.second_employee_role },
    ],
    mode:row.count_mode || 'full_count',
    previousCountId:row.previous_count_id == null ? null : Number(row.previous_count_id),
    previousEveningCountId:row.previous_evening_count_id == null ? null : Number(row.previous_evening_count_id),
    fixedDrawerCents:Number(row.fixed_drawer_cents || 0), littleBerthaCents:Number(row.little_bertha_cents || 0),
    looseMoneyCents:Number(row.loose_money_cents || 0), coinRollCounts:row.coin_roll_counts || {},
    rollTotalCents:Number(row.coin_roll_total_cents || 0), banknoteCounts:row.banknote_counts || {},
    banknoteTotalCents:Number(row.banknote_total_cents || 0),
    countedTotalCents:Number(row.counted_total_cents), differenceCents:row.eurocontrol_total_cents == null ? null : Number(row.difference_cents),
    eurocontrolTotalCents:row.eurocontrol_total_cents == null ? null : Number(row.eurocontrol_total_cents),
    effectiveTargetCents:row.effective_target_cents == null ? null : Number(row.effective_target_cents),
    denominationsCurrent:row.denominations_current !== false,
    handoverSubstitute:row.handover_substitute === true,
    status:row.status, completedAt:row.completed_at,
  };
}

async function loadHandoverMorning(client, branchId, businessDate) {
  const morning = await client.query(`SELECT c.counter_pin_id,c.recorder_pin_id,
        COALESCE(r.target_cents,c.eurocontrol_total_cents) AS target_cents
        FROM core.cash_safe_counts c LEFT JOIN core.cash_safe_difference_resolutions r ON r.safe_count_id=c.id
        WHERE c.branch_id=$1 AND c.business_date=$2 AND c.count_type='morning' AND c.status='completed'`, [branchId,businessDate]);
  return morning;
}

async function handoverLooseChange(client, branchId, businessDate) {
  const { rows:[row] } = await client.query(`SELECT COALESCE(SUM(loose_change_cents),0) AS cents
    FROM core.cash_drawer_closings
    WHERE branch_id=$1 AND business_date=$2 AND record_kind='original' AND status='closed'`, [branchId,businessDate]);
  return Number(row.cents);
}

async function loadSafeContext(client, branchId, countType, businessDate) {
  const settings = await client.query(`SELECT fixed_drawer_cents,little_bertha_cents FROM core.cash_safe_settings WHERE branch_id=$1`, [branchId]);
  if (!settings.rows[0]) throw Object.assign(new Error('Für diese Filiale ist noch kein Tresor-Standardbestand hinterlegt.'), { statusCode:409 });
  const previous = await client.query(`SELECT c.*,counter.display_name AS counter_name,recorder.display_name AS recorder_name,
    COALESCE(r.target_cents,c.eurocontrol_total_cents) AS effective_target_cents,
    COALESCE(r.actual_cents,c.counted_total_cents)=c.counted_total_cents AS denominations_current
    FROM core.cash_safe_counts c
    LEFT JOIN core.cash_safe_difference_resolutions r ON r.safe_count_id=c.id
    JOIN core.filiale_pins counter ON counter.id=c.counter_pin_id
    JOIN core.filiale_pins recorder ON recorder.id=c.recorder_pin_id
    WHERE c.branch_id=$1 AND c.count_type='closing'
      AND c.business_date<$2 AND c.status='completed'
      AND c.first_employee_role IS NOT NULL
      AND c.id=(
        SELECT (day.final_report->'finalSafeCount'->>'id')::bigint
        FROM core.cash_business_days day
        WHERE day.branch_id=$1 AND day.business_date<$2 AND day.status='finalized'
        ORDER BY day.business_date DESC LIMIT 1
      )
    ORDER BY c.business_date DESC,c.completed_at DESC,c.id DESC LIMIT 1`, [branchId,businessDate]);
  const existing = await client.query(`SELECT c.*,counter.display_name AS counter_name,recorder.display_name AS recorder_name
    FROM core.cash_safe_counts c
    JOIN core.filiale_pins counter ON counter.id=c.counter_pin_id
    JOIN core.filiale_pins recorder ON recorder.id=c.recorder_pin_id
    WHERE c.branch_id=$1 AND c.business_date=$2 AND c.count_type=$3
    ORDER BY c.completed_at DESC,c.id DESC LIMIT 1`, [branchId,businessDate,countType]);
  let handoverTargetCents = null;
  if (countType==='handover') {
    const morning = await loadHandoverMorning(client, branchId, businessDate);
    const openingTarget = morning.rows[0]?.target_cents ?? previous.rows[0]?.effective_target_cents;
    if (openingTarget != null) handoverTargetCents = Number(openingTarget) + await handoverLooseChange(client, branchId, businessDate);
  }
  return {
    settings:{ fixedDrawerCents:Number(settings.rows[0].fixed_drawer_cents), littleBerthaCents:Number(settings.rows[0].little_bertha_cents) },
    previousEvening:previous.rows[0] ? safeCountJson(previous.rows[0]) : null,
    handoverTargetCents,
    existingCount:existing.rows[0] ? safeCountJson(existing.rows[0]) : null,
  };
}

async function loadBusinessDayCloseContext(client, branch, businessDay) {
  const date = businessDay.business_date;
  const [settingsResult, baseSafeResult, finalSafeResult, safeChecksResult] = await Promise.all([
    client.query('SELECT standard_balance_cents FROM core.cash_safe_settings WHERE branch_id=$1', [branch.id]),
    client.query(`SELECT c.*,counter.display_name AS counter_name,recorder.display_name AS recorder_name,
      COALESCE(r.target_cents,c.eurocontrol_total_cents) AS effective_target_cents
      FROM core.cash_safe_counts c
      LEFT JOIN core.cash_safe_difference_resolutions r ON r.safe_count_id=c.id
      JOIN core.filiale_pins counter ON counter.id=c.counter_pin_id
      JOIN core.filiale_pins recorder ON recorder.id=c.recorder_pin_id
      WHERE c.branch_id=$1 AND ((c.business_date<$2 AND c.count_type='closing' AND EXISTS (
        SELECT 1 FROM core.cash_business_days d WHERE d.branch_id=c.branch_id AND d.business_date=c.business_date
          AND d.status='finalized' AND d.final_report->'finalSafeCount'->>'id'=c.id::text
      )) OR (c.business_date=$2 AND c.count_type='morning'))
      ORDER BY c.business_date DESC,c.completed_at DESC,c.id DESC LIMIT 1`, [branch.id,date]),
    client.query(`SELECT c.*,counter.display_name AS counter_name,recorder.display_name AS recorder_name
      FROM core.cash_safe_counts c
      JOIN core.filiale_pins counter ON counter.id=c.counter_pin_id
      JOIN core.filiale_pins recorder ON recorder.id=c.recorder_pin_id
      WHERE c.branch_id=$1 AND c.business_date=$2 AND c.count_type='closing' AND c.status='completed'
      ORDER BY c.completed_at DESC,c.id DESC LIMIT 1`, [branch.id,date]),
    client.query(`SELECT c.id,c.count_type,c.completed_at,c.difference_cents,r.resolved_at,
      (COALESCE(c.difference_cents<>0,false) AND c.eurocontrol_total_cents IS NOT NULL AND r.safe_count_id IS NULL) AS unresolved_difference
      FROM core.cash_safe_counts c LEFT JOIN core.cash_safe_difference_resolutions r ON r.safe_count_id=c.id
      WHERE c.branch_id=$1 AND c.business_date=$2 AND c.status='completed' AND c.count_type IN ('morning','handover')
      ORDER BY c.completed_at DESC,c.id DESC`, [branch.id,date]),
  ]);
  const baseSafe = baseSafeResult.rows[0] || null;
  const [closingResult, openingResult, looseResult, lastCashResult] = await Promise.all([
    client.query(`SELECT c.*,responsible.display_name AS responsible_employee_name,
        closer.display_name AS closed_by_name,day.status AS business_day_status,
        false AS superseded
      FROM core.cash_drawer_closings c
      JOIN core.filiale_pins responsible ON responsible.id=c.employee_pin_id
      LEFT JOIN core.filiale_pins closer ON closer.id=COALESCE(c.closed_by_pin_id,c.employee_pin_id)
      LEFT JOIN core.cash_business_days day ON day.branch_id=c.branch_id AND day.business_date=c.business_date
      WHERE c.branch_id=$1 AND c.business_date=$2
        AND NOT EXISTS (SELECT 1 FROM core.cash_drawer_closings newer WHERE newer.corrects_closing_id=c.id)
      ORDER BY c.closed_at,c.id`, [branch.id,date]),
    client.query(`SELECT o.*,employee.display_name AS employee_name,final_counter.display_name AS final_counter_name
      FROM core.cash_drawer_opening_counts o
      JOIN core.filiale_pins employee ON employee.id=o.employee_pin_id
      JOIN core.filiale_pins final_counter ON final_counter.id=o.final_counter_pin_id
      WHERE o.branch_id=$1 AND o.business_date=$2
      ORDER BY o.completed_at,o.id`, [branch.id,date]),
    client.query(`SELECT COALESCE(SUM(c.loose_change_cents),0)::bigint AS total
      FROM core.cash_drawer_closings c
      WHERE c.branch_id=$1 AND c.business_date=$2 AND c.record_kind='original'
        AND ($3::timestamptz IS NULL OR c.closed_at>$3::timestamptz)`, [branch.id,date,baseSafe?.completed_at || null]),
    client.query(`SELECT MAX(closed_at) AS latest FROM core.cash_drawer_closings
      WHERE branch_id=$1 AND business_date=$2 AND record_kind='original'`, [branch.id,date]),
  ]);
  const settings = settingsResult.rows[0];
  if (!settings) throw Object.assign(new Error('Für diese Filiale ist kein Tresor-Standardbestand hinterlegt.'), { statusCode:409 });
  const finalSafeRow = finalSafeResult.rows[0] || null;
  const closings = closingResult.rows.map(closingJson);
  const openings = openingResult.rows.map(openingJson);
  const standardBalanceCents = Number(settings.standard_balance_cents);
  const totals = calculateBusinessDayTotals({
    closings,
    standardBalanceCents,
    baseSafeCountCents:baseSafe?.effective_target_cents == null ? standardBalanceCents : Number(baseSafe.effective_target_cents),
    looseAfterBaseCents:Number(looseResult.rows[0]?.total || 0),
  });
  const latestCashAt = lastCashResult.rows[0]?.latest || null;
  const finalSafeCount = finalSafeRow ? safeCountJson(finalSafeRow) : null;
  return {
    branch:branch.name, businessDate:date, businessDayStatus:businessDay.status,
    dayRevision: dayCloseRevision([branch.id, date, settings, baseSafe, safeChecksResult.rows, closings, openings, totals, latestCashAt]),
    closings, openings,
    missingSafeChecks:missingSafeChecks(safeChecksResult.rows),
    openSafeDifference:safeChecksResult.rows.some(row => row.unresolved_difference),
    activeOpenings:openings.filter((item)=>item.lifecycleStatus==='active'),
    replacedOpenings:openings.filter((item)=>item.lifecycleStatus==='replaced'),
    baseSafeCount:baseSafe ? safeCountJson(baseSafe) : null,
    finalSafeCount,
    finalSafeCountIsCurrent:Boolean(finalSafeCount && (!latestCashAt || new Date(finalSafeCount.completedAt)>=new Date(latestCashAt))),
    latestCashAt,
    totals:{ ...totals, safeReferenceAvailable:baseSafe?.effective_target_cents != null },
  };
}

router.get('/branches', async (req, res) => {
  try {
    if (!canUseCashModule(req.user)) return res.status(403).json({ message: 'Die Tageskassenabrechnung ist für diesen Benutzer nicht freigegeben.' });
    const assigned = String(req.user?.filiale || '').trim();
    if (isCentralRole(req.user?.role) && assigned.toLowerCase() === 'alle') {
      const result = await pool.query(`SELECT id,name FROM public.filialen
        WHERE aktiv=true AND LOWER(name)<>'alle' ORDER BY ${branchOrderSql('name')}`);
      return res.json({ branches: result.rows.map((row) => ({ id: Number(row.id), name: row.name })) });
    }
    const branch = await resolveBranch(pool, req);
    return res.json({ branches: [{ id: Number(branch.id), name: branch.name }] });
  } catch (error) {
    console.error('GET /api/tageskasse/branches Fehler:', error);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Filialen konnten nicht geladen werden.' });
  }
});

router.get('/employees', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const result = await pool.query(`SELECT id,display_name,filiale_id FROM core.filiale_pins
      WHERE is_active=true ORDER BY LOWER(display_name),id`);
    return res.json({ employees: visibleCashEmployees(result.rows, branch.id)
      .map((row)=>({ id:Number(row.id), name:row.display_name })) });
  } catch (error) {
    console.error('GET /api/tageskasse/employees Fehler:', error);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Mitarbeiter konnten nicht geladen werden.' });
  }
});

router.get('/safe-counts/pending', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);

    res.set({
      'Content-Type': 'application/x-ndjson; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      'X-Accel-Buffering': 'no',
    });
    res.flushHeaders();

    let timer;
    let closed = false;
    let refreshPending = false;
    let refreshing = false;
    const heartbeat = setInterval(() => res.write('\n'), 25_000);
    const refresh = async () => {
      if (closed) return;
      if (refreshing) {
        refreshPending = true;
        return;
      }
      refreshing = true;
      clearTimeout(timer);
      try {
        const { rows: [status] } = await pool.query(`WITH berlin_clock AS (
          SELECT statement_timestamp() AT TIME ZONE 'Europe/Berlin' AS local_time
        )
        SELECT ARRAY(
          SELECT required.count_type
          FROM core.cash_safe_settings settings
          CROSS JOIN (VALUES ('morning', 1), ('handover', 2)) AS required(count_type, position)
          WHERE settings.branch_id=$1
          AND NOT EXISTS (
            SELECT 1 FROM core.cash_safe_counts c
            WHERE c.branch_id=$1 AND c.business_date=local_time::date AND c.count_type=required.count_type AND c.status='completed'
          )
          AND EXISTS (
            SELECT 1 FROM core.cash_drawer_opening_counts o
            WHERE o.branch_id=$1 AND o.business_date=local_time::date
          )
          AND (required.count_type='morning' OR local_time::time >= TIME '12:00')
          ORDER BY required.position
        ) AS pending,
        CEIL(EXTRACT(EPOCH FROM (
          ((local_time::date + CASE WHEN local_time::time < TIME '12:00'
            THEN INTERVAL '12 hours' ELSE INTERVAL '1 day' END) AT TIME ZONE 'Europe/Berlin')
          - statement_timestamp()
        )) * 1000)::integer AS next_update_ms
        FROM berlin_clock`, [branch.id]);
        if (!closed) {
          const payload = req.query.includeBank === 'true'
            ? { pending:status.pending, safeBags:await pendingSafeBagDays(pool, branch.id) }
            : status.pending;
          if (closed) return;
          res.write(JSON.stringify(payload) + '\n');
          timer = setTimeout(refresh, Math.max(1, status.next_update_ms));
        }
      } catch (error) {
        console.error('[SAFE_COUNT_STATUS_ERROR]', error?.code || error?.message);
        res.end();
      } finally {
        refreshing = false;
        if (refreshPending) {
          refreshPending = false;
          if (!res.writableEnded) void refresh();
        }
      }
    };

    res.once('close', () => {
      closed = true;
      clearTimeout(timer);
      clearInterval(heartbeat);
      safeCheckChanges.off(branch.id, refresh);
    });
    safeCheckChanges.on(branch.id, refresh);
    await refresh();
  } catch (error) {
    if (res.headersSent) return res.end();
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Tresorstatus konnte nicht geladen werden.' });
  }
});

router.get('/safe-counts/latest-rolls', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  try {
    const branch = await resolveBranch(pool, req);
    const { rows } = await pool.query(`SELECT counts FROM (
        SELECT NULLIF(coin_roll_counts,'{}'::jsonb) AS counts,business_date,completed_at AS measured_at
        FROM core.cash_safe_counts WHERE branch_id=$1 AND status='completed'
        UNION ALL
        SELECT count_details->'coinRollCounts',business_date,counted_at FROM core.cash_coin_pickups
        WHERE branch_id=$1 AND counted_total_cents=expected_total_cents
      ) snapshots ORDER BY business_date DESC, measured_at DESC LIMIT 1`, [branch.id]);
    return res.json({ counts: rows[0]?.counts ?? null });
  } catch (error) {
    console.error('GET /api/tageskasse/safe-counts/latest-rolls Fehler:', error.code || error.statusCode);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Rollengeldbestand konnte nicht geladen werden.' });
  }
});

router.get('/safe-counts/context', async (req, res) => {
  try {
    let countType;
    try { countType = validateSafeCountType(req.query?.type); }
    catch (validationError) { throw Object.assign(validationError, { statusCode:400 }); }
    const branch = await resolveBranch(pool, req);
    const requestedDate = resolveCashBusinessDate(req);
    const businessDay = await ensureBusinessDayOpen(pool, branch.id, requestedDate);
    const context = await loadSafeContext(pool, branch.id, countType, requestedDate);
    return res.json({ branch:branch.name, countType, context:{ ...context, businessDate:businessDay.business_date } });
  } catch (error) {
    console.error('GET /api/tageskasse/safe-counts/context Fehler:', error);
    return res.status(error.statusCode || 500).json({ message:error.statusCode ? error.message : 'Tresorkontext konnte nicht geladen werden.' });
  }
});

router.get('/safe-counts', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const businessDate = resolveCashBusinessDate(req);
    const result = await pool.query(`SELECT c.*,counter.display_name AS counter_name,recorder.display_name AS recorder_name
      FROM core.cash_safe_counts c
      JOIN core.filiale_pins counter ON counter.id=c.counter_pin_id
      JOIN core.filiale_pins recorder ON recorder.id=c.recorder_pin_id
      WHERE c.branch_id=$1 AND c.business_date=$2
      ORDER BY c.completed_at,c.id`, [branch.id,businessDate]);
    return res.json({ branch:branch.name, counts:result.rows.map(safeCountJson) });
  } catch (error) {
    console.error('GET /api/tageskasse/safe-counts Fehler:', error);
    return res.status(error.statusCode || 500).json({ message:error.statusCode ? error.message : 'Tresorzählungen konnten nicht geladen werden.' });
  }
});

router.post('/safe-counts', async (req, res) => {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const branch = await resolveBranch(client, req);
    const businessDate = resolveCashBusinessDate(req);
    let countType;
    try {
      countType = validateSafeCountType(req.body?.countType);
    } catch (validationError) {
      throw Object.assign(validationError, { statusCode:400 });
    }
    if (countType === 'closing' && req.body?.dayCloseWorkflow !== true) {
      throw Object.assign(new Error('Die Abendzählung ist ausschließlich in der Tagesabrechnung möglich.'), { statusCode:400 });
    }
    await lockDayCloseInputs(client, branch.id);
    const day = await ensureBusinessDayOpen(client, branch.id, businessDate);
    if (countType === 'closing') {
      await req.revalidateAuth(client);
      const snapshot = await loadBusinessDayCloseContext(client, branch, day);
      assertDayCloseRevision(snapshot, req.body?.dayRevision);
      if (String(snapshot.finalSafeCount?.id ?? '') !== String(req.body?.previousSafeCountId ?? '')) throw dayCloseChanged();
    }
    const counterToken = countType === 'handover' ? req.body?.handoverFromProofToken : req.body?.counterProofToken;
    const recorderToken = countType === 'handover' ? req.body?.handoverToProofToken : req.body?.recorderProofToken;
    const counterPinId = verifyPinProof(counterToken, branch.id);
    const recorderPinId = verifyPinProof(recorderToken, branch.id);
    if (counterPinId === recorderPinId) throw Object.assign(new Error('Zählende und eingebende Person müssen zwei unterschiedliche Mitarbeiter sein.'), { statusCode:400 });
    const employees = await client.query(`SELECT id,display_name FROM core.filiale_pins WHERE id=ANY($1::bigint[]) AND is_active=true`, [[counterPinId,recorderPinId]]);
    const employeeById = new Map(employees.rows.map((row)=>[Number(row.id),row]));
    if (!employeeById.has(counterPinId) || !employeeById.has(recorderPinId)) throw Object.assign(new Error('Mindestens eine bestätigte Person ist nicht mehr aktiv.'), { statusCode:409 });
    const context = await loadSafeContext(client, branch.id, countType, businessDate);
    const repeatClosing = countType === 'closing' && context.existingCount && req.body?.repeatClosingConfirmed === true;
    if (context.existingCount && !repeatClosing) throw Object.assign(new Error('Diese Tresorzählung wurde für heute bereits verbindlich abgeschlossen.'), { statusCode:409 });
    let validated;
    try {
      validated = validateSafeCountPayload(req.body, context.settings);
    } catch (validationError) {
      throw Object.assign(validationError, { statusCode:400 });
    }
    let figures = validated.result;
    let previousEveningCountId = null;
    let previousCountId = repeatClosing ? context.existingCount.id : null;
    if (validated.mode === 'confirmation') {
      const previous = context.previousEvening;
      if (!previous || !previous.denominationsCurrent || Number(previous.id) !== Number(req.body?.previousEveningCountId)) {
        throw Object.assign(new Error('Die bestätigte Schlusszählung des Vortags wurde nicht gefunden.'), { statusCode:409 });
      }
      previousEveningCountId = previous.id;
      previousCountId = previous.id;
      figures = {
        fixedDrawerCents:previous.fixedDrawerCents, littleBerthaCents:previous.littleBerthaCents,
        looseMoneyCents:previous.looseMoneyCents, coinRollCounts:previous.coinRollCounts,
        rollTotalCents:previous.rollTotalCents, banknoteCounts:previous.banknoteCounts,
        banknoteTotalCents:previous.banknoteTotalCents, countedTotalCents:previous.countedTotalCents,
      };
    }
    const labels = participantLabels(countType);
    let handoverSubstitute = null;
    if (countType === 'handover') {
      const morning = await loadHandoverMorning(client, branch.id, businessDate);
      if (morning.rows[0]) {
        const { counter_pin_id, recorder_pin_id } = morning.rows[0];
        handoverSubstitute = ![Number(counter_pin_id), Number(recorder_pin_id)].includes(counterPinId);
      }
    }
    if (handoverSubstitute && req.body?.confirmHandoverSubstitute !== true) {
      await client.query('ROLLBACK');
      return res.status(409).json({
        code:'SAFE_HANDOVER_SUBSTITUTE_CONFIRMATION_REQUIRED',
        message:'Die übergebende Person hat bei der Morgenzählung nicht mitgezählt. Eine Ersatzübergabe wird im Protokoll vermerkt.',
      });
    }
    const target = countType === 'closing' ? validated.eurocontrolTotalCents
      : countType === 'handover' ? context.handoverTargetCents : context.previousEvening?.effectiveTargetCents ?? null;
    const difference = target === null ? null : figures.countedTotalCents - target;
    const result = await client.query(`INSERT INTO core.cash_safe_counts
      (branch_id,count_type,counter_pin_id,recorder_pin_id,previous_count_id,standard_balance_cents,
       base_balance_cents,added_loose_change_cents,balance_before_skim_cents,skimmed_cents,
       expected_balance_cents,counted_total_cents,difference_cents,denomination_counts,created_by_user_id,
       count_mode,previous_evening_count_id,fixed_drawer_cents,little_bertha_cents,loose_money_cents,
       coin_roll_counts,coin_roll_total_cents,banknote_counts,banknote_total_cents,eurocontrol_total_cents,
       first_employee_role,second_employee_role,business_date,handover_substitute,completed_at)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb,$15,$16,$17,$18,$19,$20,$21::jsonb,$22,$23::jsonb,$24,$25,$26,$27,$28,$29,clock_timestamp())
      RETURNING id,business_date,completed_at`, [
      branch.id,countType,counterPinId,recorderPinId,previousCountId,
      figures.fixedDrawerCents + figures.littleBerthaCents,figures.countedTotalCents,figures.looseMoneyCents,
      figures.countedTotalCents,0,target ?? figures.countedTotalCents,
      figures.countedTotalCents,difference ?? 0,JSON.stringify({ rolls:figures.coinRollCounts, notes:figures.banknoteCounts }),req.user.id,
      validated.mode,previousEveningCountId,figures.fixedDrawerCents,figures.littleBerthaCents,figures.looseMoneyCents,
      JSON.stringify(figures.coinRollCounts),figures.rollTotalCents,JSON.stringify(figures.banknoteCounts),
      figures.banknoteTotalCents,target,labels[0],labels[1],businessDate,handoverSubstitute,
    ]);
    await client.query('COMMIT');
    notifySafeCheckChanged(branch.id, businessDate);
    if (countType !== 'closing' && difference) notifySafeDifferences(branch.id);
    return res.status(201).json({ safeCount:{
      id:Number(result.rows[0].id), businessDate:result.rows[0].business_date, completedAt:result.rows[0].completed_at,
      branch:branch.name, countType, counter:{id:counterPinId,name:employeeById.get(counterPinId).display_name},
      recorder:{id:recorderPinId,name:employeeById.get(recorderPinId).display_name},
      participants:[
        {id:counterPinId,name:employeeById.get(counterPinId).display_name,role:labels[0]},
        {id:recorderPinId,name:employeeById.get(recorderPinId).display_name,role:labels[1]},
      ],
      mode:validated.mode,previousEveningCountId,...figures,
      handoverSubstitute:handoverSubstitute === true,
      eurocontrolTotalCents:target,differenceCents:difference,status:'completed',
    } });
  } catch (error) {
    await client.query('ROLLBACK').catch(()=>{});
    console.error('POST /api/tageskasse/safe-counts Fehler:', error);
    const duplicate = error.code === '23505' && String(error.constraint || '').includes('cash_safe_counts_slot');
    return res.status(duplicate ? 409 : (error.statusCode || 500)).json({
      message:duplicate ? 'Diese Tresorzählung wurde für heute bereits abgeschlossen.' : (error.statusCode ? error.message : 'Die Tresorzählung konnte nicht gespeichert werden.'),
      ...(error.code === 'DAY_CLOSE_CHANGED' && { code: error.code }),
    });
  } finally { client.release(); }
});

router.get('/day-close/rollout', (req, res) => {
  res.set('Cache-Control', 'no-store');
  if (!canUseCashModule(req.user)) return res.sendStatus(403);
  return res.json(dayCloseRollout(req.user));
});

router.get('/day-close/context', async (req, res) => {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const branch = await resolveBranch(client, req);
    const businessDate = resolveCashBusinessDate(req);
    await lockDayCloseInputs(client, branch.id);
    const businessDay = await ensureBusinessDayOpen(client, branch.id, businessDate);
    const context = await loadBusinessDayCloseContext(client, branch, businessDay);
    await client.query('COMMIT');
    return res.json({ context });
  } catch (error) {
    await client.query('ROLLBACK').catch(()=>{});
    console.error('GET /api/tageskasse/day-close/context Fehler:', error);
    return res.status(error.statusCode || 500).json({ message:error.statusCode ? error.message : 'Der Tagesabschluss konnte nicht vorbereitet werden.' });
  } finally { client.release(); }
});

router.post('/day-close/finalize', async (req, res) => {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const branch = await resolveBranch(client, req);
    const businessDate = resolveCashBusinessDate(req);
    // All participating writers take the branch lock before any row locks.
    await lockDayCloseInputs(client, branch.id);
    const businessDay = await ensureBusinessDay(client, branch.id, businessDate);
    const lockedDay = await client.query('SELECT * FROM core.cash_business_days WHERE id=$1 FOR UPDATE', [businessDay.id]);
    const assertUnexpired = await req.revalidateAuth(client);
    if (lockedDay.rows[0].status !== 'open') {
      const existingReport = lockedDay.rows[0].final_report;
      if (!matchesCompletedFinalization(existingReport, req.body || {})) {
        throw Object.assign(new Error('Dieser Geschäftstag wurde bereits verbindlich abgeschlossen.'), { statusCode:409 });
      }
      assertUnexpired();
      await client.query('COMMIT');
      return res.json({ report:existingReport, alreadyFinalized:true });
    }
    const context = await loadBusinessDayCloseContext(client, branch, lockedDay.rows[0]);
    assertDayCloseRevision(context, req.body?.dayRevision);
    try { validateBusinessDayFinalization(req.body || {}, context); }
    catch (validationError) { throw Object.assign(validationError, { statusCode:400 }); }
    let metadata;
    try { metadata = normalizeV2FinalizationMetadata(req.body || {}); }
    catch (validationError) { throw Object.assign(validationError, { statusCode:400 }); }
    const expectedSafe = context.totals.safeReferenceAvailable ? context.totals.expectedSafeBalanceCents : null;
    const closeException = normalizeCloseException(context.missingSafeChecks, req.body?.closeException,
      context.finalSafeCount, expectedSafe, context.openSafeDifference);
    if (metadata.workflowVersion !== 'v2') {
      throw Object.assign(new Error('Der Tagesabschluss benötigt zwei persönliche PIN-Freigaben.'), { statusCode:409 });
    }
    await verifyDayCloseDraft(client, {
      branchId: branch.id, businessDate, userId: req.user.id, revision: req.body?.draftRevision,
      context, metrics: metadata.dailyMetrics,
    });
    assertPlausibleDailyRevenue(metadata.dailyMetrics);
    let approvals = [];
    if (metadata.workflowVersion === 'v2') {
      const approvalPinIds = metadata.approvalProofTokens.map((token) => verifyPinProof(token, branch.id));
      if (new Set(approvalPinIds).size !== 2) {
        throw Object.assign(new Error('Der V2-Abschluss muss von zwei unterschiedlichen Personen bestätigt werden.'), { statusCode:400 });
      }
      const approvalRows = await client.query(`SELECT id,display_name FROM core.filiale_pins
        WHERE id=ANY($1::bigint[]) AND is_active=true`, [approvalPinIds]);
      const approvalById = new Map(approvalRows.rows.map((row) => [Number(row.id), row.display_name]));
      if (approvalById.size !== 2) {
        throw Object.assign(new Error('Mindestens eine bestätigte Person ist nicht mehr aktiv.'), { statusCode:409 });
      }
      approvals = approvalPinIds.map((id) => ({ id, name:approvalById.get(id) }));
    }
    const finalizedAt = new Date().toISOString();
    const eurocontrolCashTotalCents = metadata.dailyMetrics?.eurocontrolBankCents ?? req.body.eurocontrolCashTotalCents;
    const babReport = buildBabReport(context.totals, eurocontrolCashTotalCents);
    const depositSafeOpened = req.body?.depositSafeOpened === true;
    let safeBagControl;
    if (req.body?.safeBagBanknoteCounts !== undefined) {
      if (!depositSafeOpened) throw problem('Eine bestätigte SafeBag-Kontrolle setzt den Zugriff auf den SafeBag voraus.', 409);
      safeBagControl = bankReleaseDetails({ access:false, bookedCents:babReport.bookedCents }, {
        banknoteCounts:req.body.safeBagBanknoteCounts,
      }, req.user);
    } else if (depositSafeOpened && (req.body?.physicalBanknoteCounts == null
      || banknoteTotal(req.body.physicalBanknoteCounts) !== babReport.bookedCents)) {
      throw problem('Die eingegebene Stückelung stimmt nicht mit dem gebuchten BaB überein.', 409);
    }
    const report = {
      branch:branch.name, businessDate:context.businessDate, finalizedAt,
      depositSafeOpened,
      safeBagControl,
      workflowVersion:metadata.workflowVersion,
      dailyMetrics:metadata.dailyMetrics,
      babReconciliation:null,
      babReport,
      approvals,
      closeException,
      totals:context.totals,
      closings:context.closings,
      replacedOpenings:context.replacedOpenings,
      finalSafeCount:context.finalSafeCount,
      eurocontrolCashTotalCents:babReport.eurocontrolTargetCents,
      looseChangePayoutConfirmed:context.totals.looseChangePayoutCents === 0 || req.body.looseChangePayoutConfirmed === true,
      additionalSafeSkimConfirmed:context.totals.additionalSafeSkimCents === 0 || req.body.additionalSafeSkimConfirmed === true,
      bankPayoutConfirmed:true, safeBagConfirmed:true,
    };
    const result = await client.query(`UPDATE core.cash_business_days
      SET status='finalized',finalized_at=$1,finalized_by_user_id=$2,final_report=$3::jsonb,close_exception=$5::jsonb
      WHERE id=$4 AND status='open'
      RETURNING id,business_date,status,finalized_at,final_report`, [finalizedAt,req.user.id,JSON.stringify(report),businessDay.id,closeException]);
    if (!result.rows[0]) throw Object.assign(new Error('Der Geschäftstag wurde zwischenzeitlich bereits abgeschlossen.'), { statusCode:409 });
    await completeBusinessDayDrafts(client, {
      branchId:branch.id,
      businessDate,
      userId:req.user.id,
    });
    assertUnexpired();
    await client.query('COMMIT');
    safeCheckChanges.emit(branch.id);
    notifySafeDifferences(branch.id);
    return res.status(201).json({ report:result.rows[0].final_report });
  } catch (error) {
    await client.query('ROLLBACK').catch(()=>{});
    console.error('POST /api/tageskasse/day-close/finalize Fehler:', error);
    return res.status(error.statusCode || 500).json({
      message:error.statusCode ? error.message : 'Der Geschäftstag konnte nicht abgeschlossen werden.',
      ...(error.code === 'DAY_CLOSE_CHANGED' && { code: error.code }),
    });
  } finally { client.release(); }
});

router.get('/deposit-receipts/open', async (req, res) => {
  try {
    if (!canUseCashModule(req.user)) {
      return res.status(403).json({ message:'Die Tageskassenabrechnung ist für diesen Benutzer nicht freigegeben.' });
    }
    const branch = await resolveBranch(pool, req);
    const result = await pool.query(`SELECT day.id,
        TO_CHAR(day.business_date,'YYYY-MM-DD') AS business_date,
        ${receiptExpectedCents} AS expected_deposit_cents,COALESCE(${pendingSafeBagControl},false) AS safe_bag_pending
      FROM core.cash_business_days day ${safeBagReleaseJoin}
      WHERE day.branch_id=$1 AND day.status='finalized'
        AND ${receiptExpectedCents}>0
        AND NOT EXISTS (
          SELECT 1 FROM core.cash_deposit_receipt_business_days link
          WHERE link.business_day_id=day.id
        )
      ORDER BY day.business_date,day.id`, [branch.id]);
    return res.json({
      branch:branch.name,
      closings:result.rows.map((row) => ({
        id:Number(row.id),
        dayId:String(row.id),
        safeBagPending:row.safe_bag_pending,
        businessDate:row.business_date,
        expectedDepositCents:Number(row.expected_deposit_cents),
      })),
    });
  } catch (error) {
    console.error('GET /api/tageskasse/deposit-receipts/open Fehler:', error);
    return res.status(error.statusCode || 500).json({
      message:error.statusCode ? error.message : 'Offene Einzahlungsbelege konnten nicht geladen werden.',
    });
  }
});

async function insertReceipt(client, branch, values, employee, secondEmployee) {
    const result = await client.query(`INSERT INTO core.cash_deposit_receipts
      (branch_id,deposit_date,deposit_time,transaction_number,terminal_number,purpose,
       banknote_counts,receipt_total_cents,ocr_confidence,archive_mode,
       confirmed_by_pin_id,confirmed_by_name,second_confirmed_by_pin_id,second_confirmed_by_name,image_retained)
      VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9,'manual_onedrive',$10,$11,$12,$13,false)
      RETURNING id,deposit_date,deposit_time,transaction_number,terminal_number,purpose,
        banknote_counts,receipt_total_cents,ocr_confidence,archive_mode,
        confirmed_by_name,second_confirmed_by_name,confirmed_at,image_retained`, [
      branch.id,
      values.depositDate,
      values.depositTime,
      values.transactionNumber,
      values.terminalNumber,
      values.purpose,
      JSON.stringify(values.banknoteCounts),
      values.receiptTotalCents,
      values.ocrConfidence,
      employee.id,
      employee.name,
      secondEmployee.id,
      secondEmployee.name,
    ]);
    return result.rows[0];
}

router.post('/deposit-receipts/confirm', async (req, res) => {
  if (!canUseCashModule(req.user)) {
    return res.status(403).json({ message:'Die Tageskassenabrechnung ist für diesen Benutzer nicht freigegeben.' });
  }
  const ids = receiptBusinessDayIds(req.body?.closingIds);
  const validation = validateDepositReceipt(req.body || {});
  if (!ids) validation.errors.unshift('Mindestens ein gültiger Tagesabschluss muss ausgewählt werden.');
  if (!/^\d{4}$/.test(String(req.body?.pin || '')) || !/^\d{4}$/.test(String(req.body?.secondPin || ''))) {
    validation.errors.push('Bitte beide persönlichen PINs eingeben.');
  }
  if (validation.errors.length) return res.status(400).json({ message:validation.errors.join(' ') });
  if (!consumePinAttempt(req)) return res.status(429).json({ message:'Zu viele PIN-Versuche. Bitte 15 Minuten warten.' });

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const branch = await resolveBranch(client, req);
    const employee = await verifyReceiptEmployee(client, req.body?.pin);
    const secondEmployee = await verifyReceiptEmployee(client, req.body?.secondPin);
    if (employee.id === secondEmployee.id) {
      throw Object.assign(new Error('Es müssen zwei unterschiedliche Personen bestätigen.'), { statusCode:400 });
    }
    const days = await client.query(`SELECT day.id,
        TO_CHAR(day.business_date,'YYYY-MM-DD') AS business_date,
        ${receiptExpectedCents} AS expected_deposit_cents
      FROM core.cash_business_days day
      WHERE day.id=ANY($1::bigint[]) AND day.branch_id=$2 AND day.status='finalized'
      ORDER BY day.business_date,day.id FOR UPDATE`, [ids,branch.id]);
    if (days.rows.length !== ids.length) {
      throw Object.assign(new Error('Mindestens ein ausgewählter Tagesabschluss ist nicht verfügbar.'), { statusCode:409 });
    }
    const linked = await client.query(`SELECT business_day_id
      FROM core.cash_deposit_receipt_business_days
      WHERE business_day_id=ANY($1::bigint[])`, [ids]);
    if (linked.rowCount) {
      throw Object.assign(new Error('Mindestens ein Tagesabschluss besitzt bereits einen Einzahlungsbeleg.'), { statusCode:409 });
    }
    const expectedTotalCents = days.rows.reduce((sum, row) => sum + Number(row.expected_deposit_cents), 0);
    if (expectedTotalCents !== validation.normalized.receiptTotalCents) {
      throw Object.assign(new Error('Belegsumme und ausgewählte Tagesabschlüsse stimmen nicht überein.'), { statusCode:409 });
    }
    const { rows:pending } = await client.query(`SELECT day.id::text AS id
      FROM core.cash_business_days day ${safeBagReleaseJoin}
      WHERE day.id=ANY($1::bigint[]) AND ${pendingSafeBagControl}`, [ids]);
    const blindDays = blindDepositDays(pending.map((row) => row.id), req.body?.blindSafeBagDayIds);
    const receipt = await insertReceipt(client, branch, validation.normalized, employee, secondEmployee);
    for (const id of ids) {
      await client.query(`INSERT INTO core.cash_deposit_receipt_business_days (receipt_id,business_day_id)
        VALUES ($1,$2)`, [receipt.id,id]);
    }
    for (const dayId of blindDays) {
      await client.query(`INSERT INTO core.cash_safe_bag_blind_deposits
        (business_day_id,receipt_id,recorded_by_user_id) VALUES ($1,$2,$3)`, [dayId,receipt.id,req.user.id]);
    }
    await client.query(`UPDATE core.filiale_pins
      SET failed_attempts=0,locked_until=NULL,last_failed_at=NULL,last_used_at=NOW()
      WHERE id=ANY($1::bigint[])`, [[employee.id,secondEmployee.id]]);
    await client.query('COMMIT');
    clearPinAttempts(req);
    if (blindDays.length) safeCheckChanges.emit(branch.id);
    return res.status(201).json({
      receipt:receipt,
      closings:days.rows.map((row) => ({
        id:Number(row.id),
        businessDate:row.business_date,
        expectedDepositCents:Number(row.expected_deposit_cents),
      })),
    });
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    if (error?.code === '23505') return res.status(409).json({ message:'Dieser Beleg wurde bereits erfasst.' });
    console.error('POST /api/tageskasse/deposit-receipts/confirm Fehler:', error);
    return res.status(error.statusCode || 500).json({
      message:error.statusCode ? error.message : 'Einzahlungsbeleg konnte nicht gespeichert werden.',
    });
  } finally { client.release(); }
});

router.get('/business-days', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const result = await pool.query(`SELECT day.business_date,day.status,day.finalized_at,day.final_report,
        EXISTS (SELECT 1 FROM core.cash_deposit_receipt_business_days link
          WHERE link.business_day_id=day.id) AS receipt_verified
      FROM core.cash_business_days day WHERE day.branch_id=$1 AND day.status='finalized'
      ORDER BY day.business_date DESC LIMIT 120`, [branch.id]);
    return res.json({ days:result.rows.map((row)=>({
      businessDate:row.business_date,status:row.status,finalizedAt:row.finalized_at,
      totals:row.final_report?.totals || {}, babReport:row.final_report?.babReport || null,
      closingCount:Array.isArray(row.final_report?.closings) ? row.final_report.closings.length : 0,
      receiptVerified:row.receipt_verified === true,
      closeException:row.final_report?.closeException ?? null,
    })) });
  } catch (error) {
    console.error('GET /api/tageskasse/business-days Fehler:', error);
    return res.status(error.statusCode || 500).json({ message:error.statusCode ? error.message : 'Abgeschlossene Geschäftstage konnten nicht geladen werden.' });
  }
});

router.get('/business-days/:date', async (req, res) => {
  try {
    const businessDate = String(req.params.date || '');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(businessDate)) return res.status(400).json({ message:'Das Datum ist ungültig.' });
    const branch = await resolveBranch(pool, req);
    const result = await pool.query(`SELECT day.final_report,receipt.id AS receipt_id,blind.created_at AS safe_bag_blind_at,
        correction.revenue_cents,correction.customer_count,correction.average_receipt_cents,
        TO_CHAR(receipt.deposit_date,'YYYY-MM-DD') AS receipt_deposit_date,
        TO_CHAR(receipt.deposit_time,'HH24:MI') AS receipt_deposit_time,
        receipt.transaction_number AS receipt_transaction_number,
        receipt.terminal_number AS receipt_terminal_number,
        receipt.receipt_total_cents,receipt.confirmed_by_pin_id,
        receipt.confirmed_by_name,receipt.second_confirmed_by_pin_id,receipt.second_confirmed_by_name,receipt.confirmed_at
      FROM core.cash_business_days day
      LEFT JOIN controlling.final_sales_corrections correction ON correction.business_day_id=day.id
      LEFT JOIN core.cash_deposit_receipt_business_days link ON link.business_day_id=day.id
      LEFT JOIN core.cash_deposit_receipts receipt ON receipt.id=link.receipt_id
      LEFT JOIN core.cash_safe_bag_blind_deposits blind ON blind.business_day_id=day.id AND blind.receipt_id=receipt.id
      WHERE day.branch_id=$1 AND day.business_date=$2 AND day.status='finalized'`, [branch.id,businessDate]);
    if (!result.rows[0]) return res.status(404).json({ message:'Für dieses Datum wurde kein abgeschlossener Tagesbericht gefunden.' });
    const row = result.rows[0];
    const report = enrichFinalReport(row.final_report);
    if (row.revenue_cents != null) {
      report.dailyMetrics = { ...report.dailyMetrics, dailyRevenueCents:Number(row.revenue_cents),
        customerCount:Number(row.customer_count), averageReceiptCents:Number(row.average_receipt_cents) };
    }
    report.receiptVerified = row.receipt_id != null;
    report.safeBagBlindAt = row.safe_bag_blind_at ?? null;
    report.depositReceipt = row.receipt_id == null ? null : {
      id:Number(row.receipt_id),
      depositDate:row.receipt_deposit_date,
      depositTime:row.receipt_deposit_time,
      transactionNumber:row.receipt_transaction_number,
      terminalNumber:row.receipt_terminal_number,
      receiptTotalCents:Number(row.receipt_total_cents),
      verifiedAt:row.confirmed_at,
      verifiedBy:{ id:Number(row.confirmed_by_pin_id), name:row.confirmed_by_name },
      secondVerifiedBy:row.second_confirmed_by_pin_id == null ? null : {
        id:Number(row.second_confirmed_by_pin_id), name:row.second_confirmed_by_name,
      },
    };
    return res.json({ report });
  } catch (error) {
    console.error('GET /api/tageskasse/business-days/:date Fehler:', error);
    return res.status(error.statusCode || 500).json({ message:error.statusCode ? error.message : 'Der Tagesbericht konnte nicht geladen werden.' });
  }
});

router.get('/closings', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const businessDate = String(req.query?.businessDate || '').trim();
    if (businessDate && !/^\d{4}-\d{2}-\d{2}$/.test(businessDate)) return res.status(400).json({ message:'Das Datum ist ungültig.' });
    const values = [branch.id];
    let dateFilter = '';
    if (businessDate) { values.push(businessDate); dateFilter = `AND c.business_date=$${values.length}`; }
    const result = await pool.query(`SELECT c.*,responsible.display_name AS responsible_employee_name,
        closer.display_name AS closed_by_name,day.status AS business_day_status,
        EXISTS (SELECT 1 FROM core.cash_drawer_closings newer WHERE newer.corrects_closing_id=c.id) AS superseded
      FROM core.cash_drawer_closings c
      JOIN core.filiale_pins responsible ON responsible.id=c.employee_pin_id
      LEFT JOIN core.filiale_pins closer ON closer.id=COALESCE(c.closed_by_pin_id,c.employee_pin_id)
      LEFT JOIN core.cash_business_days day ON day.branch_id=c.branch_id AND day.business_date=c.business_date
      WHERE c.branch_id=$1 ${dateFilter}
      ORDER BY c.business_date DESC,c.closed_at DESC,c.id DESC LIMIT 200`, values);
    const dayStatus = businessDate ? await pool.query(`SELECT status FROM core.cash_business_days WHERE branch_id=$1 AND business_date=$2`, [branch.id,businessDate]) : { rows:[] };
    return res.json({ branch:branch.name, businessDayStatus:dayStatus.rows[0]?.status || 'open', closings:result.rows.map(closingJson), canCorrect:canCorrectCashClosing(req.user?.role) });
  } catch (error) {
    console.error('GET /api/tageskasse/closings Fehler:', error);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Abrechnungsarchiv konnte nicht geladen werden.' });
  }
});

router.get('/closings/:id', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const closingId = Number(req.params.id);
    if (!Number.isInteger(closingId) || closingId <= 0) return res.status(400).json({ message:'Die Abrechnung ist ungültig.' });
    const result = await pool.query(`SELECT c.*,responsible.display_name AS responsible_employee_name,
        closer.display_name AS closed_by_name,day.status AS business_day_status,
        EXISTS (SELECT 1 FROM core.cash_drawer_closings newer WHERE newer.corrects_closing_id=c.id) AS superseded
      FROM core.cash_drawer_closings c
      JOIN core.filiale_pins responsible ON responsible.id=c.employee_pin_id
      LEFT JOIN core.filiale_pins closer ON closer.id=COALESCE(c.closed_by_pin_id,c.employee_pin_id)
      LEFT JOIN core.cash_business_days day ON day.branch_id=c.branch_id AND day.business_date=c.business_date
      WHERE c.id=$1 AND c.branch_id=$2 LIMIT 1`, [closingId,branch.id]);
    if (!result.rows[0]) return res.status(404).json({ message:'Die Abrechnung wurde nicht gefunden.' });
    return res.json({ closing:closingJson(result.rows[0]), canCorrect:canCorrectCashClosing(req.user?.role) });
  } catch (error) {
    console.error('GET /api/tageskasse/closings/:id Fehler:', error);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Abrechnung konnte nicht geladen werden.' });
  }
});

router.post('/pin/verify', async (req, res) => {
  try {
    if (!consumePinAttempt(req)) return res.status(429).json({ message: 'Zu viele PIN-Versuche. Bitte 15 Minuten warten.' });
    const pin = String(req.body?.pin || '').trim();
    if (!/^\d{4}$/.test(pin)) return res.status(400).json({ message: 'Der Mitarbeiter-PIN muss genau vier Ziffern haben.' });
    if (pin === '0000') {
      return res.status(409).json({
        code: 'PIN_CHANGE_REQUIRED',
        message: 'Bitte zuerst einen persönlichen PIN festlegen.',
      });
    }

    const branch = await resolveBranch(pool, req);
    const excludedId = req.body?.excludeEmployeeId == null ? null : Number(req.body.excludeEmployeeId);
    const candidates = await pool.query(`SELECT id,display_name,pin_hash,must_change_pin,locked_until
      FROM core.filiale_pins WHERE is_active=true ORDER BY id`);

    const matches = await findActivePinMatches(candidates.rows, pin, bcrypt.compare);
    if (matches.length > 1) {
      return res.status(409).json({
        code: 'PIN_AMBIGUOUS',
        message: 'Dieser PIN ist mehreren Mitarbeitern zugeordnet. Bitte die betroffenen PINs in der Verwaltung zurücksetzen.',
      });
    }
    const matched = matches[0];
    if (!matched) return res.status(401).json({ message: 'PIN ungültig.' });
    if (excludedId && Number(matched.id) === excludedId) return res.status(400).json({ message: 'Für diese Nachzählung muss eine andere Person ihren PIN eingeben.' });

    clearPinAttempts(req);
    await pool.query('UPDATE core.filiale_pins SET failed_attempts=0,locked_until=NULL,last_failed_at=NULL,last_used_at=NOW() WHERE id=$1', [matched.id]);
    return res.json({ employee: { id: Number(matched.id), name: matched.display_name, proofToken: signPinProof(matched, branch.id) } });
  } catch (error) {
    console.error('POST /api/tageskasse/pin/verify Fehler:', error);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'PIN konnte nicht geprüft werden.' });
  }
});

router.get('/previous-closing', async (req, res) => {
  try {
    const drawerNumber = Number(req.query?.drawer);
    if (![1, 2].includes(drawerNumber)) return res.status(400).json({ message: 'Bitte Lade 1 oder Lade 2 auswählen.' });
    const branch = await resolveBranch(pool, req);
    const businessDate = resolveCashBusinessDate(req);
    const closing = await loadImmediatePreviousClosing(pool, branch.id, drawerNumber, businessDate);
    return res.json({ closing: closing ? {
      id: Number(closing.id), branch: branch.name, drawerNumber: Number(closing.drawer_number),
      differenceCents: Number(closing.difference_cents), resolved: closing.resolved === true,
      status: closing.status, closedAt: closing.closed_at,
    } : null });
  } catch (error) {
    console.error('GET /api/tageskasse/previous-closing Fehler:', error);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Die letzte Abrechnung konnte nicht geladen werden.' });
  }
});

router.get('/day-overview', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const businessDate = resolveCashBusinessDate(req);
    await pool.query(`INSERT INTO core.cash_business_days (branch_id,business_date)
      VALUES ($1,$2)
      ON CONFLICT (branch_id,business_date) DO NOTHING`, [branch.id,businessDate]);
    const dayResult = await pool.query(`SELECT id,business_date,status,finalized_at,final_report
      FROM core.cash_business_days WHERE branch_id=$1 AND business_date=$2`, [branch.id,businessDate]);
    const businessDay = dayResult.rows[0];
    const [openings, closings] = await Promise.all([
      pool.query(`SELECT o.*,employee.display_name AS employee_name,final_counter.display_name AS final_counter_name
        FROM core.cash_drawer_opening_counts o
        JOIN core.filiale_pins employee ON employee.id=o.employee_pin_id
        JOIN core.filiale_pins final_counter ON final_counter.id=o.final_counter_pin_id
        WHERE o.branch_id=$1 AND o.business_date=$2
        ORDER BY o.completed_at,o.id`, [branch.id,businessDay.business_date]),
      pool.query(`SELECT c.*,responsible.display_name AS responsible_employee_name,
          closer.display_name AS closed_by_name,day.status AS business_day_status,
          EXISTS (SELECT 1 FROM core.cash_drawer_closings newer WHERE newer.corrects_closing_id=c.id) AS superseded
        FROM core.cash_drawer_closings c
        JOIN core.filiale_pins responsible ON responsible.id=c.employee_pin_id
        LEFT JOIN core.filiale_pins closer ON closer.id=COALESCE(c.closed_by_pin_id,c.employee_pin_id)
        LEFT JOIN core.cash_business_days day ON day.branch_id=c.branch_id AND day.business_date=c.business_date
        WHERE c.branch_id=$1 AND c.business_date=$2
        ORDER BY c.closed_at,c.id`, [branch.id,businessDay.business_date]),
    ]);
    return res.json({
      branch:branch.name, businessDate:businessDay.business_date, businessDayStatus:businessDay.status,
      finalizedAt:businessDay.finalized_at || null, finalReport:enrichFinalReport(businessDay.final_report) || null,
      openings:openings.rows.map(openingJson), closings:closings.rows.map(closingJson),
      canCorrect:canCorrectCashClosing(req.user?.role),
    });
  } catch (error) {
    console.error('GET /api/tageskasse/day-overview Fehler:', error);
    return res.status(error.statusCode || 500).json({ message:error.statusCode ? error.message : 'Der laufende Geschäftstag konnte nicht geladen werden.' });
  }
});

router.post('/opening-counts', async (req, res) => {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const branch = await resolveBranch(client, req);
    const businessDate = resolveCashBusinessDate(req);
    await lockDayCloseInputs(client, branch.id);
    await ensureBusinessDayOpen(client, branch.id, businessDate);
    const drawerNumber = Number(req.body?.drawerNumber);
    if (![1, 2].includes(drawerNumber)) throw Object.assign(new Error('Bitte Lade 1 oder Lade 2 auswählen.'), { statusCode: 400 });
    await client.query('SELECT pg_advisory_xact_lock($1,$2)', [branch.id,drawerNumber]);
    const activeResult = await client.query(`SELECT o.id,o.drawer_number,o.employee_pin_id,employee.display_name AS employee_name,o.completed_at
      FROM core.cash_drawer_opening_counts o
      JOIN core.filiale_pins employee ON employee.id=o.employee_pin_id
      WHERE o.branch_id=$1 AND o.business_date=$3
        AND o.drawer_number=$2 AND o.lifecycle_status='active'
      ORDER BY o.completed_at DESC,o.id DESC LIMIT 1 FOR UPDATE OF o`, [branch.id,drawerNumber,businessDate]);
    const activeOpening = activeResult.rows[0] || null;
    const replacedOpeningId = requireOpeningReplacement(activeOpening, req.body?.replaceActiveOpeningId);
    const previousClosing = await loadImmediatePreviousClosing(client, branch.id, drawerNumber, businessDate);

    const rawAttempts = Array.isArray(req.body?.attempts) ? req.body.attempts : [];
    const proofIds = rawAttempts.map((attempt) => verifyPinProof(attempt?.proofToken, branch.id));
    const pins = proofIds.length ? await client.query('SELECT id,display_name FROM core.filiale_pins WHERE is_active=true AND id=ANY($1::bigint[])', [proofIds]) : { rows: [] };
    const pinById = new Map(pins.rows.map((row) => [Number(row.id), row]));
    if (proofIds.some((id) => !pinById.has(id))) throw Object.assign(new Error('Mindestens eine bestätigte Mitarbeiter-PIN ist nicht mehr aktiv.'), { statusCode: 409 });

    const preparedInput = { ...req.body, drawerNumber, attempts: rawAttempts.map((attempt, index) => ({
      counts: attempt.counts,
      employeePinId: proofIds[index],
      employeeName: pinById.get(proofIds[index]).display_name,
    })) };
    const checked = validateOpeningCount(preparedInput, previousClosing, branch.id);
    const firstEmployee = checked.attempts[0];
    const finalEmployee = checked.attempts.at(-1);
    const coinWarning = evaluateOpeningCoins(finalEmployee.counts, previousClosing);
    if (coinWarning) {
      finalEmployee.coinWarning = {
        ...coinWarning,
        acknowledged: req.body?.acknowledgedCoinWarning === coinWarning.reason,
      };
    }
    if (replacedOpeningId) {
      await client.query(`UPDATE core.cash_drawer_opening_counts
        SET lifecycle_status='replaced',ended_at=NOW()
        WHERE id=$1 AND lifecycle_status='active'`, [replacedOpeningId]);
    }
    const result = await client.query(`INSERT INTO core.cash_drawer_opening_counts
      (branch_id,drawer_number,employee_pin_id,final_counter_pin_id,target_cents,initial_counted_cents,
       initial_difference_cents,opening_balance_cents,opening_difference_cents,previous_closing_id,
       carryover_decision,attempts,created_by_user_id,business_date)
      VALUES ($1,$2,$3,$4,25000,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13)
      RETURNING id,business_date,completed_at`, [
      branch.id, checked.drawerNumber, firstEmployee.employeePinId, finalEmployee.employeePinId,
      checked.initialCountedCents, checked.initialDifferenceCents, checked.openingBalanceCents,
      checked.openingDifferenceCents, checked.previousClosingId, checked.carryoverDecision,
      JSON.stringify(checked.attempts), req.user.id, businessDate,
    ]);
    if (replacedOpeningId) {
      await client.query('UPDATE core.cash_drawer_opening_counts SET replaced_by_opening_id=$1 WHERE id=$2', [result.rows[0].id,replacedOpeningId]);
    }
    await client.query('COMMIT');
    notifySafeCheckChanged(branch.id, businessDate);
    return res.status(201).json({ openingCount: {
      id: Number(result.rows[0].id), businessDate: result.rows[0].business_date,
      completedAt: result.rows[0].completed_at, branch: branch.name, drawerNumber: checked.drawerNumber,
      employee: { id: firstEmployee.employeePinId, name: firstEmployee.employeeName },
      openingBalanceCents: checked.openingBalanceCents, openingDifferenceCents: checked.openingDifferenceCents,
      carryoverDecision: checked.carryoverDecision, previousClosingId: checked.previousClosingId,
      lifecycleStatus:'active', replacedOpeningId, coinWarning: finalEmployee.coinWarning ?? null,
    } });
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    console.error('POST /api/tageskasse/opening-counts Fehler:', error);
    return res.status(error.statusCode || 500).json({
      message:error.statusCode ? error.message : 'Die Einzählung konnte nicht gespeichert werden.',
      code:error.code || undefined,
      activeOpening:error.activeOpening ? {
        id:Number(error.activeOpening.id), drawerNumber:Number(error.activeOpening.drawer_number),
        employee:{ id:Number(error.activeOpening.employee_pin_id), name:error.activeOpening.employee_name },
        completedAt:error.activeOpening.completed_at,
      } : undefined,
    });
  } finally {
    client.release();
  }
});

router.post('/closing-context', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const businessDate = resolveCashBusinessDate(req);
    await ensureBusinessDayOpen(pool, branch.id, businessDate);
    const drawerNumber = Number(req.body?.drawerNumber);
    if (![1, 2].includes(drawerNumber)) return res.status(400).json({ message: 'Bitte Lade 1 oder Lade 2 auswählen.' });
    const closedByPinId = verifyPinProof(req.body?.proofToken, branch.id);
    const responsibleEmployeePinId = req.body?.responsibleEmployeeId == null ? closedByPinId : Number(req.body.responsibleEmployeeId);
    if (!Number.isInteger(responsibleEmployeePinId) || responsibleEmployeePinId <= 0) return res.status(400).json({ message:'Bitte wähle den verantwortlichen Kassierer aus.' });
    const employees = await pool.query(`SELECT id,display_name FROM core.filiale_pins
      WHERE id=ANY($1::bigint[]) AND is_active=true`, [[closedByPinId,responsibleEmployeePinId]]);
    const employeeById = new Map(employees.rows.map((row)=>[Number(row.id),row]));
    if (!employeeById.has(closedByPinId) || !employeeById.has(responsibleEmployeePinId)) return res.status(409).json({ message: 'Mindestens eine beteiligte Person ist nicht mehr aktiv.' });
    const opening = await pool.query(`SELECT o.id,o.business_date,o.drawer_number,o.opening_balance_cents,o.completed_at
      FROM core.cash_drawer_opening_counts o
      WHERE o.branch_id=$1 AND o.drawer_number=$2 AND o.employee_pin_id=$3
        AND o.business_date=$4
        AND o.status='completed'
        AND o.lifecycle_status='active'
        AND NOT EXISTS (SELECT 1 FROM core.cash_drawer_closings c WHERE c.opening_count_id=o.id)
      ORDER BY o.completed_at DESC,o.id DESC LIMIT 1`, [branch.id, drawerNumber, responsibleEmployeePinId, businessDate]);
    const row = opening.rows[0];
    const previousBabTotalCents = await loadAccumulatedBabCents(pool, branch.id, businessDate);
    return res.json({
      employee: { id: responsibleEmployeePinId, name: employeeById.get(responsibleEmployeePinId).display_name },
      closedBy: { id: closedByPinId, name: employeeById.get(closedByPinId).display_name },
      contextProofToken: signClosingContext(closedByPinId, responsibleEmployeePinId, branch.id, drawerNumber, process.env.JWT_SECRET),
      previousBabTotalCents,
      opening: row ? {
        id: Number(row.id),
        businessDate: row.business_date,
        drawerNumber: Number(row.drawer_number),
        openingBalanceCents: Number(row.opening_balance_cents),
        completedAt: row.completed_at,
      } : null,
    });
  } catch (error) {
    console.error('POST /api/tageskasse/closing-context Fehler:', error);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Die passende Einzählung konnte nicht geprüft werden.' });
  }
});

router.post('/closings', async (req, res) => {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const branch = await resolveBranch(client, req);
    const businessDate = resolveCashBusinessDate(req);
    await lockDayCloseInputs(client, branch.id);
    await ensureBusinessDayOpen(client, branch.id, businessDate);
    await client.query('SELECT pg_advisory_xact_lock($1,$2)', [branch.id,0]);
    const responsibleEmployeePinId = Number(req.body?.responsibleEmployeeId);
    if (!Number.isInteger(responsibleEmployeePinId) || responsibleEmployeePinId <= 0) throw Object.assign(new Error('Bitte wähle den verantwortlichen Kassierer aus.'), { statusCode:400 });

    let checked;
    try {
      checked = validateCashClosing(req.body);
    } catch (validationError) {
      throw Object.assign(validationError, { statusCode: 400 });
    }
    const closingContext = verifyClosingContext(req.body?.contextProofToken, {
      branchId: branch.id,
      drawerNumber: checked.drawerNumber,
      responsibleEmployeePinId,
    }, process.env.JWT_SECRET);
    const closedByPinId = closingContext.closedByPinId;
    const employees = await client.query(`SELECT id,display_name FROM core.filiale_pins
      WHERE id=ANY($1::bigint[]) AND is_active=true`, [[closedByPinId,responsibleEmployeePinId]]);
    const employeeById = new Map(employees.rows.map((row)=>[Number(row.id),row]));
    if (!employeeById.has(closedByPinId) || !employeeById.has(responsibleEmployeePinId)) throw Object.assign(new Error('Mindestens eine beteiligte Person ist nicht mehr aktiv.'), { statusCode:409 });
    let opening = null;
    if (req.body?.openingCountId != null) {
      const openingId = Number(req.body.openingCountId);
      if (!Number.isInteger(openingId) || openingId <= 0) throw Object.assign(new Error('Die zugeordnete Einzählung ist ungültig.'), { statusCode: 400 });
      const result = await client.query(`SELECT o.id,o.opening_balance_cents
        FROM core.cash_drawer_opening_counts o
        WHERE o.id=$1 AND o.branch_id=$2 AND o.drawer_number=$3 AND o.employee_pin_id=$4
          AND o.business_date=$5
          AND o.status='completed'
          AND o.lifecycle_status='active'
          AND NOT EXISTS (SELECT 1 FROM core.cash_drawer_closings c WHERE c.opening_count_id=o.id)
        FOR UPDATE`, [openingId, branch.id, checked.drawerNumber, responsibleEmployeePinId, businessDate]);
      opening = result.rows[0];
      if (!opening) throw Object.assign(new Error('Die passende Einzählung ist nicht mehr verfügbar. Bitte den Vorgang neu beginnen.'), { statusCode: 409 });
    } else if (req.body?.proceededWithoutOpening !== true) {
      throw Object.assign(new Error('Die fehlende Einzählung muss ausdrücklich bestätigt werden.'), { statusCode: 400 });
    }

    const previousBabTotalCents = await loadAccumulatedBabCents(client, branch.id, businessDate);
    const cumulativeBabCents = cumulativeBabTotalCents(previousBabTotalCents, checked.bankAmountCents, checked.looseChangeCents);
    let cumulativeBabCheck;
    try { cumulativeBabCheck = validateCumulativeBabCheck(req.body, cumulativeBabCents); }
    catch (validationError) { throw Object.assign(validationError, { statusCode:400 }); }

    const result = await client.query(`INSERT INTO core.cash_drawer_closings
      (branch_id,business_date,drawer_number,employee_pin_id,closed_by_pin_id,opening_count_id,opening_balance_cents,
       opening_present,proceeded_without_opening,counted_total_cents,full_counts,retained_coin_cents,
       loose_change_cents,retained_note_counts,bank_note_counts,bank_amount_cents,eurocontrol_total_cents,
       difference_cents,notification_required,notification_confirmed,recount_attempts,resolved,status,created_by_user_id,
       bab_running_expected_cents,bab_running_eurocontrol_cents,bab_running_difference_cents,bab_running_matches,closed_at)
      VALUES ($1,$23,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11,$12,
        $13::jsonb,$14::jsonb,$15,$16,$17,$18,$19,$20::jsonb,$21,'closed',$22,$24,$25,$26,$27,clock_timestamp())
      RETURNING id,business_date,closed_at`, [
      branch.id, checked.drawerNumber, responsibleEmployeePinId, closedByPinId, opening?.id || null,
      opening ? Number(opening.opening_balance_cents) : 25000, Boolean(opening), !opening,
      checked.countedTotalCents, JSON.stringify(checked.fullCounts), checked.retainedCoinCents,
      checked.looseChangeCents, JSON.stringify(checked.retainedNoteCounts), JSON.stringify(checked.bankNoteCounts),
      checked.bankAmountCents, checked.eurocontrolTotalCents, checked.differenceCents,
      checked.notificationRequired, checked.notificationRequired ? req.body.notificationConfirmed === true : false,
      JSON.stringify(checked.recountAttempts), checked.differenceCents === 0, req.user.id, businessDate,
      cumulativeBabCheck.expectedCents, cumulativeBabCheck.eurocontrolCents,
      cumulativeBabCheck.differenceCents, cumulativeBabCheck.matches,
    ]);
    if (opening) {
      await client.query(`UPDATE core.cash_drawer_opening_counts
        SET lifecycle_status='closed',ended_at=$1
        WHERE id=$2 AND lifecycle_status='active'`, [result.rows[0].closed_at,opening.id]);
    }
    await client.query('COMMIT');
    return res.status(201).json({ closing: {
      id: Number(result.rows[0].id), businessDate: result.rows[0].business_date,
      closedAt: result.rows[0].closed_at, branch: branch.name, drawerNumber: checked.drawerNumber,
      employee: { id: responsibleEmployeePinId, name: employeeById.get(responsibleEmployeePinId).display_name },
      closedBy: { id: closedByPinId, name: employeeById.get(closedByPinId).display_name },
      bankAmountCents: checked.bankAmountCents, eurocontrolTotalCents:checked.eurocontrolTotalCents,
      cumulativeBabCents, cumulativeBabCheck, differenceCents: checked.differenceCents,
      openingPresent: Boolean(opening), status: 'closed',
    } });
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    console.error('POST /api/tageskasse/closings Fehler:', error);
    return res.status(error.statusCode || 500).json({ message: error.statusCode ? error.message : 'Die Kassenabrechnung konnte nicht gespeichert werden.' });
  } finally {
    client.release();
  }
});

router.post('/closings/:id/corrections', async (req, res) => {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    if (!canCorrectCashClosing(req.user?.role)) throw Object.assign(new Error('Nur Filialleitung und freigegebene Führungsrollen dürfen Korrekturen anlegen.'), { statusCode:403 });
    const branch = await resolveBranch(client, req);
    await lockDayCloseInputs(client, branch.id);
    const sourceId = Number(req.params.id);
    if (!Number.isInteger(sourceId) || sourceId <= 0) throw Object.assign(new Error('Die zu korrigierende Abrechnung ist ungültig.'), { statusCode:400 });
    const closedByPinId = verifyPinProof(req.body?.proofToken, branch.id);
    const closer = await client.query(`SELECT id,display_name FROM core.filiale_pins WHERE id=$1 AND is_active=true LIMIT 1`, [closedByPinId]);
    if (!closer.rows[0]) throw Object.assign(new Error('Der bestätigte Mitarbeiter ist nicht mehr aktiv.'), { statusCode:409 });
    let checked;
    try { checked = validateCashCorrection(req.body); }
    catch (validationError) { throw Object.assign(validationError, { statusCode:400 }); }

    const sourceResult = await client.query(`SELECT c.*,
        EXISTS (SELECT 1 FROM core.cash_drawer_closings newer WHERE newer.corrects_closing_id=c.id) AS superseded
      FROM core.cash_drawer_closings c WHERE c.id=$1 AND c.branch_id=$2 FOR SHARE`, [sourceId,branch.id]);
    const source = sourceResult.rows[0];
    if (!source) throw Object.assign(new Error('Die zu korrigierende Abrechnung wurde nicht gefunden.'), { statusCode:404 });
    if (source.superseded) throw Object.assign(new Error('Diese Abrechnung wurde bereits korrigiert. Bitte öffne die neueste Revision.'), { statusCode:409 });
    const requestedDate = resolveCashBusinessDate(req);
    if (normalizeCashBusinessDate(source.business_date) !== requestedDate) {
      throw Object.assign(new Error('Die Korrektur gehört nicht zum ausgewählten Geschäftstag.'), { statusCode:409 });
    }
    await ensureBusinessDayOpen(client, branch.id, source.business_date);

    const result = await client.query(`INSERT INTO core.cash_drawer_closings
      (branch_id,business_date,drawer_number,employee_pin_id,closed_by_pin_id,opening_count_id,opening_balance_cents,
       opening_present,proceeded_without_opening,counted_total_cents,full_counts,retained_coin_cents,loose_change_cents,
       retained_note_counts,bank_note_counts,bank_amount_cents,eurocontrol_total_cents,difference_cents,
       notification_required,notification_confirmed,recount_attempts,resolved,status,created_by_user_id,
       record_kind,corrects_closing_id,correction_reason,revision_number,
       bab_running_expected_cents,bab_running_eurocontrol_cents,bab_running_difference_cents,bab_running_matches)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13,$14::jsonb,$15::jsonb,$16,$17,$18,$19,$20,
        $21::jsonb,$22,'closed',$23,'correction',$24,$25,$26,$27,$28,$29,$30)
      RETURNING id,business_date,closed_at`, [
      source.branch_id,source.business_date,source.drawer_number,source.employee_pin_id,closedByPinId,
      source.opening_count_id,source.opening_balance_cents,source.opening_present,source.proceeded_without_opening,
      source.counted_total_cents,JSON.stringify(source.full_counts || {}),source.retained_coin_cents,source.loose_change_cents,
      JSON.stringify(source.retained_note_counts || {}),JSON.stringify(source.bank_note_counts || {}),source.bank_amount_cents,
      source.eurocontrol_total_cents,checked.differenceCents,checked.notificationRequired,
      checked.notificationRequired ? req.body.notificationConfirmed === true : false,
      JSON.stringify(source.recount_attempts || []),checked.differenceCents===0,req.user.id,source.id,checked.reason,
      Number(source.revision_number || 1)+1,source.bab_running_expected_cents,source.bab_running_eurocontrol_cents,
      source.bab_running_difference_cents,source.bab_running_matches,
    ]);
    await client.query('COMMIT');
    return res.status(201).json({ correction:{
      id:Number(result.rows[0].id), businessDate:result.rows[0].business_date, closedAt:result.rows[0].closed_at,
      correctsClosingId:sourceId, revisionNumber:Number(source.revision_number || 1)+1,
      differenceCents:checked.differenceCents, correctionReason:checked.reason,
      closedBy:{ id:closedByPinId, name:closer.rows[0].display_name }, status:'closed',
    } });
  } catch (error) {
    await client.query('ROLLBACK').catch(()=>{});
    console.error('POST /api/tageskasse/closings/:id/corrections Fehler:', error);
    return res.status(error.statusCode || 500).json({ message:error.statusCode ? error.message : 'Die Korrektur konnte nicht gespeichert werden.' });
  } finally { client.release(); }
});

function problem(message, statusCode = 400) {
  return Object.assign(new Error(message), { statusCode });
}

function sendError(res, error, fallback) {
  if (error.code === '23505') return res.status(409).json({ message:'Dieser Beleg wurde bereits erfasst.' });
  if (!error.statusCode) console.error(fallback, error.code);
  return res.status(error.statusCode || 500).json({ message:error.statusCode ? error.message : fallback });
}

async function coinPickupContext(client, req) {
  const branch = await resolveBranch(client, req);
  return { branchId:Number(branch.id), businessDate:resolveCashBusinessDate(req) };
}

router.get('/coin-pickups/context', async (req, res) => {
  try {
    const ctx = await coinPickupContext(pool, req);
    const { rows: [settings] } = await pool.query(
      'SELECT fixed_drawer_cents,little_bertha_cents FROM core.cash_safe_settings WHERE branch_id=$1', [ctx.branchId]
    );
    if (!settings) throw problem('Der Tresor-Grundbestand ist nicht eingerichtet.', 409);
    return res.json({
      fixedDrawerCents: Number(settings.fixed_drawer_cents),
      littleBerthaCents: Number(settings.little_bertha_cents),
      countWindow: issueCoinCountWindow(ctx),
    });
  } catch (error) { return sendError(res, error, 'Tresorkontext konnte nicht geladen werden.'); }
});

function coinPickupJson(row) {
  const countedTotalCents = Number(row.counted_total_cents);
  const expectedTotalCents = row.expected_total_cents == null ? null : Number(row.expected_total_cents);
  return {
    id: row.id,
    businessDate: normalizeCashBusinessDate(row.business_date),
    countedAt: row.counted_at,
    countedTotalCents,
    expectedTotalCents,
    differenceCents: expectedTotalCents == null ? null : countedTotalCents - expectedTotalCents,
    verified: expectedTotalCents === countedTotalCents,
    baseline: row.baseline,
    movements: row.movements,
    count: row.count_details,
    receipt: {
      depositDate: normalizeCashBusinessDate(row.deposit_date),
      depositTime: String(row.deposit_time).slice(0, 5),
      terminalNumber: row.terminal_number,
      transactionNumber: row.transaction_number,
      totalCents: Number(row.receipt_total_cents),
      reviewers: [row.confirmed_by_name, row.second_confirmed_by_name],
    },
  };
}

router.get('/coin-pickups', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const { rows } = await pool.query(`SELECT p.*,r.deposit_date,r.deposit_time,r.terminal_number,
        r.transaction_number,r.receipt_total_cents,r.confirmed_by_name,r.second_confirmed_by_name
      FROM core.cash_coin_pickups p
      JOIN core.cash_deposit_receipts r ON r.id=p.receipt_id
      WHERE p.branch_id=$1
      ORDER BY p.counted_at DESC,p.id DESC`, [branch.id]);
    return res.json({ reports: rows.map(coinPickupJson) });
  } catch (error) { return sendError(res, error, 'Kleingeldberichte konnten nicht geladen werden.'); }
});

async function prepareCoinPickup(client, ctx, body, receipt) {
  if (!verifyCoinCountWindow(ctx, body.countWindow)) throw problem('Bitte die Tresorzählung neu starten.', 409);
  const countedAt = body.countWindow.countedAt;
  if (!Number.isSafeInteger(body.count?.looseMoneyCents) || body.count.looseMoneyCents < 0) {
    throw problem('Bitte loses Geld eingeben.');
  }
  const { rows: [settings] } = await client.query(
    'SELECT fixed_drawer_cents,little_bertha_cents FROM core.cash_safe_settings WHERE branch_id=$1', [ctx.branchId]
  );
  if (!settings) throw problem('Der Tresor-Grundbestand ist nicht eingerichtet.', 409);
  const count = calculateSafeTotal({
    fixedDrawerCents: settings.fixed_drawer_cents,
    littleBerthaCents: settings.little_bertha_cents,
    looseMoneyCents: body.count.looseMoneyCents,
    coinRollCounts: body.count.rollCounts,
    banknoteCounts: body.count.noteCounts,
  });
  if (!Number.isSafeInteger(count.countedTotalCents)) throw problem('Der Tresorbestand ist ungültig.');
  const balance = await loadCoinPickupBalance(client, ctx, receipt, countedAt);
  if (!balance.receiptBeforeCount) throw problem('Der Beleg muss vor Beginn der Tresorzählung ausgestellt worden sein.', 409);
  if (balance.changedAfterCountStarted) throw problem('Der Tresorstand wurde inzwischen verändert. Bitte startet die Zählung neu.', 409);
  return { count, balance, countedAt };
}

router.post('/coin-pickups/preview', async (req, res) => {
  const body = req.body || {};
  const validation = validateDepositReceipt(body.receipt || {});
  if (validation.errors.length) return res.status(400).json({ message: validation.errors.join(' ') });
  try {
    const ctx = await coinPickupContext(pool, req);
    const { count, balance } = await prepareCoinPickup(pool, ctx, body, validation.normalized);
    return res.json({ countedTotalCents: count.countedTotalCents, expectedTotalCents: balance.expectedTotalCents });
  } catch (error) { return sendError(res, error, 'Tresorbestand konnte nicht abgeglichen werden.'); }
});

router.post('/coin-pickups', async (req, res) => {
  const body = req.body || {};
  const validation = validateDepositReceipt(body.receipt || {});
  if (validation.errors.length) return res.status(400).json({ message: validation.errors.join(' ') });
  if (!/^\d{4}$/.test(String(body.receipt?.pin || '')) || !/^\d{4}$/.test(String(body.receipt?.secondPin || ''))) {
    return res.status(400).json({ message: 'Bitte beide persönlichen PINs eingeben.' });
  }
  if (!consumePinAttempt(req)) return res.status(429).json({ message: 'Zu viele PIN-Versuche. Bitte 15 Minuten warten.' });
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const ctx = await coinPickupContext(client, req);
    const employee = await verifyReceiptEmployee(client, body.receipt.pin);
    const secondEmployee = await verifyReceiptEmployee(client, body.receipt.secondPin);
    if (employee.id === secondEmployee.id) throw problem('Es müssen zwei unterschiedliche Personen bestätigen.');
    await client.query('SELECT pg_advisory_xact_lock($1,$2)', [ctx.branchId,424242]);
    const { count, balance, countedAt } = await prepareCoinPickup(client, ctx, body, validation.normalized);
    const receipt = await insertReceipt(client, { id:ctx.branchId }, validation.normalized, employee, secondEmployee);
    const { rows: [pickup] } = await client.query(`INSERT INTO core.cash_coin_pickups
      (branch_id,business_date,receipt_id,counted_at,count_details,counted_total_cents,baseline,movements,expected_total_cents,created_by_user_id)
      VALUES ($1,$2,$3,$4,$5::jsonb,$6,$7::jsonb,$8::jsonb,$9,$10) RETURNING *`, [
      ctx.branchId, ctx.businessDate, receipt.id, countedAt, count, count.countedTotalCents,
      balance.baseline, JSON.stringify(balance.movements), balance.expectedTotalCents, req.user.id,
    ]);
    await client.query('UPDATE core.filiale_pins SET failed_attempts=0,locked_until=NULL,last_failed_at=NULL,last_used_at=NOW() WHERE id=ANY($1::bigint[])', [[employee.id, secondEmployee.id]]);
    await client.query('COMMIT');
    clearPinAttempts(req);
    return res.status(201).json({ report: coinPickupJson({ ...receipt, ...pickup }) });
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    return sendError(res, error, 'Kleingeldabholung konnte nicht gespeichert werden.');
  } finally { client.release(); }
});

const validCashDayId = (value) => /^[1-9][0-9]{0,17}$/.test(String(value));

function requireDailyRevenueReviewer(req, res, next) {
  if (mayReviewDailyRevenue(req.user)) return next();
  return res.status(403).json({ message:'Zugriff verweigert.' });
}

router.get('/daily-revenue-differences', requireDailyRevenueReviewer, async (_req, res) => {
  try {
    return res.json({ differences:await loadDailyRevenueCases(pool, berlinBusinessDate()) });
  } catch (error) {
    return sendError(res, error, 'Umsatzabweichungen konnten nicht geladen werden.');
  }
});

router.put('/daily-revenue-differences/:id', requireDailyRevenueReviewer, async (req, res) => {
  let client;
  try {
    const { id } = req.params;
    if (!validCashDayId(id)) throw problem('Ungültiger Geschäftstag.');
    const { revision, dailyRevenueCents, customerCount, averageReceiptCents } = req.body ?? {};
    const reason = typeof req.body?.reason === 'string' ? req.body.reason.trim() : '';
    if (typeof revision !== 'string' || !/^[a-f0-9]{64}$/.test(revision) || reason.length < 3 || reason.length > 500) {
      throw problem('Bitte gib eine Begründung ein und prüfe, ob die Abweichung noch aktuell ist.');
    }
    const values = { dailyRevenueCents, customerCount, averageReceiptCents };
    assertPlausibleDailyRevenue(values);
    client = await pool.connect();
    await client.query('BEGIN');
    const current = await lockDailyRevenueCase(client, id);
    const assertUnexpired = await req.revalidateAuth(client);
    if (!current || current.revision !== revision) {
      throw problem('Die Abweichung hat sich geändert. Bitte öffne den aktuellen Fall erneut.', 409);
    }
    if (Object.entries(values).every(([key, value]) => current.values[key] === value)) {
      throw problem('Bitte ändere mindestens einen Tageswert.');
    }
    const difference = await saveDailyRevenueCorrection(client, current, values, reason, req.user.id);
    assertUnexpired();
    await client.query('COMMIT');
    return res.json({ difference });
  } catch (error) {
    await client?.query('ROLLBACK').catch(() => {});
    return sendError(res, error, 'Die Umsatzkorrektur konnte nicht gespeichert werden.');
  } finally { client?.release(); }
});

function bankReleaseDay(row) {
  return {
    id:String(row.id), businessDate:normalizeCashBusinessDate(row.business_date),
    access:row.deposit_safe_opened ?? null,
    bookedCents:row.final_report?.babReport?.bookedCents ?? null,
    release:row.release_details ? { ...row.release_details, createdAt:row.released_at } : null,
  };
}

async function loadBankReleaseDay(queryable, branchId, dayId) {
  if (!validCashDayId(dayId)) throw problem('Der Geschäftstag ist ungültig.');
  const { rows:[row] } = await queryable.query(`SELECT d.id,d.business_date,d.final_report,
    ${storedDepositSafeOpened('d')} AS deposit_safe_opened,
    r.details AS release_details,r.created_at AS released_at,
    EXISTS (SELECT 1 FROM core.cash_deposit_receipt_business_days link WHERE link.business_day_id=d.id) AS deposit_completed
    FROM core.cash_business_days d LEFT JOIN core.cash_bank_releases r ON r.business_day_id=d.id
    WHERE d.branch_id=$1 AND d.id=$2 AND d.status='finalized'`, [branchId, dayId]);
  if (!row) throw problem('Der abgeschlossene Geschäftstag wurde nicht gefunden.', 404);
  return { ...bankReleaseDay(row), depositCompleted:row.deposit_completed };
}

function notifySafeDifferences(branchId) {
  safeCheckChanges.emit('safe-differences');
  safeCheckChanges.emit(`safe-differences:${branchId}`);
}

async function safeDifferenceScope(req) {
  if (mayResolveSafeDifference(req.user)) return { canResolve:true, branchId:null };
  const branch = await resolveBranch(pool, req);
  return { canResolve:false, branchId:branch.id };
}

const safeDifferenceJoin = `JOIN public.filialen f ON f.id=c.branch_id
  LEFT JOIN core.cash_business_days d ON d.branch_id=c.branch_id AND d.business_date=c.business_date
    AND d.status='finalized' AND d.final_report->'finalSafeCount'->>'id'=c.id::text`;
const safeDifferenceCondition = `(
  (c.eurocontrol_total_cents IS NOT NULL AND c.difference_cents<>0)
  OR COALESCE(d.close_exception->'projectedDifference'='true'::jsonb,false)
  OR COALESCE(d.close_exception->'missingEurocontrolTarget'='true'::jsonb,false))
  AND (c.count_type<>'closing' OR d.id IS NOT NULL)`;

function safeDifferenceError(res, error) {
  const status = error.statusCode || 500;
  if (status >= 500) console.error('Tresordifferenz:', error.code || error.message);
  return res.status(status).json({ message:status >= 500 ? 'Tresordifferenz konnte nicht verarbeitet werden.' : error.message });
}

router.get('/safe-differences/changes', async (req, res) => {
  try {
    const { canResolve, branchId } = await safeDifferenceScope(req);
    const eventName = canResolve ? 'safe-differences' : `safe-differences:${branchId}`;
    res.set({ 'Content-Type':'application/x-ndjson; charset=utf-8', 'Cache-Control':'no-store', 'X-Accel-Buffering':'no' });
    const refresh = () => res.write('{}\n');
    const heartbeat = setInterval(() => res.write('\n'), 25000);
    safeCheckChanges.on(eventName, refresh);
    res.once('close', () => {
      clearInterval(heartbeat);
      safeCheckChanges.off(eventName, refresh);
    });
    refresh();
  } catch (error) { return safeDifferenceError(res,error); }
});

router.get('/safe-differences', async (req, res) => {
  try {
    const { canResolve, branchId } = await safeDifferenceScope(req);
    res.setHeader('Cache-Control','no-store');
    const { rows } = await pool.query(`SELECT c.id::text AS id,f.name AS branch,
      TO_CHAR(c.business_date,'YYYY-MM-DD') AS "businessDate",
      CASE WHEN c.count_type='closing' THEN 'evening' ELSE c.count_type END AS "countType",
      c.counted_total_cents AS "actualCents",c.eurocontrol_total_cents AS "targetCents",
      CASE WHEN c.eurocontrol_total_cents IS NOT NULL THEN c.difference_cents END AS "differenceCents",
      (d.close_exception->>'expectedSafeCents')::integer AS "expectedSafeCents",d.close_exception->>'reason' AS reason
      FROM core.cash_safe_counts c ${safeDifferenceJoin}
      LEFT JOIN core.cash_safe_difference_resolutions r ON r.safe_count_id=c.id
      WHERE ($1::integer IS NULL OR c.branch_id=$1) AND r.safe_count_id IS NULL AND ${safeDifferenceCondition}
      ORDER BY c.business_date DESC, ${branchOrderSql('f.name')}, c.completed_at DESC`, [branchId]);
    return res.json({ canResolve, differences:rows });
  } catch (error) { return safeDifferenceError(res,error); }
});

router.post('/safe-differences/:id/resolve', async (req, res) => {
  if (!mayResolveSafeDifference(req.user)) return res.sendStatus(403);
  if (!validCashDayId(req.params.id)) return res.status(400).json({ message:'Ung�ltige Tresorz�hlung.' });
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const { rows: [scope] } = await client.query('SELECT branch_id FROM core.cash_safe_counts WHERE id=$1', [req.params.id]);
    if (!scope) throw problem('Die Tresordifferenz wurde nicht gefunden.', 404);
    await lockDayCloseInputs(client, scope.branch_id);
    const { rows:[count] } = await client.query(`SELECT c.* FROM core.cash_safe_counts c
      ${safeDifferenceJoin} WHERE c.id=$1 AND ${safeDifferenceCondition}`, [req.params.id]);
    if (!count) throw problem('Die Tresordifferenz wurde nicht gefunden.', 404);
    const { actual, target, reason } = resolutionValues(count, req.body || {});
    const saved = await client.query(`INSERT INTO core.cash_safe_difference_resolutions
      (safe_count_id,actor_user_id,actor_name,actual_cents,target_cents,reason)
      VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING RETURNING resolved_at`,
    [count.id,req.user.id,req.user.name,actual,target,reason]);
    if (!saved.rowCount) throw problem('Diese Tresordifferenz wurde bereits geklärt.', 409);
    await client.query('COMMIT');
    notifySafeDifferences(count.branch_id);
    return res.json({ resolvedAt:saved.rows[0].resolved_at });
  } catch (error) { await client.query('ROLLBACK').catch(()=>{}); return safeDifferenceError(res,error); }
  finally { client.release(); }
});

router.get('/bank-releases', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const { rows } = await pool.query(`SELECT d.id,d.business_date,
        jsonb_build_object('babReport',jsonb_build_object('bookedCents',d.final_report->'babReport'->'bookedCents')) AS final_report,
        ${storedDepositSafeOpened('d')} AS deposit_safe_opened,
        r.details AS release_details,r.created_at AS released_at
      FROM core.cash_business_days d LEFT JOIN core.cash_bank_releases r ON r.business_day_id=d.id
      WHERE d.branch_id=$1 AND d.status='finalized' ORDER BY d.business_date DESC`, [branch.id]);
    res.setHeader('Cache-Control','no-store');
    return res.json({ days:rows.map(bankReleaseDay), canOverride:mayOverrideBankControl(req.user) });
  } catch (error) { return sendError(res, error, 'Bankfreigaben konnten nicht geladen werden.'); }
});

router.get('/bank-releases/:dayId', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    res.setHeader('Cache-Control','no-store');
    const day = await loadBankReleaseDay(pool, branch.id, req.params.dayId);
    return res.json({ ...day, canOverride:mayOverrideBankControl(req.user) });
  } catch (error) { return sendError(res, error, 'Einzelabrechnungen konnten nicht geladen werden.'); }
});

router.post('/bank-releases/:dayId', async (req, res) => {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const branch = await resolveBranch(client, req);
    if (!validCashDayId(req.params.dayId)) throw problem('Der Geschäftstag ist ungültig.');
    const lock = await client.query(`SELECT id FROM core.cash_business_days
      WHERE id=$1 AND branch_id=$2 AND status='finalized' FOR UPDATE`, [req.params.dayId, branch.id]);
    if (!lock.rowCount) throw problem('Der abgeschlossene Geschäftstag wurde nicht gefunden.', 404);
    const day = await loadBankReleaseDay(client, branch.id, req.params.dayId);
    if (day.release) {
      await client.query('COMMIT');
      return res.json({ release:day.release });
    }
    if (day.depositCompleted) throw problem('Für diesen Geschäftstag liegt bereits ein Einzahlungsbeleg vor.', 409);
    const details = { ...bankReleaseDetails(day, req.body ?? {}, req.user), releasedBy:req.user.name };
    const { rows:[entry] } = await client.query(`INSERT INTO core.cash_bank_releases
      (business_day_id,released_by_user_id,details) VALUES ($1,$2,$3::jsonb) RETURNING created_at`,
    [day.id, req.user.id, JSON.stringify(details)]);
    await client.query('COMMIT');
    safeCheckChanges.emit(branch.id);
    return res.status(201).json({ release:{ ...details, createdAt:entry.created_at } });
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    return sendError(res, error, 'Bankfreigabe konnte nicht gespeichert werden.');
  } finally { client.release(); }
});

router.get('/independent-recounts/context', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const { rows:[settings] } = await pool.query(`SELECT fixed_drawer_cents,little_bertha_cents
      FROM core.cash_safe_settings WHERE branch_id=$1`, [branch.id]);
    if (!settings) throw problem('Der Tresor-Grundbestand ist nicht eingerichtet.', 409);
    res.setHeader('Cache-Control','no-store');
    return res.json({ settings:{
      fixedDrawerCents:Number(settings.fixed_drawer_cents),
      littleBerthaCents:Number(settings.little_bertha_cents),
    } });
  } catch (error) { return sendError(res, error, 'Tresorkontext konnte nicht geladen werden.'); }
});

router.get('/independent-recounts', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const { rows } = await pool.query(`SELECT id,business_date,counted_by_name,details,created_at
      FROM core.cash_independent_recounts WHERE branch_id=$1 ORDER BY created_at DESC,id DESC`, [branch.id]);
    res.setHeader('Cache-Control','no-store');
    return res.json({ reports:rows });
  } catch (error) { return sendError(res, error, 'Nachzählungen konnten nicht geladen werden.'); }
});

router.post('/independent-recounts', async (req, res) => {
  try {
    const branch = await resolveBranch(pool, req);
    const businessDate = resolveCashBusinessDate(req);
    const { rows:[settings] } = await pool.query(`SELECT fixed_drawer_cents,little_bertha_cents
      FROM core.cash_safe_settings WHERE branch_id=$1`, [branch.id]);
    if (!settings) throw problem('Der Tresor-Grundbestand ist nicht eingerichtet.', 409);
    const details = independentRecountDetails(req.body ?? {}, settings);
    const { rows:[report] } = await pool.query(`INSERT INTO core.cash_independent_recounts
      (branch_id,business_date,counted_by_user_id,counted_by_name,details)
      VALUES ($1,$2,$3,$4,$5::jsonb) RETURNING id,business_date,counted_by_name,details,created_at`,
    [branch.id,businessDate,req.user.id,req.user.name,JSON.stringify(details)]);
    return res.status(201).json({ report });
  } catch (error) { return sendError(res, error, 'Nachzählung konnte nicht gespeichert werden.'); }
});

module.exports = router;
