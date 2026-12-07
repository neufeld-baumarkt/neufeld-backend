const assert = require('node:assert/strict');
const { randomBytes } = require('node:crypto');
const { once } = require('node:events');
const { readdir, readFile } = require('node:fs/promises');
const path = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const test = require('node:test');
const express = require('express');
const jwt = require('jsonwebtoken');
const { Pool } = require('pg');
const { lockDayCloseInputs } = require('../lib/dayCloseFinalizePolicy');
const verifyToken = require('../middleware/verifyToken');

const database = 'neufeld_cash_3_release_test';
const applicationName = 'cash-close-3-release-test';
const businessDate = '2000-01-03';
const migratorPass = process.env.CASH_3_TEST_MIGRATOR;
const runtimePass = process.env.CASH_3_TEST_APP;

async function fixture(db) {
  // This database is reserved for this integration test and cannot point to a deployed service.
  await db.query(`DROP SCHEMA IF EXISTS core,controlling,public CASCADE;
    CREATE SCHEMA public; CREATE SCHEMA core; CREATE SCHEMA controlling;
    CREATE TABLE public.filialen (id integer PRIMARY KEY,name text NOT NULL,aktiv boolean NOT NULL);
    CREATE TABLE public.users (id integer PRIMARY KEY,name text,role text,filiale text,email text,
      force_password_change boolean,active boolean,token_version integer);
    CREATE TABLE core.filiale_pins (id bigint PRIMARY KEY,display_name text,is_active boolean NOT NULL);
    INSERT INTO public.filialen VALUES (1,'Vreden',true);
    INSERT INTO public.users VALUES (1,'Sandbox Kassenprüfung','Admin','alle','cash-test@example.invalid',false,true,0);
    INSERT INTO core.filiale_pins VALUES (1,'Sandbox Eins',true),(2,'Sandbox Zwei',true);`);
  const migrationDir = path.join(__dirname, '../migrations');
  const files = await readdir(migrationDir);
  for (const prefix of ['010', '012', '014', '015', '016', '017', '018', '019', '025', '026', '061', '067']) {
    const file = files.find(name => name.startsWith(prefix + '_'));
    assert.ok(file, prefix);
    await db.query(await readFile(path.join(migrationDir, file), 'utf8'));
  }
  await db.query(`GRANT USAGE ON SCHEMA public,core,controlling TO sandbox_app;
    GRANT SELECT ON ALL TABLES IN SCHEMA public,core,controlling TO sandbox_app;
    GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA core,controlling TO sandbox_app;
    GRANT UPDATE ON public.users,core.app_runtime_control TO sandbox_app;
    GRANT INSERT,UPDATE ON core.cash_business_days,controlling.cash_workflow_drafts TO sandbox_app;
    GRANT INSERT ON core.cash_safe_counts TO sandbox_app;`);
  await db.query(`INSERT INTO core.cash_drawer_closings
    (branch_id,business_date,drawer_number,employee_pin_id,opening_balance_cents,counted_total_cents,difference_cents,
      bank_amount_cents,bank_note_counts,closed_at)
    VALUES (1,$1,1,1,0,500,0,500,'{"500":1}',$1::date + time '18:00')`, [businessDate]);
  await db.query(`INSERT INTO core.cash_safe_counts
    (branch_id,business_date,count_type,counter_pin_id,recorder_pin_id,standard_balance_cents,base_balance_cents,
      balance_before_skim_cents,expected_balance_cents,counted_total_cents,difference_cents,denomination_counts,
      eurocontrol_total_cents,completed_at)
    SELECT 1,$1,kind,1,2,250000,250000,250000,250000,250000,0,'{}',250000,$1::date + at_time
    FROM (VALUES ('morning',time '08:00'),('handover',time '14:00')) AS counts(kind,at_time)`, [businessDate]);
}

async function waitForLock(client, count) {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    await client.query('SELECT pg_stat_clear_snapshot()');
    const { rows: [result] } = await client.query(`SELECT count(*)::int AS waiting FROM pg_stat_activity
      WHERE application_name=$1 AND cardinality(pg_blocking_pids(pid))>0`, [applicationName]);
    if (result.waiting >= count) return;
    await delay(25);
  }
  assert.fail('Abschlussanfragen haben nicht auf die PostgreSQL-Sperre gewartet.');
}

test('3.0 sperrt alte Daten und ungültige Sitzungen und finalisiert einen Geschäftstag nur einmal',
  { skip: !migratorPass || !runtimePass, timeout: 30000 }, async (t) => {
    assert.match(migratorPass, /^sandbox-/);
    assert.match(runtimePass, /^sandbox-/);
    const config = { host: '127.0.0.1', port: 5432, database, statement_timeout: 8000 };
    const owner = new Pool({ ...config, user: 'sandbox_migrator', password: migratorPass });
    const appPool = new Pool({ ...config, user: 'sandbox_app', password: runtimePass, application_name: applicationName });
    t.after(() => owner.end());
    t.after(() => appPool.end());
    await fixture(owner);
    process.env.JWT_SECRET = randomBytes(32).toString('hex');
    verifyToken.configureDefault({ pool: appPool, jwtSecret: process.env.JWT_SECRET });
    require.cache[require.resolve('../db')] = { exports: appPool };
    const app = express();
    app.use(express.json(), require('../routes/tageskasse'));
    const server = app.listen(0, '127.0.0.1');
    t.after(() => new Promise(resolve => server.close(resolve)));
    await once(server, 'listening');
    let tokenVersion = 0;
    let lifetime = 600;
    async function request(url, method = 'GET', body) {
      const token = jwt.sign({ id: 1, tokenVersion, sessionEpoch: 0 }, process.env.JWT_SECRET, { expiresIn: lifetime });
      const response = await fetch(`http://127.0.0.1:${server.address().port}${url}`, {
        method, headers: { Authorization: `Bearer ${token}`, 'X-Cash-Branch': 'Vreden',
          'X-Cash-Business-Date': businessDate, 'Content-Type': 'application/json' },
        body: body && JSON.stringify(body), signal: AbortSignal.timeout(12000),
      });
      return { status: response.status, body: await response.json() };
    }
    const input = {
      workflowVersion: 'v2', bankPayoutConfirmed: true, safeBagConfirmed: true,
      dailyMetrics: { dailyRevenueCents: 5000, customerCount: 5, averageReceiptCents: 1000, eurocontrolBankCents: 500 },
      approvalProofTokens: [1, 2].map(pinId => jwt.sign({ type: 'cash-pin-proof', pinId, branchId: 1 }, process.env.JWT_SECRET, { expiresIn: 600 })),
    };
    async function refresh(expectedRevision = 0) {
      const context = await request('/day-close/context');
      assert.equal(context.status, 200, JSON.stringify(context.body));
      input.dayRevision = context.body.context.dayRevision;
      input.safeCountId = context.body.context.finalSafeCount?.id;
      const response = await request('/workflow-drafts/day_close/active', 'PUT', {
        expectedRevision, stage: 'process', state: { dayRevision: input.dayRevision, reportData: input.dailyMetrics },
      });
      assert.equal(response.status, 200, JSON.stringify(response.body));
      input.draftRevision = response.body.draft.revision;
    }
    const finalize = (overrides = {}) => request('/day-close/finalize', 'POST', { ...input, ...overrides });
    await refresh();
    const eveningInput = {
      countType: 'closing', dayCloseWorkflow: true, dayRevision: input.dayRevision, previousSafeCountId: null,
      mode: 'full_count', looseMoneyCents: 100000, coinRollCounts: {}, banknoteCounts: {}, eurocontrolTotalCents: 250000,
      counterProofToken: input.approvalProofTokens[0], recorderProofToken: input.approvalProofTokens[1],
    };
    const evening = await request('/safe-counts', 'POST', eveningInput);
    assert.equal(evening.status, 201, JSON.stringify(evening.body));
    input.safeCountId = evening.body.safeCount.id;
    assert.equal((await request('/safe-counts', 'POST', eveningInput)).body.code, 'DAY_CLOSE_CHANGED');
    assert.equal((await finalize({ dayRevision: undefined })).body.code, 'DAY_CLOSE_CHANGED');
    assert.equal((await finalize({ dailyMetrics: { ...input.dailyMetrics, customerCount: 6 } })).body.code, 'DAY_CLOSE_CHANGED');

    const blocker = await owner.connect();
    try {
      async function whileWaiting(change, { count = 1, beforeCommit = async () => {} } = {}) {
        await blocker.query('BEGIN');
        await lockDayCloseInputs(blocker, 1);
        await change();
        const responses = Promise.all(Array.from({ length: count }, () => finalize()));
        try {
          await waitForLock(blocker, count);
          await beforeCommit();
          await blocker.query('COMMIT');
        } catch (error) {
          await blocker.query('ROLLBACK');
          await responses.catch(() => {});
          throw error;
        }
        return responses;
      }

      const [stale] = await whileWaiting(() => blocker.query(`INSERT INTO core.cash_drawer_closings
        (branch_id,business_date,drawer_number,employee_pin_id,opening_balance_cents,counted_total_cents,difference_cents,
          bank_amount_cents,bank_note_counts,closed_at,record_kind,corrects_closing_id,correction_reason,revision_number)
        SELECT branch_id,business_date,drawer_number,employee_pin_id,opening_balance_cents,1000,0,
          1000,'{"500":2}',closed_at,'correction',id,'Synthetische Parallelkorrektur',2
        FROM core.cash_drawer_closings WHERE branch_id=1 AND business_date=$1 AND record_kind='original'`, [businessDate]));
      assert.equal(stale.body.code, 'DAY_CLOSE_CHANGED');
      await refresh(input.draftRevision);
      tokenVersion = 0;
      const [revoked] = await whileWaiting(() => blocker.query('UPDATE public.users SET token_version=1 WHERE id=1'));
      assert.equal(revoked.status, 401, JSON.stringify(revoked.body));
      tokenVersion = 1;
      lifetime = 2;
      const [expired] = await whileWaiting(async () => {}, { beforeCommit: () => delay(2100) });
      assert.equal(expired.status, 401);
      lifetime = 600;
      const replies = await whileWaiting(async () => {}, { count: 2 });
      assert.deepEqual(replies.map(result => result.status).sort(), [200, 201], JSON.stringify(replies));
      assert.deepEqual(replies[0].body.report, replies[1].body.report);
      const { rows: [stored] } = await owner.query(`SELECT d.status,
        jsonb_array_length(d.final_report->'approvals') AS approvals, w.status AS draft_status
        FROM core.cash_business_days d JOIN controlling.cash_workflow_drafts w
        ON w.filiale_id=d.branch_id AND w.business_date=d.business_date WHERE d.business_date=$1`, [businessDate]);
      assert.deepEqual(stored, { status: 'finalized', approvals: 2, draft_status: 'completed' });
    } finally {
      await blocker.query('ROLLBACK').catch(() => {});
      blocker.release();
    }
  });
