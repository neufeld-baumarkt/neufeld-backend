'use strict';

const assert = require('node:assert/strict');
const test = require('node:test');
const { listBevermannArticles, saveBevermannArticle, saveBevermannPrices } = require('./bevermannArticleMaster');

const baseline = [
  { id: 'test-a', supplier_article_no: 'TEST-DUP', kunden_art_nr: 'TEST-A', name: 'Test A', ean: null, ve_stueck: 5, ek_cent: 200, orderable: true },
  { id: 'test-b', supplier_article_no: 'TEST-DUP', kunden_art_nr: 'TEST-B', name: 'Test B', ean: null, ve_stueck: 4, ek_cent: 120, orderable: true },
  { id: 'test-c', supplier_article_no: 'TEST-C', kunden_art_nr: null, name: 'Test C', ean: null, ve_stueck: 3, ek_cent: 40, orderable: false },
];

function fakeDatabase() {
  const revisions = new Map();
  const client = {
    async query(sql, params) {
      if (sql.includes('DISTINCT ON')) return { rows: [...revisions.values()] };
      if (sql.startsWith('INSERT INTO')) {
        const [article_id, revision, article] = params;
        revisions.set(article_id, { article_id, revision, article: JSON.parse(article) });
      } else {
        assert.match(sql, /^(BEGIN|SELECT pg_advisory_xact_lock|COMMIT|ROLLBACK)/);
      }
      return { rows: [] };
    },
    release() {},
  };
  return { query: client.query, connect: async () => client };
}

test('EK edits keep the existing duplicate repairable and update the order catalog', async () => {
  const db = fakeDatabase();
  const save = (changes) => saveBevermannArticle({ db, baseline, user: 'Test', ...changes });
  const original = { ...baseline[0], ek_einzel: 3.49 };
  const edited = await save({ id: original.id, revision: 0, article: original });
  assert.equal(edited.ek_pro_karton, 17.45);
  assert.equal(edited.orderable, true);
  assert.equal((await listBevermannArticles(db, baseline))[0].ek_cent, 349);
  await assert.rejects(save({ id: original.id, revision: 0, article: original }), { statusCode: 409 });
  await assert.rejects(save({ article: { ...original, kunden_art_nr: 'TEST-NEW' } }), { statusCode: 409 });
});

test('an inactive article needs a Neufeld number before it can enter the order catalog', async () => {
  const db = fakeDatabase();
  const save = (changes) => saveBevermannArticle({ db, baseline, user: 'Test', ...changes });
  await assert.rejects(save({ id: 'test-c', revision: 0, active: true }), { statusCode: 400 });
  const repaired = await save({ id: 'test-c', revision: 0, article: { ...baseline[2], kunden_art_nr: 'TEST-NEW', ek_einzel: 2 } });
  assert.equal(repaired.aktiv, false);
  const activated = await save({ id: repaired.id, revision: repaired.revision, active: true });
  assert.equal(activated.orderable, true);
  const deactivated = await save({ id: repaired.id, revision: activated.revision, active: false });
  assert.equal(deactivated.orderable, false);
  assert.equal(deactivated.ek_einzel, 2);
});

test('beide EK-Preisgruppen werden atomar und revisionsgesichert aktualisiert', async () => {
  const db = fakeDatabase();
  const updates = [
    { id: 'test-a', revision: 0, ve_stueck: 5, ek_einzel: 2.15, ek_10_einzel: 2.45 },
    { id: 'test-b', revision: 0, ve_stueck: 4, ek_einzel: 1.25, ek_10_einzel: 1.35 },
  ];
  await assert.rejects(saveBevermannPrices({ db, baseline, user: 'Test', updates: [updates[0], { ...updates[1], revision: 8 }] }), { statusCode: 409 });
  assert.equal((await listBevermannArticles(db, baseline))[0].revision, 0);
  const saved = await saveBevermannPrices({ db, baseline, user: 'Test', updates });
  assert.deepEqual(saved.map(({ ek_cent, ek_10_cent, revision }) => [ek_cent, ek_10_cent, revision]), [[215, 245, 1], [125, 135, 1]]);
  assert.equal(saved[0].ek_10_pro_karton, 12.25);
  await assert.rejects(saveBevermannPrices({ db, baseline, user: 'Test', updates }), { statusCode: 409 });
});
