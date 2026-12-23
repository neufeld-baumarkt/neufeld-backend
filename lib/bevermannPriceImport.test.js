'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const ExcelJS = require('exceljs');
const { previewBevermannPrices } = require('./bevermannPriceImport');

const articles = [
  { id: 'test-a', ean: '9999999999999', kunden_art_nr: 'TEST-A', supplier_article_no: 'TEST-1', name: 'Test A', ve_stueck: 5, revision: 3, ek_cent: 200 },
  { id: 'test-b', ean: '9999999999998', kunden_art_nr: 'TEST-B', supplier_article_no: 'TEST-2', name: 'Test B', ve_stueck: 6, revision: 0, ek_cent: 300, ek_10_cent: 355 },
];

async function workbook(rows) {
  const book = new ExcelJS.Workbook();
  const sheet = book.addWorksheet('Preise');
  sheet.getCell('E1').value = 'Mindestbestellung 15 Paletten (VE)';
  sheet.getCell('H1').value = 'Mindestbestellung bis 10 Paletten (VE)';
  sheet.getCell('F4').value = 'EK';
  sheet.getCell('I4').value = 'EK';
  rows.forEach((row, index) => { sheet.getRow(index + 6).values = row; });
  return Buffer.from(await book.xlsx.writeBuffer()).toString('base64');
}

test('importiert beide EK-Spalten der Excel-Liste samt Artikelversion für die Vorschau', async () => {
  const encoded = await workbook([
    [9999999999999, 'TEST-A', 'TEST-1', 'Test A', 5, 2.15, 5, 5, '2,45', 5],
    ['9999999999998', 'TEST-B', 'TEST-2', 'Test B', 6, 3.10, 5, 6, 3.60, 5],
  ]);
  const result = await previewBevermannPrices(encoded, articles);
  assert.deepEqual(result.issues, []);
  assert.deepEqual(result.updates.map((item) => [item.id, item.revision, item.ek_einzel, item.ek_10_einzel]), [
    ['test-a', 3, 2.15, 2.45], ['test-b', 0, 3.10, 3.60],
  ]);
});

test('widersprüchliche Nummern, VE-Abweichungen und doppelte Zuordnungen werden nicht übernommen', async () => {
  const encoded = await workbook([
    ['9999999999999', 'TEST-B', 'TEST-2', 'Konflikt', 5, 1, 2, 5, 1, 2],
    ['9999999999998', 'TEST-B', 'TEST-2', 'VE falsch', 6, 1, 2, 7, 1, 2],
    ['9999999999999', 'TEST-A', 'TEST-1', 'Test A', 5, 1, 2, 5, 1, 2],
    ['9999999999999', 'TEST-A', 'TEST-1', 'Doppelt', 5, 1, 2, 5, 1, 2],
    ['9999999999997', 'UNBEKANNT', 'TEST-X', 'Fehlt', 5, 1, 2, 5, 1, 2],
  ]);
  const result = await previewBevermannPrices(encoded, articles);
  assert.equal(result.updates.length, 1);
  assert.deepEqual(result.issues.map(({ row }) => row), [6, 7, 9, 10]);
  await assert.rejects(previewBevermannPrices('YQ==', articles), /Excel-Preisliste/);
});

test('abweichende Kundennummern werden bei eindeutiger EAN, Lieferantennummer und VE gemeldet, EK bleibt zuordenbar', async () => {
  const encoded = await workbook([
    ['9999999999999', 'TEST-B', 'TEST-1', 'Test A', 5, 2.15, 5, 5, 2.45, 5],
    ['9999999999998', 'TEST-A', 'TEST-2', 'Test B', 6, 3.10, 5, 6, 3.60, 5],
  ]);
  const result = await previewBevermannPrices(encoded, articles);
  assert.deepEqual(result.issues, []);
  assert.equal(result.warnings.length, 2);
  assert.deepEqual(result.updates.map(({ id }) => id), ['test-a', 'test-b']);
});
