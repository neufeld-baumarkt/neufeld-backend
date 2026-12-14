const test = require('node:test');
const assert = require('node:assert/strict');
const { PDFDocument } = require('pdf-lib');
const ExcelJS = require('exceljs');
const {
  buildTransferReport, renderTransferPdf, renderTransferXlsx,
} = require('../services/alex2TransferReport');

const transfer = {
  id: 1,
  buchungsdatum: '2026-11-02',
  provider: 'TeleCash',
  payment_type: 'EC_CASH',
  referenz: '=TEST-001',
  match_id: 17,
  match_status: 'vorgeschlagen',
  automatisch: true,
  betragCents: 15975,
  rawDifferenzCents: -25,
  differenzCents: -25,
  items: [
    { datum: '2026-11-01', filiale: 'Münster', amountCents: 6000, partial: false },
    { datum: '2026-10-31', filiale: 'Ahaus', amountCents: 10000, partial: true },
  ],
};

test('Monatsbericht übernimmt die gespeicherten Positionen und unterscheidet Vorschlag, Ausgleich und fehlende Zuordnung', () => {
  const settled = {
    ...transfer, id: 2, match_status: 'bestaetigt', differenzCents: 0,
    differenceCarry: { role: 'SOURCE', status: 'AUSGEGLICHEN', amountCents: 25, counterpartDate: '2026-12-01' },
  };
  const unmatched = {
    ...transfer, id: 3, match_id: null, match_status: null,
    rawDifferenzCents: null, differenzCents: null, items: [],
  };
  const report = buildTransferReport(2026, 11, [unmatched, settled, transfer]);
  assert.equal(report.period, 'November 2026');
  assert.equal(report.bookedCents, 47925);
  assert.equal(report.assignedCents, 12000);
  assert.equal(report.unconfirmedCount, 2);
  const [proposal, confirmed, noMatch] = report.entries;
  assert.equal(proposal.status, 'Vorschlag');
  assert.deepEqual(proposal.items, [
    { date: '2026-11-01', branch: 'Münster', cents: 6000, partial: false },
  ]);
  assert.equal(proposal.matchedCents, 6000);
  assert.match(proposal.otherMonthNotes[0], /100,00\s€.*Oktober 2026/);
  assert.equal(confirmed.rawDifferenceCents, -25);
  assert.equal(confirmed.openDifferenceCents, 0);
  assert.match(confirmed.carryNote, /01\.12\.2026/);
  assert.equal(noMatch.status, 'Ohne Zuordnung');
  assert.equal(noMatch.matchedCents, null);
});

test('Jahreswechsel teilt die Tageswerte auf und zählt den Bankeingang nur im Buchungsmonat', () => {
  const acrossYear = {
    ...transfer, buchungsdatum: '2027-01-04',
    items: [
      { datum: '2026-12-30', filiale: 'Telgte', amountCents: 43000, partial: false },
      { datum: '2026-12-31', filiale: 'Ahaus', amountCents: 51000, partial: false },
      { datum: '2027-01-02', filiale: 'Münster', amountCents: 31000, partial: true },
    ],
    betragCents: 124000, rawDifferenzCents: -1000, differenzCents: -1000,
  };
  const december = buildTransferReport(2026, 12, [acrossYear]);
  const january = buildTransferReport(2027, 1, [acrossYear]);
  assert.equal(december.bookedCents, 0);
  assert.equal(january.bookedCents, 124000);
  assert.equal(december.assignedCents, 94000);
  assert.equal(january.assignedCents, 31000);
  assert.equal(december.entries[0].items.length, 2);
  assert.equal(january.entries[0].items.length, 1);
  assert.equal(december.entries[0].openDifferenceCents, -1000);
  assert.equal(january.entries[0].openDifferenceCents, -1000);
  assert.match(december.entries[0].otherMonthNotes[0], /310,00\s€.*Januar 2027/);
  assert.match(january.entries[0].otherMonthNotes[0], /940,00\s€.*Dezember 2026/);

  const withoutJanuarySales = buildTransferReport(2027, 1, [{ ...acrossYear, items: acrossYear.items.slice(0, 2) }]);
  assert.equal(withoutJanuarySales.bookedCents, 124000);
  assert.equal(withoutJanuarySales.entries[0].items.length, 0);
  assert.equal(withoutJanuarySales.entries[0].matchedCents, 0);
});

test('XLSX enthält filterbare Tageswerte, Datumszellen und numerische Beträge ohne Formelauswertung der Referenz', async () => {
  const book = new ExcelJS.Workbook();
  await book.xlsx.load(await renderTransferXlsx(buildTransferReport(2026, 11, [transfer])));
  const summary = book.getWorksheet('Überweisungen');
  const details = book.getWorksheet('Tageswerte');
  assert.ok(summary.autoFilter);
  assert.equal(summary.getCell('E4').value, transfer.referenz);
  assert.equal(summary.getCell('H4').value, 159.75);
  assert.equal(summary.getCell('I4').value, 60);
  assert.equal(summary.getCell('J4').value, -0.25);
  assert.equal(summary.getCell('K4').value, -0.25);
  assert.match(summary.getCell('L4').value, /100,00\s€.*Oktober 2026/);
  assert.equal(details.getCell('C4').value.toISOString(), '2026-11-01T00:00:00.000Z');
  assert.equal(details.getCell('F4').value, 60);
  assert.equal(details.rowCount, 4);
});

test('PDF erzeugt einen Bericht für leere Monate und paginiert lange Sammelüberweisungen', async () => {
  const empty = await PDFDocument.load(await renderTransferPdf(buildTransferReport(2026, 11, [])));
  assert.equal(empty.getPageCount(), 1);
  const long = { ...transfer, referenz: 'TEST'.repeat(80), items: Array(34).fill(transfer.items).flat() };
  const pdf = await PDFDocument.load(await renderTransferPdf(buildTransferReport(2026, 11, [long])));
  assert.equal(pdf.getTitle(), 'Kartenzahlungen - November 2026');
  assert.ok(pdf.getPageCount() >= 2);
});
