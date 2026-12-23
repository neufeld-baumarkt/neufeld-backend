'use strict';

const ExcelJS = require('exceljs');
const { priceToCents } = require('./bevermannArticleMaster');

function value(cell) {
  return cell.value && typeof cell.value === 'object' && 'result' in cell.value
    ? cell.value.result : cell.value;
}

const text = (input) => String(input ?? '').trim();
const decimal = (input) => Number(text(input).replace(',', '.'));

async function previewBevermannPrices(encoded, articles) {
  if (typeof encoded !== 'string' || encoded.length > 650000 || !/^[A-Za-z0-9+/]+={0,2}$/.test(encoded)) {
    throw new Error('Bitte eine XLSX-Datei unter 480 KB auswählen.');
  }
  const workbook = new ExcelJS.Workbook();
  try { await workbook.xlsx.load(Buffer.from(encoded, 'base64')); }
  catch { throw new Error('Die Excel-Preisliste konnte nicht gelesen werden.'); }
  const sheet = workbook.worksheets.find((candidate) =>
    /15\s*Paletten/i.test(candidate.getCell('E1').text)
    && /10\s*Paletten/i.test(candidate.getCell('H1').text)
    && candidate.getCell('F4').text.trim() === 'EK' && candidate.getCell('I4').text.trim() === 'EK');
  if (!sheet || sheet.rowCount > 510) throw new Error('Die erwartete Bevermann-Preisliste mit EK-Spalten F (15 Paletten) und I (10 Paletten) fehlt.');

  const updates = [];
  const issues = [];
  const warnings = [];
  const used = new Set();
  const find = (key, identifier) => identifier ? articles.filter((article) => text(article[key]) === identifier) : [];
  sheet.eachRow((row, rowNumber) => {
    if (rowNumber <= 5) return;
    const ean = text(value(row.getCell(1)));
    const customer = text(value(row.getCell(2)));
    const supplier = text(value(row.getCell(3)));
    const name = text(value(row.getCell(4)));
    if (!ean && !customer && !supplier && !name) return;
    const issue = (message) => issues.push({ row: rowNumber, name, message });
    const byEan = find('ean', ean);
    const byCustomer = find('kunden_art_nr', customer);
    const bySupplier = find('supplier_article_no', supplier);
    const candidates = byEan.length ? byEan : byCustomer.length ? byCustomer : bySupplier;
    if (candidates.length !== 1) return issue('Artikel fehlt oder ist nicht eindeutig zuordenbar.');
    const [article] = candidates;
    const ve15 = decimal(value(row.getCell(5)));
    const ve10 = decimal(value(row.getCell(8)));
    if (ve15 !== article.ve_stueck || ve10 !== article.ve_stueck) return issue('Palettengröße stimmt nicht mit dem Artikelstamm überein.');
    const confirmedEan = byEan.length === 1 && supplier && article.supplier_article_no === supplier;
    const differingCustomer = customer && article.kunden_art_nr && article.kunden_art_nr !== customer;
    if ((ean && article.ean && article.ean !== ean) || (supplier && article.supplier_article_no !== supplier)
      || (!confirmedEan && (differingCustomer || [...byEan, ...byCustomer].some(({ id }) => id !== article.id)))) {
      return issue('Artikelnummern widersprechen dem Artikelstamm.');
    }
    if (confirmedEan && differingCustomer) {
      warnings.push({ row: rowNumber, name, message: 'Neufeld-Art.-Nr. abweichend: Preiszuordnung über EAN, Bevermann-Art.-Nr. und VE; vorhandene Neufeld-Art.-Nr. bleibt erhalten.' });
    }
    if (!article.ean && ean && ean === customer) {
      warnings.push({ row: rowNumber, name, message: 'Die Preisliste enthält die Kunden-Art.-Nr. als EAN-Platzhalter; vorhandener Artikelstamm bleibt erhalten.' });
    }
    if (used.has(article.id)) return issue('Artikel ist mehrfach in der Liste enthalten.');
    const ek15 = decimal(value(row.getCell(6)));
    const ek10 = decimal(value(row.getCell(9)));
    try { priceToCents(ek15); priceToCents(ek10); }
    catch (failure) { return issue(failure.message); }
    used.add(article.id);
    updates.push({ id: article.id, revision: article.revision, name: article.name, ve_stueck: article.ve_stueck,
      oldEk: article.ek_cent / 100, oldEk10: article.ek_10_cent == null ? null : article.ek_10_cent / 100,
      ek_einzel: ek15, ek_10_einzel: ek10 });
  });
  if (!updates.length && !issues.length) throw new Error('Die Preisliste enthält keine Artikel.');
  return { updates, issues, warnings };
}

module.exports = { previewBevermannPrices };
