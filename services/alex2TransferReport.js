const { PDFDocument, StandardFonts, rgb } = require('pdf-lib');
const ExcelJS = require('exceljs');

const paymentLabels = { EC_CASH: 'EC-Cash', KREDITKARTE: 'Kreditkarte' };
const statusLabels = {
  bestaetigt: 'Bestätigt', vorgeschlagen: 'Vorschlag', vertagt: 'Vertagt', abgelehnt: 'Abgelehnt',
};
const currency = new Intl.NumberFormat('de-DE', { style: 'currency', currency: 'EUR' });
const displayDate = (date) => date ? date.split('-').reverse().join('.') : '';
const euros = (cents) => cents == null ? '-' : currency.format(cents / 100);
const excelAmount = (cents) => cents == null ? null : cents / 100;
const excelDate = (date) => date ? new Date(date + 'T00:00:00Z') : null;
const monthFormat = new Intl.DateTimeFormat('de-DE', { month: 'long', year: 'numeric', timeZone: 'UTC' });

function buildTransferReport(year, month, transfers) {
  const monthKey = `${year}-${String(month).padStart(2, '0')}`;
  const period = monthFormat.format(excelDate(monthKey + '-01'));
  const entries = [...transfers]
    .sort((a, b) => a.buchungsdatum.localeCompare(b.buchungsdatum) || String(a.id).localeCompare(String(b.id)))
    .map((transfer, index) => {
      const allItems = transfer.items.map((item) => ({
        date: item.datum,
        branch: item.filiale,
        cents: Number(item.amountCents),
        partial: item.partial,
      }));
      const items = allItems.filter((item) => item.date.slice(0, 7) === monthKey);
      const amountsByOtherMonth = new Map();
      for (const { date, cents } of allItems) {
        const key = date.slice(0, 7);
        if (key !== monthKey) amountsByOtherMonth.set(key, (amountsByOtherMonth.get(key) ?? 0) + cents);
      }
      const otherMonthNotes = [...amountsByOtherMonth].sort(([a], [b]) => a.localeCompare(b))
        .map(([key, cents]) => `Weitere ${euros(cents)} gehören zu ${monthFormat.format(excelDate(key + '-01'))}.`);
      const carry = transfer.differenceCarry;
      let carryNote = '';
      if (carry?.status === 'OFFEN') {
        carryNote = `Fehlbetrag ${euros(carry.amountCents)} offen`;
      } else if (carry?.status === 'AUSGEGLICHEN') {
        carryNote = carry.role === 'SOURCE'
          ? `Ausgeglichen durch Buchung vom ${displayDate(carry.counterpartDate)} (${euros(carry.amountCents)})`
          : `Gleicht Fehlbetrag vom ${displayDate(carry.counterpartDate)} aus (${euros(carry.amountCents)})`;
      }
      return {
        number: index + 1,
        bookingDate: transfer.buchungsdatum,
        provider: transfer.provider,
        paymentType: paymentLabels[transfer.payment_type] || transfer.payment_type,
        referenceLabel: transfer.referenz ? 'Bankreferenz' : 'Buchungs-ID',
        referenceValue: transfer.referenz || String(transfer.id),
        status: statusLabels[transfer.match_status || transfer.status] || 'Ohne Zuordnung',
        confirmed: transfer.match_status === 'bestaetigt',
        origin: transfer.match_id ? (transfer.automatisch ? 'Match-Engine' : 'Manuell') : '',
        amountCents: transfer.betragCents,
        bookedCents: transfer.buchungsdatum.slice(0, 7) === monthKey ? transfer.betragCents : null,
        matchedCents: allItems.length ? items.reduce((total, item) => total + item.cents, 0) : null,
        rawDifferenceCents: transfer.rawDifferenzCents,
        openDifferenceCents: transfer.differenzCents,
        carryNote,
        otherMonthNotes,
        items,
      };
    });
  return {
    period,
    entries,
    bookedCents: entries.reduce((total, entry) => total + (entry.bookedCents ?? 0), 0),
    assignedCents: entries.reduce((total, entry) => total + (entry.matchedCents ?? 0), 0),
    unconfirmedCount: entries.filter((entry) => !entry.confirmed).length,
  };
}

async function renderTransferPdf(report) {
  const doc = await PDFDocument.create();
  doc.setTitle(`Kartenzahlungen - ${report.period}`);
  const regular = await doc.embedFont(StandardFonts.Helvetica);
  const bold = await doc.embedFont(StandardFonts.HelveticaBold);
  const ink = rgb(0.13, 0.17, 0.23);
  const muted = rgb(0.31, 0.37, 0.44);
  const accent = rgb(0.45, 0.05, 0.10);
  const normal = {
    fill: rgb(0.97, 0.98, 0.99), border: rgb(0.76, 0.82, 0.87), table: rgb(0.91, 0.94, 0.97),
  };
  const attention = {
    fill: rgb(1, 0.98, 0.94), border: rgb(0.86, 0.75, 0.55), table: rgb(0.97, 0.93, 0.85),
  };
  const [width, height] = [595.28, 841.89];
  const left = 42;
  const right = width - left;
  const bottom = 54;
  const pageBodyTop = height - 127;
  const inset = 14;
  const cardWidth = right - left;
  const cardHeaderHeight = 61;
  const cardBottomPadding = 12;
  const noteHeight = 15;
  const tableHeaderHeight = 24;
  const itemHeight = 19;
  let page;
  let y;

  function pdfText(value) {
    return [...String(value ?? '').replace(/\s+/gu, ' ')].map((character) => {
      try {
        regular.encodeText(character);
        return character;
      } catch {
        return `[U+${character.codePointAt(0).toString(16).toUpperCase()}]`;
      }
    }).join('');
  }

  function line(value, x, { size = 10, font = regular, color = ink, alignRight = false } = {}) {
    const text = pdfText(value);
    page.drawText(text, {
      x: alignRight ? x - font.widthOfTextAtSize(text, size) : x,
      y, size, font, color,
    });
  }

  function startPage() {
    page = doc.addPage([width, height]);
    y = height - 46;
    line('NEUFELD BAUMARKT', left, { size: 10, font: bold, color: accent });
    line(report.period, right, { size: 10, font: bold, color: accent, alignRight: true });
    y -= 30;
    line('Abgleich der Kartenzahlungen', left, { size: 23, font: bold });
    y -= 20;
    line('Monatsbericht nach Umsatzmonat', left, { size: 10, color: muted });
    y = pageBodyTop;
  }

  function drawCardBackground(height, palette) {
    const r = 9;
    page.drawSvgPath(
      `M ${r} 0 H ${cardWidth - r} Q ${cardWidth} 0 ${cardWidth} ${r}
       V ${height - r} Q ${cardWidth} ${height} ${cardWidth - r} ${height}
       H ${r} Q 0 ${height} 0 ${height - r} V ${r} Q 0 0 ${r} 0 Z`,
      { x: left, y, color: palette.fill, borderColor: palette.border, borderWidth: 0.8 },
    );
  }

  function drawItems(items, palette) {
    page.drawRectangle({
      x: left + inset, y: y - 19, width: cardWidth - 2 * inset, height: 19, color: palette.table,
    });
    y -= 13;
    line('Umsatztag', left + inset + 7, { font: bold });
    line('Filiale', left + 125, { font: bold });
    line('Zuordnung', left + 290, { font: bold });
    line('Betrag', right - inset - 7, { font: bold, alignRight: true });
    y -= tableHeaderHeight;
    for (const item of items) {
      line(displayDate(item.date), left + inset + 7);
      line(item.branch, left + 125);
      line(item.partial ? 'Teilbetrag' : 'Tageswert', left + 290);
      line(euros(item.cents), right - inset - 7, { alignRight: true });
      y -= itemHeight;
    }
  }

  startPage();
  line(`${report.entries.length} Sammelüberweisungen  |  ${report.unconfirmedCount} ohne bestätigte Zuordnung`, left);
  y -= 19;
  line(`Zuordnungen im Umsatzmonat: ${euros(report.assignedCents)}`, left, { font: bold });
  line(`Bankeingänge im Berichtsmonat: ${euros(report.bookedCents)}`, right, { font: bold, alignRight: true });
  y -= 24;
  if (!report.entries.length) line('Für diesen Monat liegen keine Sammelüberweisungen vor.', left);

  for (const entry of report.entries) {
    const title = `Sammelüberweisung ${String(entry.number).padStart(2, '0')}`;
    const hasOpenDifference = entry.openDifferenceCents != null && entry.openDifferenceCents !== 0;
    const palette = hasOpenDifference || !entry.confirmed ? attention : normal;
    const notes = [
      { text: [entry.status, entry.origin].filter(Boolean).join(' · ') },
      { text: `${entry.referenceLabel}: ${entry.referenceValue}` },
      { text: entry.matchedCents == null ? 'Keine Tageswerte zugeordnet.'
        : `Zuordnung in diesem Umsatzmonat: ${euros(entry.matchedCents)}` },
      ...entry.otherMonthNotes.map((text) => ({ text, emphasis: true })),
      { text: entry.bookedCents == null ? 'Bankeingang in einem anderen Monat.' : '' },
      { text: entry.carryNote || (hasOpenDifference ? `Offene Differenz der Überweisung: ${euros(entry.openDifferenceCents)}`
        : entry.rawDifferenceCents === 0 ? 'Keine Differenz der Überweisung' : ''), emphasis: true, warning: hasOpenDifference },
      { text: entry.carryNote && !hasOpenDifference && entry.rawDifferenceCents
        ? `Ursprüngliche Differenz: ${euros(entry.rawDifferenceCents)}` : '' },
    ].filter(({ text }) => text);

    // Bank references without spaces must also fit inside the card.
    const noteLines = notes.flatMap(({ text, emphasis, warning }) => {
      const lines = [];
      const font = emphasis ? bold : regular;
      const lineWidth = cardWidth - 2 * inset;
      let remainder = pdfText(text);
      while (font.widthOfTextAtSize(remainder, 10) > lineWidth) {
        let end = 1;
        while (font.widthOfTextAtSize(remainder.slice(0, end + 1), 10) <= lineWidth) end++;
        const space = remainder.lastIndexOf(' ', end);
        if (space > 0) end = space;
        lines.push(remainder.slice(0, end));
        remainder = remainder.slice(end).trimStart();
      }
      return [...lines, remainder].map((text) => ({ text, font, warning }));
    });
    const frameHeight = cardHeaderHeight + cardBottomPadding;
    const firstItemHeight = tableHeaderHeight + itemHeight;
    const itemsHeight = entry.items.length ? tableHeaderHeight + entry.items.length * itemHeight : 0;
    const fullHeight = frameHeight + noteLines.length * noteHeight + itemsHeight;
    const minimumHeight = fullHeight <= pageBodyTop - bottom ? fullHeight
      : frameHeight + Math.min(noteLines.length, 3) * noteHeight + (entry.items.length ? firstItemHeight : 0);
    if (y - minimumHeight < bottom) startPage();

    let noteIndex = 0;
    let itemIndex = 0;
    let continued = false;
    do {
      const available = y - bottom - frameHeight;
      const notesOnPage = Math.min(noteLines.length - noteIndex, Math.floor(available / noteHeight));
      const itemSpace = available - notesOnPage * noteHeight;
      const itemsOnPage = itemSpace < firstItemHeight ? 0
        : Math.min(entry.items.length - itemIndex, Math.floor((itemSpace - tableHeaderHeight) / itemHeight));
      const cardHeight = frameHeight + notesOnPage * noteHeight
        + (itemsOnPage ? tableHeaderHeight + itemsOnPage * itemHeight : 0);
      const nextTop = y - cardHeight - 14;
      drawCardBackground(cardHeight, palette);
      y -= 21;
      line(continued ? `${title} (Fortsetzung)` : title, left + inset, { size: 12, font: bold, color: accent });
      y -= 21;
      line(`${displayDate(entry.bookingDate)}   |   ${entry.provider} / ${entry.paymentType}`, left + inset, { size: 11, font: bold });
      line(`Bankeingang  ${euros(entry.amountCents)}`, right - inset, { size: 11, font: bold, alignRight: true });
      y -= cardHeaderHeight - 42;
      for (const { text, font, warning } of noteLines.slice(noteIndex, noteIndex + notesOnPage)) {
        line(text, left + inset, { font, color: warning ? accent : muted });
        y -= noteHeight;
      }
      noteIndex += notesOnPage;
      if (itemsOnPage) drawItems(entry.items.slice(itemIndex, itemIndex + itemsOnPage), palette);
      itemIndex += itemsOnPage;
      continued = noteIndex < noteLines.length || itemIndex < entry.items.length;
      if (continued) startPage();
      else y = nextTop;
    } while (continued);
  }

  const pages = doc.getPages();
  pages.forEach((current, index) => {
    page = current;
    y = 31;
    line('Alex 2 · Abgleich der Kartenzahlungen', left, { size: 9, color: muted });
    line(`Seite ${index + 1} von ${pages.length}`, right, { size: 9, color: muted, alignRight: true });
  });
  return doc.save();
}

async function renderTransferXlsx(report) {
  const book = new ExcelJS.Workbook();
  function addSheet(name, columns, context) {
    const sheet = book.addWorksheet(name, { views: [{ state: 'frozen', ySplit: 3 }] });
    sheet.columns = columns.map(([, width, numFmt]) => ({ width, style: { numFmt } }));
    sheet.mergeCells(1, 1, 1, columns.length);
    sheet.getCell('A1').value = `Kartenzahlungen - ${report.period}`;
    sheet.getCell('A1').font = { bold: true, size: 16, color: { argb: 'FF730D1A' } };
    sheet.getRow(1).height = 25;
    sheet.mergeCells(2, 1, 2, columns.length);
    sheet.getCell('A2').value = context;
    const header = sheet.addRow(columns.map(([label]) => label));
    header.font = { bold: true, color: { argb: 'FFFFFFFF' } };
    header.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF730D1A' } };
    header.height = 21;
    return sheet;
  }

  const date = 'dd"."mm"."yyyy';
  const money = '#,##0.00 "€";-#,##0.00 "€"';
  const transfers = addSheet('Überweisungen', [
    ['Nr.', 8], ['Buchungsdatum', 17, date], ['Dienstleister', 16], ['Zahlungsart', 16], ['Bankreferenz / Buchungs-ID', 38],
    ['Status', 21], ['Zuordnung durch', 20], ['Bankeingang gesamt', 22, money], ['Zuordnung im Monat', 23, money],
    ['Differenz gesamt', 19, money], ['Offen je Überweisung', 23, money],
    ['Andere Umsatzmonate', 53], ['Ausgleichshinweis', 55],
  ], `Zuordnungen im Umsatzmonat: ${euros(report.assignedCents)} · Bankeingänge im Berichtsmonat: ${euros(report.bookedCents)} · ${report.unconfirmedCount} ohne bestätigte Zuordnung`);
  const details = addSheet('Tageswerte', [
    ['Überweisung Nr.', 19], ['Buchungsdatum', 17, date], ['Umsatztag', 16, date],
    ['Filiale', 18], ['Zuordnung', 16], ['Betrag', 18, money], ['Status', 21],
  ], 'Tageswerte des ausgewählten Umsatzmonats. Die Nummer verbindet sie mit der jeweiligen Sammelüberweisung.');
  for (const entry of report.entries) {
    const row = transfers.addRow([
      entry.number, excelDate(entry.bookingDate), entry.provider, entry.paymentType, entry.referenceValue,
      entry.status, entry.origin || null, excelAmount(entry.amountCents), excelAmount(entry.matchedCents),
      excelAmount(entry.rawDifferenceCents), excelAmount(entry.openDifferenceCents),
      entry.otherMonthNotes.join('\n') || null, entry.carryNote || null,
    ]);
    row.getCell(5).alignment = { wrapText: true };
    row.getCell(12).alignment = { wrapText: true };
    row.getCell(13).alignment = { wrapText: true };
    if (entry.openDifferenceCents) {
      row.getCell(11).font = { bold: true, color: { argb: 'FF730D1A' } };
      row.getCell(11).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFFFF0D8' } };
    }
    for (const item of entry.items) {
      details.addRow([
        entry.number, excelDate(entry.bookingDate), excelDate(item.date), item.branch,
        item.partial ? 'Teilbetrag' : 'Tageswert', excelAmount(item.cents), entry.status,
      ]);
    }
  }
  for (const sheet of [transfers, details]) {
    sheet.autoFilter = { from: { row: 3, column: 1 }, to: { row: sheet.rowCount, column: sheet.columnCount } };
  }
  return book.xlsx.writeBuffer();
}

module.exports = { buildTransferReport, renderTransferPdf, renderTransferXlsx };
