const { calculateSafeTotal, BANKNOTE_VALUES_CENTS, COIN_ROLL_VALUES_CENTS } = require('./cashSafePolicy');

function issue(message, statusCode = 400) {
  return Object.assign(new Error(message), { statusCode });
}

function cents(value, message) {
  if (!Number.isSafeInteger(value) || value < 0) throw issue(message);
  return value;
}

function denominationCounts(input, allowed) {
  if (!input || typeof input !== 'object' || Array.isArray(input)) throw issue('Die Stückelung fehlt.');
  return Object.fromEntries(Object.entries(input).map(([unit, quantity]) => {
    if (!allowed.includes(unit)) throw issue('Die Stückelung enthält einen ungültigen Geldwert.');
    return [unit, cents(quantity, 'Stückzahlen müssen ganze, nicht negative Zahlen sein.')];
  }));
}

const noteUnits = BANKNOTE_VALUES_CENTS.map(String);

function banknoteTotal(counts) {
  const notes = denominationCounts(counts, noteUnits);
  return Object.entries(notes).reduce((sum, [unit, quantity]) => sum + Number(unit) * quantity, 0);
}

function mayOverrideBankControl(user) {
  const name = String(user?.name ?? '').trim().replace(/\s+/g, ' ').toLocaleLowerCase('de-DE');
  return ['Admin', 'Geschäftsführer'].includes(user?.role)
    && ['peter neufeld', 'alex neufeld'].includes(name);
}

function bankReleaseDetails({ access, bookedCents, closings }, input, user) {
  if (input.override === true) {
    if (!mayOverrideBankControl(user)) throw issue('Nur Peter oder Alex kann die Bankkontrolle aufheben.', 403);
    const reason = String(input.reason ?? '').trim();
    if (reason.length < 5 || reason.length > 1000) throw issue('Bitte begründe die Ausnahme (5 bis 1.000 Zeichen).');
    return { method:'override', reason, bookedCents };
  }
  if (bookedCents === null) throw issue('Für diesen Abschluss fehlt der verbindliche BaB-Betrag.', 409);
  if (access === true) return { method:'evening_count', bookedCents };
  if (!closings.length || !Array.isArray(input.drawerCounts) || input.drawerCounts.length !== closings.length) {
    throw issue('Bitte zähle alle zugehörigen Einzelabrechnungen.', 409);
  }
  const drawerCounts = closings.map(({ id, drawerNumber, expectedCents }) => {
    const entries = input.drawerCounts.filter((item) => item?.id === id);
    const countedCents = cents(entries.length === 1 ? entries[0].countedCents : null, 'Bitte den gezählten Betrag je Einzelabrechnung eingeben.');
    if (countedCents !== expectedCents) throw issue(`Die Zählung für Lade ${drawerNumber} weicht von der Einzelabrechnung ab.`, 409);
    return { id, drawerNumber, expectedCents, countedCents };
  });
  const notes = denominationCounts(input.banknoteCounts, noteUnits);
  const countedBankCents = Object.entries(notes).reduce((sum, [unit, quantity]) => sum + Number(unit) * quantity, 0);
  if (!Object.keys(notes).length || countedBankCents !== bookedCents) throw issue('Die gezählte Bankstückelung stimmt nicht mit dem gebuchten BaB überein.', 409);
  return { method:'physical_count', bookedCents, drawerCounts, banknoteCounts:notes, countedBankCents };
}

function independentRecountDetails(input, settings) {
  const safe = input.safe;
  const countedSafe = calculateSafeTotal({
    fixedDrawerCents:settings.fixed_drawer_cents,
    littleBerthaCents:settings.little_bertha_cents,
    looseMoneyCents:cents(safe?.looseMoneyCents, 'Bitte loses Geld im Tresor eingeben.'),
    coinRollCounts:denominationCounts(safe?.rollCounts, Object.keys(COIN_ROLL_VALUES_CENTS)),
    banknoteCounts:denominationCounts(safe?.noteCounts, noteUnits),
  });
  if (!Array.isArray(input.bags) || input.bags.length > 50) throw issue('Bitte die gezählten SafeBags angeben.');
  const bags = input.bags.map((bag) => {
    const label = typeof bag?.label === 'string' ? bag.label.trim() : '';
    if (!label || label.length > 100) throw issue('Bitte jeden SafeBag eindeutig benennen.');
    return { label, countedCents:cents(bag.countedCents, 'Bitte den gezählten SafeBag-Betrag eingeben.') };
  });
  if (new Set(bags.map(({label}) => label.toLocaleLowerCase('de-DE'))).size !== bags.length) throw issue('Bitte jeden SafeBag nur einmal erfassen.');
  const bagTotalCents = bags.reduce((sum, bag) => sum + bag.countedCents, 0);
  const totalCents = countedSafe.countedTotalCents + bagTotalCents;
  cents(totalCents, 'Die Gesamtsumme ist zu groß.');
  return { safe:countedSafe, bags, bagTotalCents, totalCents };
}

module.exports = { banknoteTotal, bankReleaseDetails, independentRecountDetails, mayOverrideBankControl };
