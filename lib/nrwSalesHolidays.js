// Gesetzliche Feiertage nach § 2 Abs. 1 Feiertagsgesetz NRW.
const fixedHolidays = {
  '01-01': 'Neujahr',
  '05-01': 'Tag der Arbeit',
  '10-03': 'Tag der Deutschen Einheit',
  '11-01': 'Allerheiligen',
  '12-25': '1. Weihnachtstag',
  '12-26': '2. Weihnachtstag',
};

const movableHolidays = new Map([
  [-2, 'Karfreitag'],
  [1, 'Ostermontag'],
  [39, 'Christi Himmelfahrt'],
  [50, 'Pfingstmontag'],
  [60, 'Fronleichnam'],
]);

function easterSunday(year) {
  // Gregorian Meeus/Jones/Butcher algorithm.
  const lunarCycle = year % 19;
  const century = Math.floor(year / 100);
  const withinCentury = year % 100;
  const solarCorrection = Math.floor(century / 4);
  const lunarCorrection = Math.floor((century + 8) / 25);
  const epact = (19 * lunarCycle + century - solarCorrection
    - Math.floor((century - lunarCorrection + 1) / 3) + 15) % 30;
  const weekdayCorrection = (32 + 2 * (century % 4) + 2 * Math.floor(withinCentury / 4)
    - epact - (withinCentury % 4)) % 7;
  const specialCorrection = Math.floor((lunarCycle + 11 * epact + 22 * weekdayCorrection) / 451);
  const day = epact + weekdayCorrection - 7 * specialCorrection + 114;
  return Date.UTC(year, Math.floor(day / 31) - 1, (day % 31) + 1);
}

function closedSalesHoliday(businessDate, revenueCents) {
  if (!businessDate || revenueCents > 0) return null;

  const fixed = fixedHolidays[businessDate.slice(5)];
  if (fixed) return fixed;
  const month = Number(businessDate.slice(5, 7));
  const year = Number(businessDate.slice(0, 4));
  if (year < 1583 || month < 3 || month > 6) return null;

  const daysFromEaster = (Date.parse(`${businessDate}T00:00:00Z`) - easterSunday(year)) / 86_400_000;
  return movableHolidays.get(daysFromEaster) ?? null;
}

module.exports = { closedSalesHoliday };
