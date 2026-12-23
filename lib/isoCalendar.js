function getIsoWeeksInYear(year) {
  const firstDay = new Date(Date.UTC(year, 0, 1)).getUTCDay();
  const leapYear = new Date(Date.UTC(year, 1, 29)).getUTCMonth() === 1;
  return firstDay === 4 || (firstDay === 3 && leapYear) ? 53 : 52;
}

module.exports = { getIsoWeeksInYear };
