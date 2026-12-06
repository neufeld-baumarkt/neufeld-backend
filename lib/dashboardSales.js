const { closedSalesHoliday } = require('./nrwSalesHolidays');

function asDate(value) {
  return new Date(`${value}T00:00:00Z`);
}

function isoDate(date) {
  return date.toISOString().slice(0, 10);
}

function isSalesDate(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value) || value < '0001-01-01') return false;
  const date = asDate(value);
  return !Number.isNaN(date.getTime()) && isoDate(date) === value;
}

function shiftDays(date, days) {
  const result = new Date(date);
  result.setUTCDate(result.getUTCDate() + days);
  return result;
}

async function nextSalesEntryDate(businessDate, today, hasRevenue) {
  const end = asDate(today);
  for (let date = shiftDays(asDate(businessDate), 1); date <= end; date = shiftDays(date, 1)) {
    if (date.getUTCDay() === 0) continue;
    const candidate = isoDate(date);
    if (!closedSalesHoliday(candidate) || await hasRevenue(candidate)) return candidate;
  }
  return null;
}

function weekStart(date) {
  return shiftDays(date, -((date.getUTCDay() + 6) % 7));
}

function calendarStart(year, month = 0, day = 1) {
  const date = new Date(0);
  date.setUTCFullYear(year, month, day);
  return date;
}

function previousSalesDate(businessDate) {
  const date = asDate(businessDate);
  const weekYear = shiftDays(weekStart(date), 3).getUTCFullYear();
  if (weekYear <= 1) return null;

  // The ISO week containing 4 January is week 1.
  const start = weekStart(calendarStart(weekYear, 0, 4));
  const previousYearStart = weekStart(calendarStart(weekYear - 1, 0, 4));
  const previous = new Date(Number(previousYearStart) + (date - start));
  return previous < start ? isoDate(previous) : null;
}

function salesPeriodRange(businessDate, period, today) {
  const date = asDate(businessDate);
  const year = date.getUTCFullYear();
  const month = date.getUTCMonth();
  const start = period === 'week' ? weekStart(date) : calendarStart(year, period === 'month' ? month : 0);
  const next = period === 'week' ? shiftDays(start, 7) : (
    period === 'month' ? calendarStart(year, month + 1) : calendarStart(year + 1)
  );
  const endDate = isoDate(shiftDays(next, -1));
  const nextDate = isoDate(next);
  return {
    startDate: isoDate(start),
    endDate,
    throughDate: endDate < today ? endDate : today,
    previousDate: start.getUTCFullYear() === 1 && start.getUTCMonth() === 0 && start.getUTCDate() === 1
      ? null : isoDate(shiftDays(start, -1)),
    nextDate: /^[0-9]{4}-/.test(nextDate) && nextDate <= today ? nextDate : null,
  };
}

function salesDays(startDate, endDate) {
  const dates = [];
  for (let date = asDate(startDate), end = asDate(endDate); date <= end; date = shiftDays(date, 1)) {
    dates.push(isoDate(date));
  }
  return dates;
}

function comparisonDates(dates) {
  return new Map(dates.map(date => [date, previousSalesDate(date)]));
}

function dailyAverageReceiptCents(revenueCents, customerCount, reportedCents) {
  return reportedCents ?? (revenueCents != null && customerCount > 0
    ? Math.round(revenueCents / customerCount)
    : null);
}

function summarizeSales(dates, amounts, comparisons, receipts) {
  let revenueCents = 0;
  let comparedRevenue = 0;
  let previousRevenue = 0;
  let reportedDays = 0;
  let comparedDays = 0;
  let receiptCustomers = 0;
  let receiptTotal = 0;
  for (const date of dates) {
    const amount = amounts.get(date);
    if (closedSalesHoliday(date, amount)) continue;
    const receipt = receipts.get(date);
    if (receipt?.customerCount > 0) {
      const dailyTotal = amount ?? (receipt.averageReceiptCents != null ? receipt.customerCount * receipt.averageReceiptCents : null);
      if (dailyTotal !== null) {
        receiptCustomers += receipt.customerCount;
        receiptTotal += dailyTotal;
      }
    }
    if (amount === undefined) continue;
    revenueCents += amount;
    reportedDays++;
    const previousDate = comparisons.get(date);
    const previous = amounts.get(previousDate);
    if (previous === undefined || closedSalesHoliday(previousDate, previous)) continue;
    comparedRevenue += amount;
    previousRevenue += previous;
    comparedDays++;
  }
  return {
    revenueCents: reportedDays ? revenueCents : null,
    reportedDays,
    ...(receiptCustomers ? { averageReceiptCents: Math.round(receiptTotal / receiptCustomers) } : {}),
    comparison: previousRevenue > 0
      ? { rate: (comparedRevenue - previousRevenue) / previousRevenue, comparedDays }
      : null,
  };
}

function salesPeriodReport(dates, amounts, comparisons, period, receipts = new Map()) {
  const groups = new Map();
  for (const date of dates) {
    const key = period === 'year' ? date.slice(0, 7) : date;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(date);
  }
  return {
    total: summarizeSales(dates, amounts, comparisons, receipts),
    rows: [...groups.values()].map(days => {
      const startDate = days[0];
      const closedHoliday = period !== 'year' && comparisons.has(startDate)
        ? closedSalesHoliday(startDate, amounts.get(startDate)) : null;
      const receipt = receipts.get(startDate);
      const dailyReceipt = period !== 'year' && !closedHoliday
        ? dailyAverageReceiptCents(amounts.get(startDate), receipt?.customerCount, receipt?.averageReceiptCents)
        : null;
      return {
        startDate,
        endDate: days.at(-1),
        comparisonDate: period === 'year' ? null : comparisons.get(startDate) ?? null,
        ...summarizeSales(days, amounts, comparisons, receipts),
        ...(dailyReceipt != null ? { averageReceiptCents: dailyReceipt } : {}),
        ...(closedHoliday ? { closedHoliday } : {}),
      };
    }),
  };
}

module.exports = { comparisonDates, dailyAverageReceiptCents, isSalesDate, nextSalesEntryDate, previousSalesDate, salesDays, salesPeriodRange, salesPeriodReport };
