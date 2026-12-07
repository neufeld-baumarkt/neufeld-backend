const { compareValue } = require('./qlikDerivedValues');
const { salesDays } = require('./dashboardSales');
const { closedSalesHoliday } = require('./nrwSalesHolidays');

const QLIK_PLAN_EXCEPTION_YEAR = 2026;

function sumWhenPresent(values) {
  return values.length && values.every((value) => value !== null)
    ? values.reduce((total, value) => total + value, 0)
    : null;
}

function percentageChange(actual, reference) {
  return actual !== null && reference !== null && reference !== 0
    ? (actual - reference) / reference
    : null;
}

function monthCalendar(year, month, today) {
  const period = `${year}-${String(month).padStart(2, '0')}`;
  const lastDay = new Date(Date.UTC(year, month, 0)).getUTCDate();
  const endDate = `${period}-${lastDay}`;
  const throughDate = endDate < today ? endDate : today;
  const dates = salesDays(`${period}-01`, throughDate)
    .filter((date) => new Date(`${date}T00:00:00Z`).getUTCDay() !== 0);
  return { period, dates, ended: endDate < today };
}

function buildHoreYear({ year, today, branches, plans, dailyRevenue }) {
  const qlikPlanException = year === QLIK_PLAN_EXCEPTION_YEAR;
  const amounts = new Map(plans.map(({ filiale, month_start, plan_cents }) => [
    `${filiale}|${month_start}`, plan_cents === null ? null : Number(plan_cents),
  ]));
  const dailyByMonth = new Map();
  for (const { filiale, business_date, qlik_cents, branch_cents, has_app_closing } of dailyRevenue) {
    const key = business_date.slice(0, 7);
    if (!dailyByMonth.has(key)) dailyByMonth.set(key, new Map());
    const days = dailyByMonth.get(key);
    if (!days.has(business_date)) days.set(business_date, new Map());
    days.get(business_date).set(filiale, {
      qlikCents: qlik_cents === null ? null : Number(qlik_cents),
      branchCents: branch_cents === null ? null : Number(branch_cents),
      hasAppClosing: has_app_closing === true || branch_cents !== null,
    });
  }

  function marketActual({ period, dates, ended }, filiale) {
    const days = dailyByMonth.get(period);
    const checks = [];
    for (const date of dates) {
      const { qlikCents = null, branchCents = null, hasAppClosing = false } = days?.get(date)?.get(filiale) ?? {};
      if (closedSalesHoliday(date, Math.max(qlikCents ?? 0, branchCents ?? 0))) continue;
      const comparison = compareValue({
        appValue: branchCents,
        qlikValue: qlikCents === null ? null : { valueCents: qlikCents, availabilityStatus: 'VORHANDEN' },
      });
      checks.push({ date, qlikCents, branchCents, hasAppClosing, ...comparison });
    }
    const values = checks.filter(({ qlikCents }) => qlikCents !== null).map(({ qlikCents }) => qlikCents);
    const hasAppClosing = days && Array.from(days.values()).some((day) => day.get(filiale)?.hasAppClosing);
    const onlyQlik = ended && values.length > 0 && !hasAppClosing;
    const exceptions = checks.filter(({ status }) => status !== 'MATCH' && !(onlyQlik && status === 'MISSING_APP_VALUE'));
    return {
      actualCents: sumWhenPresent(values),
      reportedDays: values.length,
      expectedDays: checks.length,
      covered: checks.length > 0 && values.length === checks.length,
      onlyQlik,
      verified: ended && !onlyQlik && checks.length > 0 && exceptions.length === 0,
      differingDays: exceptions.filter(({ status }) => status === 'DEVIATION').length,
      pendingDays: exceptions.filter(({ status }) => status !== 'DEVIATION').length,
      exceptions,
    };
  }

  function monthMetrics(planCents, actualCents, priorCents, { ended, verified, covered }) {
    const planComparable = ended && (verified || (qlikPlanException && covered));
    return {
      planCents,
      actualCents,
      priorCents,
      differenceCents: planComparable && planCents !== null ? actualCents - planCents : null,
      differenceRate: planComparable ? percentageChange(actualCents, planCents) : null,
      priorRate: verified ? percentageChange(actualCents, priorCents) : null,
    };
  }

  const months = Array.from({ length: 12 }, (_, index) => {
    const month = index + 1;
    const calendar = monthCalendar(year, month, today);
    const previousCalendar = monthCalendar(year - 1, month, today);
    const { period, ended } = calendar;
    const markets = branches.map((filiale) => {
      const current = marketActual(calendar, filiale);
      const prior = marketActual(previousCalendar, filiale);
      return {
        filiale,
        ...current,
        ...monthMetrics(
          amounts.get(`${filiale}|${period}-01`) ?? null,
          current.actualCents,
          prior.covered ? prior.actualCents : null,
          { ended, verified: current.verified, covered: current.covered },
        ),
      };
    });
    const covered = markets.every((market) => market.covered);
    const verified = markets.every((market) => market.verified);
    const total = {
      ...monthMetrics(
        sumWhenPresent(markets.map((market) => market.planCents)),
        sumWhenPresent(markets.map((market) => market.actualCents)),
        sumWhenPresent(markets.map((market) => market.priorCents)),
        { ended, verified, covered },
      ),
      covered,
      verified,
      onlyQlik: markets.every((market) => market.onlyQlik),
      qlikOnlyMarkets: markets.filter((market) => market.onlyQlik).length,
      verifiedMarkets: markets.filter((market) => market.verified).length,
      differingDays: markets.reduce((total, market) => total + market.differingDays, 0),
      pendingDays: markets.reduce((total, market) => total + market.pendingDays, 0),
      reportedMarkets: markets.filter((market) => market.reportedDays > 0).length,
      coveredMarkets: markets.filter((market) => market.covered).length,
    };
    return { month, ended, markets, total };
  });

  function summarize(filiale) {
    const rows = months.map((month) => ({
      ended: month.ended,
      ...(filiale ? month.markets.find((market) => market.filiale === filiale) : month.total),
    }));
    const reported = rows.filter((row) => row.ended && row.verified);
    const comparable = rows.filter((row) => row.differenceCents !== null);
    return {
      yearPlanCents: sumWhenPresent(rows.map((row) => row.planCents)),
      plannedMonths: rows.filter((row) => row.planCents !== null).length,
      actualCents: sumWhenPresent(reported.map((row) => row.actualCents)),
      reportedMonths: reported.length,
      differenceCents: sumWhenPresent(comparable.map((row) => row.differenceCents)),
      comparedMonths: comparable.length,
    };
  }

  return {
    year,
    qlikPlanException,
    months,
    summary: summarize(),
    marketSummaries: Object.fromEntries(branches.map((filiale) => [filiale, summarize(filiale)])),
  };
}

module.exports = { buildHoreYear };
