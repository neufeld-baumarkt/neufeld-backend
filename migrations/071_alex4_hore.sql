BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '20s';

CREATE TABLE controlling.alex4_hore_monthly_plans (
  branch_id integer NOT NULL REFERENCES public.filialen(id),
  month_start date NOT NULL CHECK (EXTRACT(DAY FROM month_start) = 1),
  plan_cents bigint CHECK (plan_cents >= 0 AND plan_cents <= 99999999999),
  updated_by_user_id integer REFERENCES public.users(id),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (month_start, branch_id)
);

CREATE VIEW controlling.alex_hore_daily_reconciliation AS
WITH qlik AS (
  SELECT branch_id, business_date, numeric_value::bigint AS qlik_cents
  FROM controlling.canonical_daily_metric_values
  WHERE metric_code = 'GESAMTUMSATZ_QLIK' AND selected_source = 'QLIK'
    AND numeric_value BETWEEN 0 AND 9999999999 AND numeric_value = trunc(numeric_value)
), filial AS (
  SELECT branch_id, business_date,
    CASE WHEN final_report #>> '{dailyMetrics,dailyRevenueCents}' ~ '^[0-9]{1,10}$'
         THEN (final_report #>> '{dailyMetrics,dailyRevenueCents}')::bigint END AS branch_cents
  FROM core.cash_business_days
  WHERE status = 'finalized'
)
SELECT branch.id AS branch_id, branch.name AS filiale, business_date, qlik.qlik_cents, filial.branch_cents,
  filial.branch_id IS NOT NULL AS has_app_closing
FROM qlik FULL JOIN filial USING (branch_id, business_date)
JOIN public.filialen branch ON branch.id = COALESCE(qlik.branch_id, filial.branch_id)
WHERE branch.name IN ('Telgte', 'Ahaus', 'Vreden', 'Münster');

COMMIT;
