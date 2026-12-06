BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '15s';

CREATE TABLE controlling.dashboard_manual_sales (
  filiale_id integer NOT NULL REFERENCES public.filialen(id),
  business_date date NOT NULL,
  customer_count integer CHECK (customer_count >= 0),
  reported_average_receipt_cents integer CHECK (reported_average_receipt_cents >= 0),
  revision integer NOT NULL DEFAULT 1 CHECK (revision > 0),
  created_by_user_id integer NOT NULL REFERENCES public.users(id),
  updated_by_user_id integer NOT NULL REFERENCES public.users(id),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (filiale_id, business_date),
  CHECK (num_nonnulls(customer_count, reported_average_receipt_cents) > 0)
);

CREATE VIEW controlling.dashboard_sales_daily_values AS
WITH app_candidates AS (
  SELECT branch_id AS filiale_id, business_date, final_report->'dailyMetrics' AS metrics, 0 AS priority
  FROM core.cash_business_days
  WHERE status = 'finalized'
  UNION ALL
  SELECT filiale_id, business_date, state->'reportData', 1
  FROM controlling.cash_workflow_drafts
  WHERE workflow_type = 'day_close' AND draft_key = 'active' AND status = 'active'
), app_sales AS (
  SELECT DISTINCT ON (filiale_id, business_date) filiale_id, business_date,
    (metrics->>'dailyRevenueCents')::bigint AS revenue_cents,
    (metrics->>'customerCount')::bigint AS customer_count,
    (metrics->>'averageReceiptCents')::bigint AS average_receipt_cents
  FROM app_candidates
  WHERE metrics->>'dailyRevenueCents' ~ '^[0-9]{1,10}$'
    AND metrics->>'customerCount' ~ '^[0-9]{1,10}$'
    AND metrics->>'averageReceiptCents' ~ '^[0-9]{1,10}$'
  ORDER BY filiale_id, business_date, priority
), qlik_sales AS (
  SELECT branch_id AS filiale_id, business_date, numeric_value::bigint AS revenue_cents
  FROM controlling.canonical_daily_metric_values
  WHERE metric_code = 'GESAMTUMSATZ_QLIK' AND selected_source = 'QLIK'
    AND numeric_value BETWEEN 0 AND 9999999999 AND numeric_value = trunc(numeric_value)
)
SELECT filiale_id, business_date, COALESCE(a.revenue_cents, q.revenue_cents) AS daily_revenue_cents,
  COALESCE(a.customer_count, m.customer_count) AS customer_count,
  COALESCE(a.average_receipt_cents, m.reported_average_receipt_cents) AS reported_average_receipt_cents,
  a.customer_count AS app_customer_count,
  a.average_receipt_cents AS app_average_receipt_cents
FROM app_sales a FULL JOIN qlik_sales q USING (filiale_id, business_date)
FULL JOIN controlling.dashboard_manual_sales m USING (filiale_id, business_date);

COMMIT;
