BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '15s';

CREATE TABLE controlling.final_sales_correction_audit (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  business_day_id bigint NOT NULL REFERENCES core.cash_business_days(id),
  actor_user_id integer NOT NULL REFERENCES public.users(id),
  previous_values jsonb NOT NULL CHECK (jsonb_typeof(previous_values) = 'object'),
  corrected_values jsonb NOT NULL CHECK (jsonb_typeof(corrected_values) = 'object'),
  qlik_revenue_cents bigint CHECK (qlik_revenue_cents BETWEEN 0 AND 9999999999),
  reason text NOT NULL CHECK (length(btrim(reason)) BETWEEN 3 AND 500),
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX final_sales_correction_audit_day_idx
  ON controlling.final_sales_correction_audit (business_day_id, id);

CREATE FUNCTION controlling.reject_final_sales_correction_audit_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'Umsatzkorrektur-Protokolle sind unveränderbar.';
END;
$$;

CREATE TRIGGER final_sales_correction_audit_immutable
  BEFORE UPDATE OR DELETE OR TRUNCATE ON controlling.final_sales_correction_audit
  FOR EACH STATEMENT EXECUTE FUNCTION controlling.reject_final_sales_correction_audit_mutation();

COMMIT;
