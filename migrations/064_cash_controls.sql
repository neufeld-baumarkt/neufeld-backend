BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '20s';

CREATE TABLE IF NOT EXISTS core.cash_bank_releases (
  business_day_id bigint PRIMARY KEY REFERENCES core.cash_business_days(id),
  released_by_user_id integer NOT NULL REFERENCES public.users(id),
  details jsonb NOT NULL CHECK (jsonb_typeof(details) = 'object'),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS core.cash_independent_recounts (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  branch_id integer NOT NULL REFERENCES public.filialen(id),
  business_date date NOT NULL,
  counted_by_user_id integer NOT NULL REFERENCES public.users(id),
  counted_by_name text NOT NULL,
  details jsonb NOT NULL CHECK (jsonb_typeof(details) = 'object'),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_cash_independent_recounts_branch_time
  ON core.cash_independent_recounts (branch_id,created_at DESC,id DESC);

DROP TRIGGER IF EXISTS cash_bank_releases_immutable ON core.cash_bank_releases;
CREATE TRIGGER cash_bank_releases_immutable
BEFORE UPDATE OR DELETE ON core.cash_bank_releases
FOR EACH ROW EXECUTE FUNCTION core.reject_cash_deposit_receipt_mutation();

DROP TRIGGER IF EXISTS cash_independent_recounts_immutable ON core.cash_independent_recounts;
CREATE TRIGGER cash_independent_recounts_immutable
BEFORE UPDATE OR DELETE ON core.cash_independent_recounts
FOR EACH ROW EXECUTE FUNCTION core.reject_cash_deposit_receipt_mutation();

COMMIT;
