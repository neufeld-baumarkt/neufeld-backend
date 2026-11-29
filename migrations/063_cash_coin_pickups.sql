BEGIN;
SET LOCAL lock_timeout = '3s';

CREATE TABLE IF NOT EXISTS core.cash_coin_pickups (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  branch_id integer NOT NULL REFERENCES public.filialen(id),
  business_date date NOT NULL,
  receipt_id bigint NOT NULL UNIQUE REFERENCES core.cash_deposit_receipts(id),
  counted_at timestamptz NOT NULL,
  count_details jsonb NOT NULL,
  counted_total_cents bigint NOT NULL CHECK (counted_total_cents >= 0),
  baseline jsonb,
  movements jsonb NOT NULL,
  expected_total_cents bigint,
  created_by_user_id integer NOT NULL REFERENCES public.users(id),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_cash_coin_pickups_branch_counted_at
  ON core.cash_coin_pickups (branch_id, counted_at DESC);

DROP TRIGGER IF EXISTS cash_coin_pickups_immutable ON core.cash_coin_pickups;
CREATE TRIGGER cash_coin_pickups_immutable
BEFORE UPDATE OR DELETE ON core.cash_coin_pickups
FOR EACH ROW EXECUTE FUNCTION core.reject_cash_deposit_receipt_mutation();

COMMIT;
