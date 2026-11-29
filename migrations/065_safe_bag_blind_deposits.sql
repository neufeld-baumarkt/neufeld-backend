BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '20s';

CREATE TABLE IF NOT EXISTS core.cash_safe_bag_blind_deposits (
  business_day_id bigint PRIMARY KEY,
  receipt_id bigint NOT NULL,
  recorded_by_user_id integer NOT NULL REFERENCES public.users(id),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (receipt_id,business_day_id)
    REFERENCES core.cash_deposit_receipt_business_days(receipt_id,business_day_id)
);

DROP TRIGGER IF EXISTS cash_safe_bag_blind_deposits_immutable ON core.cash_safe_bag_blind_deposits;
CREATE TRIGGER cash_safe_bag_blind_deposits_immutable
BEFORE UPDATE OR DELETE ON core.cash_safe_bag_blind_deposits
FOR EACH ROW EXECUTE FUNCTION core.reject_cash_deposit_receipt_mutation();

COMMIT;
