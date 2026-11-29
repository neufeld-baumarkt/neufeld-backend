BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '20s';

CREATE TABLE IF NOT EXISTS core.cash_safe_bag_count_followups (
  business_day_id bigint PRIMARY KEY REFERENCES core.cash_business_days(id),
  reason text NOT NULL,
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  recorded_by name NOT NULL DEFAULT current_user
);

DROP TRIGGER IF EXISTS cash_safe_bag_count_followups_immutable ON core.cash_safe_bag_count_followups;
CREATE TRIGGER cash_safe_bag_count_followups_immutable
BEFORE UPDATE OR DELETE ON core.cash_safe_bag_count_followups
FOR EACH ROW EXECUTE FUNCTION core.reject_cash_deposit_receipt_mutation();

COMMIT;
