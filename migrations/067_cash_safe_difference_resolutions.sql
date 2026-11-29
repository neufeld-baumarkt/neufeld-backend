BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='20s';
CREATE TABLE IF NOT EXISTS core.cash_safe_difference_resolutions (
  safe_count_id bigint PRIMARY KEY REFERENCES core.cash_safe_counts(id),
  actor_user_id integer NOT NULL REFERENCES public.users(id),
  actor_name text NOT NULL,
  actual_cents integer NOT NULL CHECK (actual_cents >= 0),
  target_cents integer NOT NULL CHECK (target_cents = actual_cents),
  reason text NOT NULL CHECK (char_length(trim(reason)) BETWEEN 3 AND 500),
  resolved_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
DROP TRIGGER IF EXISTS cash_safe_difference_resolutions_immutable ON core.cash_safe_difference_resolutions;
CREATE TRIGGER cash_safe_difference_resolutions_immutable
BEFORE UPDATE OR DELETE ON core.cash_safe_difference_resolutions
FOR EACH ROW EXECUTE FUNCTION core.reject_cash_safe_count_mutation();
COMMIT;
