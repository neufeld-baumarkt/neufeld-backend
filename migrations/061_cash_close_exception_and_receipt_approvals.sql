BEGIN;

ALTER TABLE core.cash_business_days ADD COLUMN IF NOT EXISTS close_exception jsonb;

ALTER TABLE core.cash_safe_counts ADD COLUMN IF NOT EXISTS handover_substitute boolean;

ALTER TABLE core.cash_deposit_receipts
  ADD COLUMN IF NOT EXISTS second_confirmed_by_pin_id bigint REFERENCES core.filiale_pins(id),
  ADD COLUMN IF NOT EXISTS second_confirmed_by_name varchar(200)
    CONSTRAINT cash_deposit_receipts_two_distinct_approvers CHECK (
      (second_confirmed_by_pin_id IS NULL AND second_confirmed_by_name IS NULL)
      OR (second_confirmed_by_pin_id IS NOT NULL AND second_confirmed_by_name IS NOT NULL
        AND second_confirmed_by_pin_id <> confirmed_by_pin_id)
    );

COMMIT;
