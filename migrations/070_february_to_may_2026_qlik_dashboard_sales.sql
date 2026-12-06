BEGIN;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '20s';

DO $spring_sales$
DECLARE
  first_day constant date := DATE '2026-02-01';
  last_day constant date := DATE '2026-05-31';
  branches constant text[] := ARRAY['Ahaus','Münster','Telgte','Vreden'];
  approved controlling.qlik_derivation_rule_versions%ROWTYPE;
  spring_rule_id uuid;
  source_links integer;
  sale_days constant date[] := ARRAY(
    SELECT day::date
    FROM generate_series(first_day, last_day, interval '1 day') day
    WHERE extract(isodow FROM day) <> 7
      -- NRW holidays within this bounded historical period.
      AND day::date NOT IN (DATE '2026-04-03', DATE '2026-04-06', DATE '2026-05-01',
        DATE '2026-05-14', DATE '2026-05-25')
  );
  missing_count integer;
  first_missing text;
BEGIN
  -- Empty installations and synthetic deployments without February to May imports have nothing to backfill.
  IF NOT EXISTS (
    SELECT 1 FROM controlling.qlik_import_runs
    WHERE source_system = 'QLIK' AND status = 'IMPORTED'
      AND report_date BETWEEN first_day AND last_day
  ) THEN RETURN; END IF;

  PERFORM pg_advisory_xact_lock(hashtext('dashboard-qlik-sales-2026-02-to-05'));

  SELECT r.* INTO STRICT approved
  FROM controlling.qlik_derivation_rule_versions r
  JOIN controlling.qlik_metric_definitions k ON k.id = r.metric_definition_id
  WHERE k.metric_code = 'GESAMTUMSATZ_QLIK' AND r.status = 'APPROVED'
    AND r.valid_from = DATE '2026-06-01' AND r.valid_to IS NULL
    AND r.rule_kind = 'SUM'
    AND r.rule_config = '{"payment_types":["Umsatz 7%","Umsatz 19%"],"multiplier":1}'::jsonb;

  SELECT r.id INTO spring_rule_id
  FROM controlling.qlik_derivation_rule_versions r
  WHERE r.metric_definition_id = approved.metric_definition_id AND r.status = 'APPROVED'
    AND r.valid_from = first_day AND r.valid_to = last_day
    AND r.rule_kind = approved.rule_kind AND r.rule_config = approved.rule_config;

  IF EXISTS (
    SELECT 1 FROM controlling.qlik_derivation_rule_versions r
    WHERE r.metric_definition_id = approved.metric_definition_id AND r.status = 'APPROVED'
      AND r.valid_from <= last_day AND coalesce(r.valid_to, 'infinity'::date) >= first_day
      AND r.id IS DISTINCT FROM spring_rule_id
  ) THEN RAISE EXCEPTION 'Conflicting approved Qlik sales rule for February to May'; END IF;

  IF spring_rule_id IS NULL THEN
    INSERT INTO controlling.qlik_derivation_rule_versions
      (metric_definition_id, version, status, rule_kind, rule_config, valid_from, valid_to,
        evidence_note, approved_by, approved_at)
    SELECT approved.metric_definition_id, max(r.version) + 1, 'APPROVED', approved.rule_kind,
      approved.rule_config, first_day, last_day,
      'Februar bis Mai 2026: bestehende freigegebene Qlik-Umsatzregel fuer die Dashboard-Nachberechnung.',
      approved.approved_by, now()
    FROM controlling.qlik_derivation_rule_versions r
    WHERE r.metric_definition_id = approved.metric_definition_id
    RETURNING id INTO spring_rule_id;
  END IF;

  WITH complete_imports AS (
    SELECT f.id AS branch_id, x.report_date, x.customer_number, i.id AS run_id, i.completed_at,
      sum(x.amount_cents) AS total_cents,
      array_agg(x.id ORDER BY x.id::text) AS input_ids
    FROM controlling.qlik_import_runs i
    JOIN controlling.qlik_import_rows x ON x.import_run_id = i.id AND x.report_date = i.report_date
    JOIN public.filialen f ON lower(btrim(f.name)) = lower(btrim(x.branch_name))
    WHERE i.source_system = 'QLIK' AND i.status = 'IMPORTED'
      AND i.report_date = ANY(sale_days) AND f.name = ANY(branches)
      AND btrim(x.payment_type_original) IN ('Umsatz 7%', 'Umsatz 19%')
    GROUP BY f.id, x.report_date, x.customer_number, i.id, i.completed_at
    HAVING count(*) = 2 AND count(DISTINCT btrim(x.payment_type_original)) = 2
      AND bool_and(x.amount_cents >= 0) AND sum(x.amount_cents) <= 2147483647
  ), selected AS (
    SELECT DISTINCT ON (branch_id, report_date) *,
      encode(digest(spring_rule_id::text || '|' || run_id::text || '|' ||
        customer_number::text || '|' || array_to_string(input_ids, ','), 'sha256'), 'hex') AS fingerprint
    FROM complete_imports
    ORDER BY branch_id, report_date, completed_at DESC, run_id DESC, customer_number
  ), inserted AS (
    INSERT INTO controlling.qlik_derived_daily_values
      (metric_definition_id, rule_version_id, branch_id, customer_number, business_date,
        numeric_value, availability_status, quality_status, source_fingerprint)
    SELECT approved.metric_definition_id, spring_rule_id, branch_id, customer_number, report_date,
      total_cents, 'VORHANDEN', 'NICHT_GEPRUEFT', fingerprint
    FROM selected
    ON CONFLICT (metric_definition_id, rule_version_id, branch_id, business_date, source_fingerprint) DO NOTHING
    RETURNING id, branch_id, business_date, source_fingerprint
  )
  INSERT INTO controlling.qlik_derived_value_sources
    (derived_value_id, qlik_import_row_id, source_role, normalized_numeric_value)
  SELECT d.id, x.id, 'INPUT', x.amount_cents
  FROM inserted d
  JOIN selected s ON s.branch_id = d.branch_id AND s.report_date = d.business_date
    AND s.fingerprint = d.source_fingerprint
  JOIN controlling.qlik_import_rows x ON x.id = ANY(s.input_ids);
  GET DIAGNOSTICS source_links = ROW_COUNT;

  WITH verified AS (
    SELECT f.name, v.business_date
    FROM controlling.canonical_daily_metric_values v
    JOIN controlling.qlik_derived_daily_values d ON d.id = v.qlik_value_id
    JOIN public.filialen f ON f.id = v.branch_id
    WHERE v.metric_code = 'GESAMTUMSATZ_QLIK' AND v.selected_source = 'QLIK'
      AND v.business_date = ANY(sale_days) AND f.name = ANY(branches)
      AND d.rule_version_id = spring_rule_id
      AND (SELECT count(*) FROM controlling.qlik_derived_value_sources s WHERE s.derived_value_id = d.id) = 2
      AND v.numeric_value = (SELECT sum(s.normalized_numeric_value)
        FROM controlling.qlik_derived_value_sources s WHERE s.derived_value_id = d.id)
  )
  SELECT count(*), min(to_char(expected.day, 'YYYY-MM-DD') || ' ' || branch.name)
  INTO missing_count, first_missing
  FROM unnest(branches) branch(name)
  CROSS JOIN unnest(sale_days) expected(day)
  LEFT JOIN verified v ON v.name = branch.name AND v.business_date = expected.day
  WHERE v.business_date IS NULL;

  IF missing_count <> 0 THEN
    RAISE EXCEPTION 'Missing % verified February to May 2026 Qlik sales values. First missing: %',
      missing_count, first_missing;
  END IF;
  RAISE NOTICE 'February to May 2026 Qlik sales: % branch days verified, % new source links',
    cardinality(sale_days) * cardinality(branches), source_links;
END
$spring_sales$;

COMMIT;
