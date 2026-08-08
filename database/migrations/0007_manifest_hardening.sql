-- Hardening of the run manifests after the M4 review (KTD51).
-- 1. seal_manifest resolved names through ops, where warehouse_runner could create objects: an
--    ops.|| (bigint, bigint) operator would have run as srp_owner inside the definer. Every
--    reference is schema-qualified, so the path is now pg_catalog and pg_temp only, the
--    concatenations are explicit text || text, and warehouse_runner loses CREATE on ops (dbt
--    writes only to wh). wh keeps CREATE: dbt creates its tables there, and no definer function
--    has wh on its path (tests/db/test_roles.py checks every definer's path).
-- 2. SERIALIZABLE is accepted as well as REPEATABLE READ: both give one snapshot.
-- 3. An empty input list hashes as an empty element, so the hash always has three parts.
SET LOCAL ROLE srp_owner;

CREATE OR REPLACE FUNCTION ops.seal_manifest(p_run_id text, p_mode text)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  v_hash text;
BEGIN
  IF current_setting('transaction_isolation') NOT IN ('repeatable read', 'serializable') THEN
    RAISE EXCEPTION 'seal_manifest needs a REPEATABLE READ or SERIALIZABLE transaction'
      USING ERRCODE = 'invalid_transaction_state';
  END IF;
  -- Checked here so the error names the rule without echoing the value (the CHECK's detail would).
  IF p_run_id IS NULL OR p_run_id !~ '^[A-Za-z0-9_-]{1,64}$' THEN
    RAISE EXCEPTION 'run_id must match ^[A-Za-z0-9_-]{1,64}$' USING ERRCODE = 'check_violation';
  END IF;
  SELECT encode(pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.concat_ws(E'\n',
           (SELECT coalesce(pg_catalog.string_agg(event_id::text || '|'::text || envelope_hash::text, E'\n'
                                                  ORDER BY event_id), ''::text) FROM ingest.ledger),
           '--'::text,
           (SELECT coalesce(pg_catalog.string_agg(load_seq::text || '|'::text || content_hash::text, E'\n'
                                                  ORDER BY load_seq), ''::text) FROM source.dimension_revision),
           '--'::text,
           (SELECT coalesce(pg_catalog.string_agg(load_seq::text || '|'::text || content_hash::text, E'\n'
                                                  ORDER BY load_seq), ''::text) FROM source.fee_entry)),
         'UTF8')), 'hex')
    INTO v_hash;
  INSERT INTO ops.run (run_id, mode, manifest_hash, ledger_rows, dimension_rows, fee_rows)
  VALUES (p_run_id, p_mode, v_hash, (SELECT count(*) FROM ingest.ledger),
          (SELECT count(*) FROM source.dimension_revision), (SELECT count(*) FROM source.fee_entry));
  INSERT INTO ops.manifest_ledger SELECT p_run_id, event_id, envelope_hash FROM ingest.ledger;
  INSERT INTO ops.manifest_dimension SELECT p_run_id, load_seq, content_hash FROM source.dimension_revision;
  INSERT INTO ops.manifest_fee SELECT p_run_id, load_seq, content_hash FROM source.fee_entry;
  RETURN v_hash;
END
$$;

RESET ROLE;
REVOKE CREATE ON SCHEMA ops FROM warehouse_runner;
