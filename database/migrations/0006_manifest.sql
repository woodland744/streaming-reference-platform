-- Run manifests (KTD9, KTD51). A run reads its inputs only through its manifest: the ledger
-- event_ids and the source load_seqs it captured, each with the content hash it had. Because
-- every source table is append-only, the manifest alone reproduces the inputs on any retry.
-- ops.seal_manifest captures the current inputs; call it inside a REPEATABLE READ transaction
-- so the three captures see one snapshot. U13's runner adds the run state machine on top.
SET LOCAL ROLE srp_owner;

CREATE TABLE ops.run (
  run_id        text PRIMARY KEY CHECK (run_id ~ '^[A-Za-z0-9_-]{1,64}$'),
  mode          text NOT NULL CHECK (mode IN ('full', 'incremental', 'backfill', 'fixture')),
  manifest_hash text NOT NULL CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),
  ledger_rows   bigint NOT NULL,
  dimension_rows bigint NOT NULL,
  fee_rows      bigint NOT NULL,
  sealed_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE ops.manifest_ledger (
  run_id        text NOT NULL REFERENCES ops.run (run_id),
  event_id      text NOT NULL,
  envelope_hash text NOT NULL,
  PRIMARY KEY (run_id, event_id)
);
CREATE TABLE ops.manifest_dimension (
  run_id       text NOT NULL REFERENCES ops.run (run_id),
  load_seq     bigint NOT NULL,
  content_hash text NOT NULL,
  PRIMARY KEY (run_id, load_seq)
);
CREATE TABLE ops.manifest_fee (
  run_id       text NOT NULL REFERENCES ops.run (run_id),
  load_seq     bigint NOT NULL,
  content_hash text NOT NULL,
  PRIMARY KEY (run_id, load_seq)
);
CREATE TRIGGER manifest_ledger_append_only BEFORE UPDATE OR DELETE ON ops.manifest_ledger
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER manifest_dimension_append_only BEFORE UPDATE OR DELETE ON ops.manifest_dimension
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER manifest_fee_append_only BEFORE UPDATE OR DELETE ON ops.manifest_fee
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER manifest_ledger_no_truncate BEFORE TRUNCATE ON ops.manifest_ledger
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER manifest_dimension_no_truncate BEFORE TRUNCATE ON ops.manifest_dimension
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER manifest_fee_no_truncate BEFORE TRUNCATE ON ops.manifest_fee
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();

-- Seals the current inputs as run p_run_id and returns the manifest hash: SHA-256 over the
-- sorted ledger (event_id, envelope_hash), dimension and fee (load_seq, content_hash) lists.
CREATE FUNCTION ops.seal_manifest(p_run_id text, p_mode text)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, ops, pg_temp AS $$
DECLARE
  v_hash text;
BEGIN
  IF current_setting('transaction_isolation') <> 'repeatable read' THEN
    RAISE EXCEPTION 'seal_manifest needs a REPEATABLE READ transaction' USING ERRCODE = 'invalid_transaction_state';
  END IF;
  -- Checked here so the error names the rule without echoing the value (the CHECK's detail would).
  IF p_run_id IS NULL OR p_run_id !~ '^[A-Za-z0-9_-]{1,64}$' THEN
    RAISE EXCEPTION 'run_id must match ^[A-Za-z0-9_-]{1,64}$' USING ERRCODE = 'check_violation';
  END IF;
  SELECT encode(sha256(convert_to(concat_ws(E'\n',
           (SELECT string_agg(event_id || '|' || envelope_hash, E'\n' ORDER BY event_id) FROM ingest.ledger),
           '--',
           (SELECT string_agg(load_seq || '|' || content_hash, E'\n' ORDER BY load_seq) FROM source.dimension_revision),
           '--',
           (SELECT string_agg(load_seq || '|' || content_hash, E'\n' ORDER BY load_seq) FROM source.fee_entry)), 'UTF8')), 'hex')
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

REVOKE ALL ON FUNCTION ops.seal_manifest FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.seal_manifest TO warehouse_runner;
GRANT SELECT ON ops.run, ops.manifest_ledger, ops.manifest_dimension, ops.manifest_fee TO warehouse_runner, observer;
