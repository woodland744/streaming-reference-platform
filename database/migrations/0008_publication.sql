-- Publication pointer and published generations (U11 minimum of KTD10; KTD59). A run becomes a
-- published generation only through ops.publish, a compare-and-swap on the single pointer row:
-- it succeeds only while the pointer still equals the caller's base run. The dashboard reads
-- the pointer (published.pointer) and the published views, which hold rows of published
-- generations only, so a run that was never published returns nothing. U13's runner adds the run
-- state machine and validation on top; until then the M5 harness publishes fixture runs whose
-- builds passed and that have no unresolved key.
SET LOCAL ROLE srp_owner;

CREATE TABLE ops.publication (
  run_id       text PRIMARY KEY REFERENCES ops.run (run_id),
  base_run_id  text REFERENCES ops.run (run_id),
  published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER publication_append_only BEFORE UPDATE OR DELETE ON ops.publication
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER publication_no_truncate BEFORE TRUNCATE ON ops.publication
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();

-- Exactly one row; run_id is NULL until the first publication.
CREATE TABLE ops.published_pointer (
  singleton  boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  run_id     text REFERENCES ops.publication (run_id),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO ops.published_pointer (singleton, run_id) VALUES (true, NULL);

-- Publishes p_run_id if the pointer still equals p_base_run_id (NULL for the first publication);
-- returns false, changing nothing, when another publication came first (superseded, KTD10).
CREATE FUNCTION ops.publish(p_run_id text, p_base_run_id text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  v_current text;
BEGIN
  SELECT p.run_id INTO v_current FROM ops.published_pointer AS p WHERE p.singleton FOR UPDATE;
  IF v_current IS DISTINCT FROM p_base_run_id THEN
    RETURN false;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM ops.run AS r WHERE r.run_id = p_run_id) THEN
    RAISE EXCEPTION 'only a sealed run can be published' USING ERRCODE = 'foreign_key_violation';
  END IF;
  INSERT INTO ops.publication (run_id, base_run_id) VALUES (p_run_id, p_base_run_id)
    ON CONFLICT (run_id) DO NOTHING;
  UPDATE ops.published_pointer AS p SET run_id = p_run_id, updated_at = clock_timestamp() WHERE p.singleton;
  RETURN true;
END
$$;
REVOKE ALL ON FUNCTION ops.publish FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.publish TO warehouse_runner;
GRANT SELECT ON ops.publication, ops.published_pointer TO warehouse_runner, observer;

-- What the dashboard reads besides the published views: the pointer with its source cutoff (the
-- run's seal time) and the currency table with display exponents.
CREATE VIEW published.pointer AS
  SELECT p.run_id, p.updated_at AS published_at, r.sealed_at AS source_cutoff
  FROM ops.published_pointer AS p LEFT JOIN ops.run AS r ON r.run_id = p.run_id;
CREATE VIEW published.currency AS
  SELECT code, exponent FROM ingest.currency;
GRANT SELECT ON published.pointer, published.currency TO dashboard_reader, warehouse_runner, observer;

RESET ROLE;
-- dbt creates the published views of the run-scoped marts there (KTD59); no definer function has
-- published on its path (tests/db/test_roles.py).
GRANT CREATE ON SCHEMA published TO warehouse_runner;
