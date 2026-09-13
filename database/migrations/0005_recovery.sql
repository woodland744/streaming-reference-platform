-- Recovery evidence (U8, KTD48).
-- 1. Every ingest attempt records the Flink job and task attempt that made it. The ledger sink
--    sets srp.job_id and srp.job_attempt on its session; a trigger copies them, so the ingestion
--    function needs no new arguments. The loader leaves them null.
-- 2. ingest.fault_log records each injected fault before it fires.
-- 3. ops.replay records a replay's range, contract version and outcome (R11).
SET LOCAL ROLE srp_owner;

ALTER TABLE ingest.ingest_attempt ADD COLUMN job_id text, ADD COLUMN job_attempt integer;

CREATE FUNCTION ingest.stamp_attempt() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  NEW.job_id := nullif(current_setting('srp.job_id', true), '');
  NEW.job_attempt := nullif(current_setting('srp.job_attempt', true), '')::integer;
  RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION ingest.stamp_attempt FROM PUBLIC;
CREATE TRIGGER attempt_stamp BEFORE INSERT ON ingest.ingest_attempt
  FOR EACH ROW EXECUTE FUNCTION ingest.stamp_attempt();

CREATE TABLE ingest.fault_log (
  fault_id        bigserial PRIMARY KEY,
  fault           text NOT NULL CHECK (fault IN ('halt_after_commits')),
  job_id          text NOT NULL,
  job_attempt     integer NOT NULL,
  commits         bigint NOT NULL,
  kafka_partition integer NOT NULL,
  kafka_offset    bigint NOT NULL,
  recorded_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER fault_log_append_only BEFORE UPDATE OR DELETE ON ingest.fault_log
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();

CREATE TABLE ops.replay (
  replay_id         text PRIMARY KEY,
  topic             text NOT NULL,
  start_offsets     jsonb NOT NULL,
  stop_offsets      jsonb NOT NULL,
  contract_version  integer NOT NULL,
  input_manifest    text NOT NULL CHECK (input_manifest ~ '^[0-9a-f]{64}$'),
  expected_boundary jsonb NOT NULL,
  created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
  completed_at      timestamptz,
  outcome           jsonb
);

GRANT SELECT, INSERT ON ingest.fault_log TO ingest_writer;
GRANT USAGE ON SEQUENCE ingest.fault_log_fault_id_seq TO ingest_writer;
GRANT SELECT ON ingest.fault_log TO warehouse_runner, observer;
GRANT USAGE ON SCHEMA ops TO observer;
GRANT SELECT ON ops.replay TO warehouse_runner, observer;
