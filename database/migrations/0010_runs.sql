-- The warehouse runner's records (U13-U15, KTD10, KTD61). Every table is append-only except the
-- single publication-hold row. A run's state is its latest ops.run_event; a tick that started no
-- run is an ops.tick row. warehouse_runner writes them; observer reads them; the dashboard reads
-- the published status view only.
SET LOCAL ROLE srp_owner;

-- What a run is: its base (the published run it builds on, NULL for a first run), how it builds
-- and what kind of input it closes over. A backfill names its half-open UTC interval.
CREATE TABLE ops.run_meta (
  run_id        text PRIMARY KEY REFERENCES ops.run (run_id),
  base_run_id   text REFERENCES ops.run (run_id),
  build_mode    text NOT NULL CHECK (build_mode IN ('full', 'incremental', 'backfill')),
  input_mode    text NOT NULL CHECK (input_mode IN ('fixture', 'live')),
  interval_from date,
  interval_to   date,
  CHECK ((build_mode = 'backfill') = (interval_from IS NOT NULL AND interval_to IS NOT NULL)),
  CHECK (interval_from IS NULL OR interval_from < interval_to),
  CHECK (build_mode = 'full' OR base_run_id IS NOT NULL)
);

CREATE TABLE ops.run_event (
  event_id bigserial PRIMARY KEY,
  run_id   text NOT NULL REFERENCES ops.run (run_id),
  state    text NOT NULL CHECK (state IN ('running', 'no_change', 'blocked_stale', 'blocked_unresolved', 'failed',
                                          'superseded', 'published', 'rolled_back')),
  category text CHECK (category IN ('transient_exhausted', 'contract', 'semantic', 'abandoned')),
  detail   text,
  at       timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK ((state = 'failed') = (category IS NOT NULL))
);

-- One row per finished stage attempt (R28); a stage cut off by a crash leaves none, and the run's
-- events show it abandoned.
CREATE TABLE ops.stage (
  stage_id       bigserial PRIMARY KEY,
  run_id         text NOT NULL REFERENCES ops.run (run_id),
  stage          text NOT NULL CHECK (stage IN ('seal', 'facts', 'marts', 'validate', 'publish')),
  attempt        integer NOT NULL CHECK (attempt BETWEEN 1 AND 3),
  started_at     timestamptz NOT NULL,
  ended_at       timestamptz NOT NULL,
  status         text NOT NULL CHECK (status IN ('succeeded', 'failed')),
  input_hash     text NOT NULL CHECK (input_hash ~ '^[0-9a-f]{64}$'),
  error_category text CHECK (error_category IN ('transient', 'contract', 'semantic')),
  error_detail   text,
  CHECK ((status = 'failed') = (error_category IS NOT NULL))
);

-- A scheduled tick that did not start a run: skipped (lock held by another writer, or
-- publication held after a rollback). One row per tick, missed ones included (KTD10).
CREATE TABLE ops.tick (
  tick_id      bigserial PRIMARY KEY,
  scheduled_at timestamptz NOT NULL,
  recorded_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
  outcome      text NOT NULL CHECK (outcome IN ('skipped', 'ran')),
  reason       text CHECK (reason IN ('lock_held', 'held')),
  run_id       text REFERENCES ops.run (run_id),
  CHECK ((outcome = 'skipped') = (reason IS NOT NULL)),
  CHECK (outcome = 'skipped' OR run_id IS NOT NULL)
);

-- After a rollback, scheduled ticks skip with reason held until an operator clears the hold.
CREATE TABLE ops.publication_hold (
  singleton  boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  held       boolean NOT NULL,
  reason     text,
  changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  changed_by text NOT NULL
);
INSERT INTO ops.publication_hold (singleton, held, reason, changed_by) VALUES (true, false, NULL, 'migration');
CREATE TABLE ops.hold_event (
  event_id bigserial PRIMARY KEY,
  held     boolean NOT NULL,
  reason   text,
  at       timestamptz NOT NULL DEFAULT clock_timestamp(),
  actor    text NOT NULL
);

-- Pruned generations: which run's warehouse rows were deleted, and how many.
CREATE TABLE ops.prune_event (
  event_id  bigserial PRIMARY KEY,
  run_id    text NOT NULL REFERENCES ops.run (run_id),
  rows      bigint NOT NULL,
  pruned_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['run_meta', 'run_event', 'stage', 'tick', 'hold_event', 'prune_event'] LOOP
    EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON ops.%I FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete()',
                   t || '_append_only', t);
    EXECUTE format('CREATE TRIGGER %I BEFORE TRUNCATE ON ops.%I FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete()',
                   t || '_no_truncate', t);
  END LOOP;
END
$$;

-- A backfill closes over the published manifest (AE12): the new run gets the base run's manifest
-- rows and hash, not the current inputs.
CREATE FUNCTION ops.seal_manifest_copy(p_run_id text, p_base_run_id text)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  v_hash text;
BEGIN
  IF p_run_id IS NULL OR p_run_id !~ '^[A-Za-z0-9_-]{1,64}$' THEN
    RAISE EXCEPTION 'run_id must match ^[A-Za-z0-9_-]{1,64}$' USING ERRCODE = 'check_violation';
  END IF;
  INSERT INTO ops.run (run_id, mode, manifest_hash, ledger_rows, dimension_rows, fee_rows)
  SELECT p_run_id, 'backfill', r.manifest_hash, r.ledger_rows, r.dimension_rows, r.fee_rows
  FROM ops.run AS r WHERE r.run_id = p_base_run_id
  RETURNING manifest_hash INTO v_hash;
  IF v_hash IS NULL THEN
    RAISE EXCEPTION 'the base run is not sealed' USING ERRCODE = 'foreign_key_violation';
  END IF;
  INSERT INTO ops.manifest_ledger SELECT p_run_id, m.event_id, m.envelope_hash FROM ops.manifest_ledger AS m WHERE m.run_id = p_base_run_id;
  INSERT INTO ops.manifest_dimension SELECT p_run_id, m.load_seq, m.content_hash FROM ops.manifest_dimension AS m WHERE m.run_id = p_base_run_id;
  INSERT INTO ops.manifest_fee SELECT p_run_id, m.load_seq, m.content_hash FROM ops.manifest_fee AS m WHERE m.run_id = p_base_run_id;
  RETURN v_hash;
END
$$;
REVOKE ALL ON FUNCTION ops.seal_manifest_copy FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.seal_manifest_copy TO warehouse_runner;

GRANT SELECT ON ops.run_meta, ops.run_event, ops.stage, ops.tick, ops.publication_hold, ops.hold_event, ops.prune_event
  TO warehouse_runner, observer;
GRANT INSERT ON ops.run_meta, ops.run_event, ops.stage, ops.tick, ops.hold_event, ops.prune_event TO warehouse_runner;
GRANT UPDATE ON ops.publication_hold TO warehouse_runner;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA ops TO warehouse_runner;

-- The dashboard's status (U15): the published run, its cutoff and input mode, and the latest run
-- that did not publish with its reason, if it is newer than the publication.
CREATE VIEW published.status AS
  WITH latest AS (
    SELECT DISTINCT ON (e.run_id) e.run_id, e.state, e.category, e.at
    FROM ops.run_event AS e ORDER BY e.run_id, e.event_id DESC
  ), blocked AS (
    SELECT l.run_id, l.state, l.category, l.at FROM latest AS l
    WHERE l.state IN ('no_change', 'blocked_stale', 'blocked_unresolved', 'failed', 'superseded')
    ORDER BY l.at DESC LIMIT 1
  )
  SELECT p.run_id, p.published_at, p.source_cutoff, m.input_mode,
         b.run_id AS last_run_id, b.state AS last_state, b.category AS last_category, b.at AS last_at,
         h.held, h.reason AS hold_reason
  FROM published.pointer AS p
  LEFT JOIN ops.run_meta AS m ON m.run_id = p.run_id
  LEFT JOIN blocked AS b ON b.at > coalesce(p.published_at, '-infinity')
  CROSS JOIN ops.publication_hold AS h;
GRANT SELECT ON published.status TO dashboard_reader, warehouse_runner, observer;
