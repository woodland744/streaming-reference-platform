-- SLO indicators (U17; R35, KTD12, KTD72). The freshness inputs are one view that the SLO
-- sampler and the dashboard status both read, so they share one definition:
--   source freshness     = sample time - max(emitted_at) among accepted ledger events;
--   analytical freshness = sample time - max(emitted_at) among the events of the published run's
--                          manifest, so a rebuild of old input does not look fresh (a seal or
--                          publication time would).
-- ops.slo_window is an observation window frozen (hashed) before its first sample;
-- ops.slo_sample is one row per scheduled sample with the raw inputs, so every result can be
-- recomputed from the table. Both are append-only.
SET LOCAL ROLE srp_owner;

CREATE VIEW published.freshness AS
  SELECT (SELECT max(l.emitted_at) FROM ingest.ledger AS l) AS source_newest,
         (SELECT max(l.emitted_at) FROM ops.manifest_ledger AS m
            JOIN ops.published_pointer AS p ON p.run_id = m.run_id
            JOIN ingest.ledger AS l ON l.event_id = m.event_id) AS analytical_newest,
         (SELECT p.run_id FROM ops.published_pointer AS p) AS run_id,
         (SELECT count(*) FROM ingest.ledger) AS ledger_rows;

-- The status view gains input_cutoff, the analytical freshness input (appended column).
CREATE OR REPLACE VIEW published.status AS
  WITH latest AS (
    SELECT DISTINCT ON (e.run_id) e.run_id, e.state, e.category, e.at
    FROM ops.run_event AS e ORDER BY e.run_id, e.event_id DESC
  ), blocked AS (
    SELECT x.run_id, x.state, x.category, x.at FROM (
      SELECT l.run_id, l.state, l.category, l.at FROM latest AS l
      WHERE l.state IN ('no_change', 'blocked_stale', 'blocked_unresolved', 'failed', 'superseded')
      UNION ALL
      SELECT NULL::text, t.outcome, NULL::text, t.recorded_at FROM ops.tick AS t
      WHERE t.outcome IN ('no_change', 'blocked_stale')
    ) AS x
    ORDER BY x.at DESC LIMIT 1
  )
  SELECT p.run_id, p.published_at, p.source_cutoff, m.input_mode,
         b.run_id AS last_run_id, b.state AS last_state, b.category AS last_category, b.at AS last_at,
         h.held, h.reason AS hold_reason, f.analytical_newest AS input_cutoff
  FROM published.pointer AS p
  LEFT JOIN ops.run_meta AS m ON m.run_id = p.run_id
  LEFT JOIN blocked AS b ON b.at > coalesce(p.published_at, '-infinity')
  CROSS JOIN ops.publication_hold AS h
  CROSS JOIN published.freshness AS f;

CREATE TABLE ops.slo_window (
  window_id     text PRIMARY KEY CHECK (window_id ~ '^[A-Za-z0-9_-]{1,64}$'),
  definition    jsonb NOT NULL,
  definition_sha256 text NOT NULL CHECK (definition_sha256 ~ '^[0-9a-f]{64}$'),
  frozen_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE ops.slo_sample (
  window_id         text NOT NULL REFERENCES ops.slo_window (window_id),
  slot              integer NOT NULL CHECK (slot >= 0),
  scheduled_at      timestamptz NOT NULL,
  sampled_at        timestamptz NOT NULL,
  source_newest     timestamptz,
  analytical_newest timestamptz,
  run_id            text,
  ledger_rows       bigint NOT NULL,
  PRIMARY KEY (window_id, slot)
);

DO $$
DECLARE
  t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['slo_window', 'slo_sample'] LOOP
    EXECUTE pg_catalog.format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON ops.%I '
                              'FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete()', t || '_append_only', t);
    EXECUTE pg_catalog.format('CREATE TRIGGER %I BEFORE TRUNCATE ON ops.%I '
                              'FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete()', t || '_no_truncate', t);
  END LOOP;
END
$$;

GRANT SELECT ON published.freshness TO dashboard_reader, warehouse_runner, observer;
GRANT SELECT, INSERT ON ops.slo_window, ops.slo_sample TO warehouse_runner;
GRANT SELECT ON ops.slo_window, ops.slo_sample TO observer;
