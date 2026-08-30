-- The idle pre-check (KTD68): a tick whose source is stale, or whose inputs equal the published
-- base's, records its outcome on ops.tick itself, unsealed: no ops.run and no manifest. Every
-- tick still leaves exactly one record: ran (a sealed run), skipped (lock_held or held),
-- no_change or blocked_stale. base_run_id names the published run the tick compared with.
SET LOCAL ROLE srp_owner;

DO $$
DECLARE
  c record;
BEGIN
  FOR c IN SELECT conname FROM pg_catalog.pg_constraint
           WHERE conrelid = 'ops.tick'::pg_catalog.regclass AND contype = 'c' LOOP
    EXECUTE pg_catalog.format('ALTER TABLE ops.tick DROP CONSTRAINT %I', c.conname);
  END LOOP;
END
$$;

ALTER TABLE ops.tick
  ADD COLUMN base_run_id text REFERENCES ops.run (run_id),
  ADD COLUMN detail text,
  ADD CONSTRAINT tick_outcome CHECK (outcome IN ('ran', 'skipped', 'no_change', 'blocked_stale')),
  ADD CONSTRAINT tick_reason CHECK ((outcome = 'skipped') = (reason IS NOT NULL)
                                    AND (reason IS NULL OR reason IN ('lock_held', 'held'))),
  ADD CONSTRAINT tick_run CHECK ((outcome = 'ran') = (run_id IS NOT NULL)),
  ADD CONSTRAINT tick_no_change_base CHECK (outcome <> 'no_change' OR base_run_id IS NOT NULL);

CREATE INDEX tick_unsealed ON ops.tick (recorded_at DESC) WHERE outcome IN ('no_change', 'blocked_stale');

-- The newest blocked outcome after the pointer moved, from a sealed run or an unsealed tick (whose
-- last_run_id is NULL). Same columns as before.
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
         h.held, h.reason AS hold_reason
  FROM published.pointer AS p
  LEFT JOIN ops.run_meta AS m ON m.run_id = p.run_id
  LEFT JOIN blocked AS b ON b.at > coalesce(p.published_at, '-infinity')
  CROSS JOIN ops.publication_hold AS h;
