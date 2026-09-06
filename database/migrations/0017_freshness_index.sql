-- Freshness without full scans (KTD74, M7 simplify). published.freshness is read every minute by
-- the sampler and the runner's metrics, and published.status (every dashboard script run) reads
-- its analytical side. Both maxima now walk an index on ledger emitted_at from the newest event:
-- the source newest is its first entry, and the analytical newest is the first entry that is in
-- the published manifest (newer, unpublished events are at most a few ticks' worth). The view
-- keeps its columns and meaning; published.status takes input_cutoff from the same expression
-- without the ledger count it does not use.
SET LOCAL ROLE srp_owner;

CREATE INDEX ledger_emitted_at ON ingest.ledger (emitted_at DESC);

CREATE OR REPLACE VIEW published.freshness AS
  SELECT (SELECT l.emitted_at FROM ingest.ledger AS l ORDER BY l.emitted_at DESC LIMIT 1) AS source_newest,
         (SELECT l.emitted_at FROM ingest.ledger AS l
          WHERE EXISTS (SELECT 1 FROM ops.manifest_ledger AS m JOIN ops.published_pointer AS p ON p.run_id = m.run_id
                        WHERE m.event_id = l.event_id)
          ORDER BY l.emitted_at DESC LIMIT 1) AS analytical_newest,
         (SELECT p.run_id FROM ops.published_pointer AS p) AS run_id,
         (SELECT count(*) FROM ingest.ledger) AS ledger_rows;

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
         h.held, h.reason AS hold_reason,
         (SELECT f.analytical_newest FROM published.freshness AS f) AS input_cutoff
  FROM published.pointer AS p
  LEFT JOIN ops.run_meta AS m ON m.run_id = p.run_id
  LEFT JOIN blocked AS b ON b.at > coalesce(p.published_at, '-infinity')
  CROSS JOIN ops.publication_hold AS h;
