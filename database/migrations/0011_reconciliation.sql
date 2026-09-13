-- Late-event reconciliation (U15; R10, AE4): every event the stream routed as late, with whether
-- the published generation already includes it. reconciled: in the ledger and in the published
-- run's manifest; pending: in the ledger, not yet published; rejected: refused by ingestion, so
-- it will never be reconciled (not pending).
SET LOCAL ROLE srp_owner;

CREATE VIEW published.reconciliation AS
  SELECT lr.event_id, lr.booking_id, lr.window_start, lr.routed_at,
         CASE
           WHEN EXISTS (SELECT 1 FROM ops.manifest_ledger AS m JOIN ops.published_pointer AS p ON p.run_id = m.run_id
                        WHERE m.event_id = lr.event_id AND m.envelope_hash = lr.envelope_hash) THEN 'reconciled'
           WHEN EXISTS (SELECT 1 FROM ingest.ledger AS l
                        WHERE l.event_id = lr.event_id AND l.envelope_hash = lr.envelope_hash) THEN 'pending'
           WHEN EXISTS (SELECT 1 FROM ingest.rejection AS r
                        WHERE r.identity = lr.event_id AND r.envelope_hash = lr.envelope_hash) THEN 'rejected'
           ELSE 'pending'
         END AS status
  FROM ingest.late_route AS lr;
GRANT SELECT ON published.reconciliation TO dashboard_reader, warehouse_runner, observer;
