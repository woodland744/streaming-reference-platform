-- A run's state is its latest ops.run_event (KTD61): published.status, the abandon step and
-- pruning read the latest event per run, on every dashboard script run and every tick.
SET LOCAL ROLE srp_owner;

CREATE INDEX run_event_latest ON ops.run_event (run_id, event_id DESC);
