-- Build-only check runs (U15; R11, KTD64): a run that builds and validates and publishes nothing
-- ends `checked`. The replay record's mart check is one. published.status does not list it as a
-- blocked run, since it never tried to publish.
SET LOCAL ROLE srp_owner;

ALTER TABLE ops.run_event DROP CONSTRAINT run_event_state_check;
ALTER TABLE ops.run_event ADD CONSTRAINT run_event_state_check
  CHECK (state IN ('running', 'no_change', 'blocked_stale', 'blocked_unresolved', 'failed', 'superseded', 'published',
                   'rolled_back', 'checked'));
