-- Every move of the publication pointer, republications included, as an append-only event
-- (KTD59, M5 review decision): the pointer's history can be rebuilt from ops.publication_event
-- alone, while ops.publication stays the set of runs ever published. ops.publish records the
-- event in the same transaction as the move; a compare-and-swap that loses records nothing.
SET LOCAL ROLE srp_owner;

CREATE TABLE ops.publication_event (
  event_id        bigserial PRIMARY KEY,
  run_id          text NOT NULL REFERENCES ops.publication (run_id),
  previous_run_id text REFERENCES ops.publication (run_id),
  moved_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
  actor           text NOT NULL
);
CREATE TRIGGER publication_event_append_only BEFORE UPDATE OR DELETE ON ops.publication_event
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER publication_event_no_truncate BEFORE TRUNCATE ON ops.publication_event
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();

-- As in 0008, plus the event. session_user is the login role that called (the definer's
-- current_user is srp_owner).
CREATE OR REPLACE FUNCTION ops.publish(p_run_id text, p_base_run_id text)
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
  INSERT INTO ops.publication_event (run_id, previous_run_id, actor) VALUES (p_run_id, v_current, session_user);
  RETURN true;
END
$$;

GRANT SELECT ON ops.publication_event TO warehouse_runner, observer;
