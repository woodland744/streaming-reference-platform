-- Ledger, current state, rejections, attempts, late route and provisional windows, and the
-- one ingestion routine both the Flink sink and the fixture loader call (KTD3, KTD5).
SET LOCAL ROLE srp_owner;

CREATE TABLE ingest.currency (
  code     text PRIMARY KEY,
  exponent smallint NOT NULL CHECK (exponent BETWEEN 0 AND 4)
);
INSERT INTO ingest.currency VALUES ('EUR', 2), ('JPY', 0), ('USD', 2);

-- Accepted events. Kafka coordinates and source are metadata, never identity.
CREATE TABLE ingest.ledger (
  event_id        text PRIMARY KEY,
  booking_id      text NOT NULL,
  booking_version bigint NOT NULL CHECK (booking_version > 0),
  event_type      text NOT NULL CHECK (event_type IN ('booking_created', 'booking_updated', 'booking_cancelled', 'booking_deleted')),
  event_time      timestamptz NOT NULL,
  emitted_at      timestamptz NOT NULL,
  schema_version  integer NOT NULL,
  booked_at       timestamptz NOT NULL,
  customer_id     text NOT NULL,
  property_id     text NOT NULL,
  status          text NOT NULL CHECK (status IN ('confirmed', 'cancelled', 'deleted')),
  amount_minor    bigint NOT NULL CHECK (amount_minor BETWEEN 0 AND 9007199254740991),
  currency        text NOT NULL REFERENCES ingest.currency (code),
  envelope_hash   text NOT NULL CHECK (envelope_hash ~ '^[0-9a-f]{64}$'),
  business_hash   text NOT NULL CHECK (business_hash ~ '^[0-9a-f]{64}$'),
  payload         bytea NOT NULL,
  accepted_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
  source          text NOT NULL CHECK (source IN ('stream', 'loader')),
  kafka_partition integer,
  kafka_offset    bigint,
  UNIQUE (booking_id, booking_version)
);

-- Current state per booking; only the ingestion function writes it.
CREATE TABLE ingest.booking_current (
  booking_id      text PRIMARY KEY,
  booking_version bigint NOT NULL,
  status          text NOT NULL,
  amount_minor    bigint NOT NULL,
  currency        text NOT NULL,
  booked_at       timestamptz NOT NULL,
  customer_id     text NOT NULL,
  property_id     text NOT NULL,
  event_id        text NOT NULL REFERENCES ingest.ledger (event_id),
  updated_at      timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Rejections keep the original payload. identity and envelope_hash are the event_id and
-- envelope hash for rejections decided here, and the SHA-256 of the raw bytes for events the
-- contract refused. A re-delivered rejection adds no second row (R42).
CREATE TABLE ingest.rejection (
  rejection_id      bigserial PRIMARY KEY,
  identity          text NOT NULL,
  envelope_hash     text NOT NULL CHECK (envelope_hash ~ '^[0-9a-f]{64}$'),
  reason            text NOT NULL CHECK (reason IN ('invalid_contract', 'unknown_schema_version', 'status_type_mismatch',
                                                   'event_id_conflict', 'revision_conflict', 'revision_duplicate',
                                                   'restore_after_delete')),
  event_id          text,
  booking_id        text,
  booking_version   bigint,
  collided_event_id text REFERENCES ingest.ledger (event_id),
  payload           bytea NOT NULL,
  rejected_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
  source            text NOT NULL CHECK (source IN ('stream', 'loader')),
  kafka_partition   integer,
  kafka_offset      bigint,
  UNIQUE (identity, envelope_hash, reason)
);

-- Every application attempt, in the same transaction as its effect: the evidence authority
-- for no-op re-applications (KTD5, R12).
CREATE TABLE ingest.ingest_attempt (
  attempt_id      bigserial PRIMARY KEY,
  identity        text NOT NULL,
  envelope_hash   text NOT NULL,
  outcome         text NOT NULL CHECK (outcome IN ('applied', 'ledger_only', 'noop_retry', 'rejected', 'noop_rejected')),
  reason          text,
  source          text NOT NULL CHECK (source IN ('stream', 'loader')),
  kafka_partition integer,
  kafka_offset    bigint,
  attempted_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Events beyond allowed lateness (R10); insert-once per event.
CREATE TABLE ingest.late_route (
  event_id      text NOT NULL,
  envelope_hash text NOT NULL,
  booking_id    text NOT NULL,
  event_time    timestamptz NOT NULL,
  window_start  timestamptz NOT NULL,
  routed_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (event_id, envelope_hash)
);

-- One-minute event-time activity windows, labelled provisional (R9); upserted per firing.
CREATE TABLE ingest.window_provisional (
  window_start timestamptz NOT NULL,
  window_end   timestamptz NOT NULL,
  window_key   text NOT NULL,
  event_count  bigint NOT NULL CHECK (event_count >= 0),
  provisional  boolean NOT NULL DEFAULT true CHECK (provisional),
  updated_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (window_start, window_key)
);

CREATE FUNCTION ingest.reject_update_delete() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'append-only table %.%: % is not allowed', TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_OP
    USING ERRCODE = 'insufficient_privilege';
END
$$;
CREATE TRIGGER ledger_append_only BEFORE UPDATE OR DELETE ON ingest.ledger
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER ledger_no_truncate BEFORE TRUNCATE ON ingest.ledger
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER rejection_append_only BEFORE UPDATE OR DELETE ON ingest.rejection
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER rejection_no_truncate BEFORE TRUNCATE ON ingest.rejection
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER attempt_append_only BEFORE UPDATE OR DELETE ON ingest.ingest_attempt
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER attempt_no_truncate BEFORE TRUNCATE ON ingest.ingest_attempt
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();

-- The ingestion routine (KTD3, KTD5, plan "Ingestion decision"). The caller has validated the
-- envelope against the contract and computed both hashes; this applies identity, revision and
-- tombstone rules and logs the attempt, all inside the caller's transaction. Advisory
-- transaction locks on the event_id and then the booking_id serialise concurrent applications
-- of the same identity in one order (always event before booking, so no lock cycle).
CREATE FUNCTION ingest.apply_event(
  p_payload bytea, p_envelope_hash text, p_business_hash text, p_event jsonb,
  p_source text, p_kafka_partition integer DEFAULT NULL, p_kafka_offset bigint DEFAULT NULL)
RETURNS TABLE (outcome text, reason text, collided_event_id text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, ingest AS $$
#variable_conflict use_column
DECLARE
  v_event_id text := p_event ->> 'event_id';
  v_booking  text := p_event ->> 'booking_id';
  v_version  bigint := (p_event ->> 'booking_version')::bigint;
  v_existing ingest.ledger%ROWTYPE;
  v_current  ingest.booking_current%ROWTYPE;
  v_outcome  text;
  v_reason   text;
  v_collided text;
BEGIN
  PERFORM pg_advisory_xact_lock(hashtextextended('srp.event:' || v_event_id, 0));
  PERFORM pg_advisory_xact_lock(hashtextextended('srp.booking:' || v_booking, 0));

  SELECT * INTO v_existing FROM ingest.ledger l WHERE l.event_id = v_event_id;
  IF FOUND THEN
    IF v_existing.envelope_hash = p_envelope_hash THEN
      v_outcome := 'noop_retry';
    ELSE
      v_reason := 'event_id_conflict';
      v_collided := v_existing.event_id;
    END IF;
  ELSE
    SELECT * INTO v_existing FROM ingest.ledger l
      WHERE l.booking_id = v_booking AND l.booking_version = v_version;
    IF FOUND THEN
      v_reason := CASE WHEN v_existing.business_hash = p_business_hash THEN 'revision_duplicate'
                       ELSE 'revision_conflict' END;
      v_collided := v_existing.event_id;
    ELSE
      SELECT * INTO v_current FROM ingest.booking_current c WHERE c.booking_id = v_booking FOR UPDATE;
      IF FOUND AND v_current.status = 'deleted' AND v_version > v_current.booking_version THEN
        v_reason := 'restore_after_delete';
        v_collided := v_current.event_id;
      END IF;
    END IF;
  END IF;

  IF v_reason IS NOT NULL THEN
    INSERT INTO ingest.rejection (identity, envelope_hash, reason, event_id, booking_id, booking_version,
                                  collided_event_id, payload, source, kafka_partition, kafka_offset)
    VALUES (v_event_id, p_envelope_hash, v_reason, v_event_id, v_booking, v_version,
            v_collided, p_payload, p_source, p_kafka_partition, p_kafka_offset)
    ON CONFLICT (identity, envelope_hash, reason) DO NOTHING;
    v_outcome := CASE WHEN FOUND THEN 'rejected' ELSE 'noop_rejected' END;
  ELSIF v_outcome IS NULL THEN
    INSERT INTO ingest.ledger (event_id, booking_id, booking_version, event_type, event_time, emitted_at,
                               schema_version, booked_at, customer_id, property_id, status, amount_minor,
                               currency, envelope_hash, business_hash, payload, source, kafka_partition,
                               kafka_offset)
    VALUES (v_event_id, v_booking, v_version, p_event ->> 'event_type', (p_event ->> 'event_time')::timestamptz,
            (p_event ->> 'emitted_at')::timestamptz, (p_event ->> 'schema_version')::integer,
            (p_event ->> 'booked_at')::timestamptz, p_event ->> 'customer_id', p_event ->> 'property_id',
            p_event ->> 'status', (p_event ->> 'amount_minor')::bigint, p_event ->> 'currency',
            p_envelope_hash, p_business_hash, p_payload, p_source, p_kafka_partition, p_kafka_offset);
    -- A deleted booking only gains ledger rows: a greater revision was rejected above, a lower
    -- one never moves state. Otherwise state advances only on a greater revision (R5 rule 4).
    IF v_current.booking_id IS NULL OR (v_current.status <> 'deleted' AND v_version > v_current.booking_version) THEN
      INSERT INTO ingest.booking_current AS c (booking_id, booking_version, status, amount_minor, currency,
                                               booked_at, customer_id, property_id, event_id)
      VALUES (v_booking, v_version, p_event ->> 'status', (p_event ->> 'amount_minor')::bigint, p_event ->> 'currency',
              (p_event ->> 'booked_at')::timestamptz, p_event ->> 'customer_id', p_event ->> 'property_id', v_event_id)
      ON CONFLICT (booking_id) DO UPDATE SET
        booking_version = excluded.booking_version, status = excluded.status, amount_minor = excluded.amount_minor,
        currency = excluded.currency, booked_at = excluded.booked_at, customer_id = excluded.customer_id,
        property_id = excluded.property_id, event_id = excluded.event_id, updated_at = clock_timestamp();
      v_outcome := 'applied';
    ELSE
      v_outcome := 'ledger_only';
    END IF;
  END IF;

  INSERT INTO ingest.ingest_attempt (identity, envelope_hash, outcome, reason, source, kafka_partition, kafka_offset)
  VALUES (v_event_id, p_envelope_hash, v_outcome, v_reason, p_source, p_kafka_partition, p_kafka_offset);
  RETURN QUERY SELECT v_outcome, v_reason, v_collided;
END
$$;

-- Events the contract refused (invalid_contract, unknown_schema_version, status_type_mismatch).
-- Their identity is the SHA-256 of the raw bytes on both paths (KTD5).
CREATE FUNCTION ingest.reject_contract(
  p_payload bytea, p_reason text, p_source text,
  p_kafka_partition integer DEFAULT NULL, p_kafka_offset bigint DEFAULT NULL)
RETURNS TABLE (outcome text, reason text, collided_event_id text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, ingest AS $$
#variable_conflict use_column
DECLARE
  v_identity text := encode(sha256(p_payload), 'hex');
  v_outcome  text;
BEGIN
  IF p_reason NOT IN ('invalid_contract', 'unknown_schema_version', 'status_type_mismatch') THEN
    RAISE EXCEPTION 'not a contract reason: %', p_reason USING ERRCODE = 'invalid_parameter_value';
  END IF;
  PERFORM pg_advisory_xact_lock(hashtextextended('srp.raw:' || v_identity, 0));
  INSERT INTO ingest.rejection (identity, envelope_hash, reason, payload, source, kafka_partition, kafka_offset)
  VALUES (v_identity, v_identity, p_reason, p_payload, p_source, p_kafka_partition, p_kafka_offset)
  ON CONFLICT (identity, envelope_hash, reason) DO NOTHING;
  v_outcome := CASE WHEN FOUND THEN 'rejected' ELSE 'noop_rejected' END;
  INSERT INTO ingest.ingest_attempt (identity, envelope_hash, outcome, reason, source, kafka_partition, kafka_offset)
  VALUES (v_identity, v_identity, v_outcome, p_reason, p_source, p_kafka_partition, p_kafka_offset);
  RETURN QUERY SELECT v_outcome, p_reason, NULL::text;
END
$$;

-- Digests that must match between the loader and the stream (R14): ledger, rejections and
-- state, excluding source, Kafka coordinates and wall-clock timestamps.
CREATE FUNCTION ingest.digests()
RETURNS TABLE (ledger_digest text, rejection_digest text, state_digest text, ledger_rows bigint,
               rejection_rows bigint, state_rows bigint)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ingest
  SET datestyle = 'ISO, YMD' SET timezone = 'UTC' AS $$
  SELECT
    encode(sha256(convert_to(coalesce((SELECT string_agg(concat_ws('|', event_id, envelope_hash, business_hash,
             booking_id, booking_version, status, amount_minor, currency, encode(sha256(payload), 'hex')), E'\n'
             ORDER BY event_id) FROM ingest.ledger), ''), 'UTF8')), 'hex'),
    encode(sha256(convert_to(coalesce((SELECT string_agg(concat_ws('|', identity, envelope_hash, reason,
             coalesce(collided_event_id, '-'), encode(sha256(payload), 'hex')), E'\n'
             ORDER BY identity, envelope_hash, reason) FROM ingest.rejection), ''), 'UTF8')), 'hex'),
    encode(sha256(convert_to(coalesce((SELECT string_agg(concat_ws('|', booking_id, booking_version, status,
             amount_minor, currency, booked_at, customer_id, property_id, event_id), E'\n'
             ORDER BY booking_id) FROM ingest.booking_current), ''), 'UTF8')), 'hex'),
    (SELECT count(*) FROM ingest.ledger), (SELECT count(*) FROM ingest.rejection),
    (SELECT count(*) FROM ingest.booking_current)
$$;

-- Grants (KTD8). Writers reach the ledger only through the functions.
REVOKE ALL ON ALL TABLES IN SCHEMA ingest FROM PUBLIC;
REVOKE ALL ON FUNCTION ingest.apply_event, ingest.reject_contract, ingest.digests, ingest.reject_update_delete FROM PUBLIC;
GRANT USAGE ON SCHEMA ingest TO ingest_writer, loader, warehouse_runner, observer;
GRANT EXECUTE ON FUNCTION ingest.apply_event, ingest.reject_contract TO ingest_writer, loader;
GRANT EXECUTE ON FUNCTION ingest.digests TO ingest_writer, loader, warehouse_runner, observer;
GRANT SELECT, INSERT ON ingest.late_route TO ingest_writer;
GRANT SELECT, INSERT, UPDATE ON ingest.window_provisional TO ingest_writer;
GRANT SELECT ON ALL TABLES IN SCHEMA ingest TO warehouse_runner, observer;
