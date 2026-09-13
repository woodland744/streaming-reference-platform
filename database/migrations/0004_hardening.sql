-- Review hardening for M2 (KTD44).
-- 1. SECURITY DEFINER functions resolve pg_temp last: without it in search_path, PostgreSQL
--    searches the caller's temporary schema first, so a writer could shadow an object and run
--    code as srp_owner. Writers also lose TEMPORARY on the database (database/migrate.py).
-- 2. apply_event checks that both hashes are the RFC 8785 hashes of p_event.
-- 3. digests() covers every stored business column and the rejection identity columns.
-- 4. Statement and lock timeouts on the ingestion roles.
SET LOCAL ROLE srp_owner;

-- RFC 8785 canonical form of a v1 envelope: keys in code-point order, no whitespace. Valid for
-- v1 only, where every key and string value is ASCII without characters that need escaping
-- (the contract's patterns and enums) and every number is an integer.
CREATE FUNCTION ingest.canonical_v1(p jsonb, p_exclude text[])
RETURNS text LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
  SELECT '{' || string_agg(to_jsonb(key)::text || ':' || value::text, ',' ORDER BY key COLLATE "C") || '}'
  FROM jsonb_each(p) WHERE NOT key = ANY (p_exclude)
$$;
REVOKE ALL ON FUNCTION ingest.canonical_v1 FROM PUBLIC;

CREATE OR REPLACE FUNCTION ingest.apply_event(
  p_payload bytea, p_envelope_hash text, p_business_hash text, p_event jsonb,
  p_source text, p_kafka_partition integer DEFAULT NULL, p_kafka_offset bigint DEFAULT NULL)
RETURNS TABLE (outcome text, reason text, collided_event_id text)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, ingest, pg_temp AS $$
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
  -- The stored columns come from p_event; refuse hashes that do not belong to it, so the
  -- ledger's identity columns can never diverge from its business columns.
  IF encode(sha256(convert_to(ingest.canonical_v1(p_event, '{}'), 'UTF8')), 'hex') <> p_envelope_hash
     OR encode(sha256(convert_to(ingest.canonical_v1(p_event, '{event_id,emitted_at}'), 'UTF8')), 'hex') <> p_business_hash THEN
    RAISE EXCEPTION 'envelope or business hash does not match the event %', v_event_id USING ERRCODE = 'data_exception';
  END IF;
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

ALTER FUNCTION ingest.reject_contract(bytea, text, text, integer, bigint)
  SET search_path = pg_catalog, ingest, pg_temp;

CREATE OR REPLACE FUNCTION ingest.digests()
RETURNS TABLE (ledger_digest text, rejection_digest text, state_digest text, ledger_rows bigint,
               rejection_rows bigint, state_rows bigint)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, ingest, pg_temp
  SET datestyle = 'ISO, YMD' SET timezone = 'UTC' AS $$
  SELECT
    encode(sha256(convert_to(coalesce((SELECT string_agg(concat_ws('|', event_id, envelope_hash, business_hash,
             booking_id, booking_version, event_type, event_time, emitted_at, schema_version, booked_at,
             customer_id, property_id, status, amount_minor, currency, encode(sha256(payload), 'hex')), E'\n'
             ORDER BY event_id) FROM ingest.ledger), ''), 'UTF8')), 'hex'),
    encode(sha256(convert_to(coalesce((SELECT string_agg(concat_ws('|', identity, envelope_hash, reason,
             coalesce(event_id, '-'), coalesce(booking_id, '-'), coalesce(booking_version::text, '-'),
             coalesce(collided_event_id, '-'), encode(sha256(payload), 'hex')), E'\n'
             ORDER BY identity, envelope_hash, reason) FROM ingest.rejection), ''), 'UTF8')), 'hex'),
    encode(sha256(convert_to(coalesce((SELECT string_agg(concat_ws('|', booking_id, booking_version, status,
             amount_minor, currency, booked_at, customer_id, property_id, event_id), E'\n'
             ORDER BY booking_id) FROM ingest.booking_current), ''), 'UTF8')), 'hex'),
    (SELECT count(*) FROM ingest.ledger), (SELECT count(*) FROM ingest.rejection),
    (SELECT count(*) FROM ingest.booking_current)
$$;

RESET ROLE;
-- Role settings are cluster-wide; a stuck lock or statement fails instead of hanging a sink.
ALTER ROLE ingest_writer SET lock_timeout = '10s';
ALTER ROLE ingest_writer SET statement_timeout = '30s';
ALTER ROLE loader SET lock_timeout = '10s';
ALTER ROLE loader SET statement_timeout = '30s';
ALTER ROLE observer SET statement_timeout = '60s';
ALTER ROLE warehouse_runner SET lock_timeout = '30s';
