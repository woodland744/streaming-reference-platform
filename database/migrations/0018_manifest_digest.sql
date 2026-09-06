-- A manifest hash in bounded memory (KTD75). The 0007 hash built one string of every ledger,
-- dimension and fee line (event_id|envelope_hash, load_seq|content_hash) and hashed it. With
-- 500,000 events that string and its copies exceeded the 384 MiB PostgreSQL container, and the
-- backend was killed mid-seal (the U18 dataset). The hash is now defined over chunks:
--   part   = the hex SHA-256 digests of consecutive chunks of up to p_chunk lines (in the same
--            sort order as before), joined by newlines; an empty input is an empty part;
--   digest = SHA-256 of ledger part, "--", dimension part, "--", fee part, joined by newlines.
-- Each part is streamed by a loop that gathers one chunk at a time in a PL/pgSQL array (amortised
-- appends), so memory holds one chunk. A
-- manifest's content, sort order and empty-input hash are unchanged; only the hash definition
-- moves to v2, and every run sealed from here on uses it. tests/db/test_manifest.py recomputes it
-- independently in Python with a small chunk size.
SET LOCAL ROLE srp_owner;

CREATE FUNCTION ops.manifest_part(p_lines text[], p_chunk integer)
RETURNS text LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  v_digests text[] := ARRAY[]::text[];
  v_from integer := 1;
  v_n integer := coalesce(pg_catalog.array_length(p_lines, 1), 0);
BEGIN
  WHILE v_from <= v_n LOOP
    v_digests := v_digests || pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(
      pg_catalog.array_to_string(p_lines[v_from:LEAST(v_from + p_chunk - 1, v_n)], E'\n'), 'UTF8')), 'hex');
    v_from := v_from + p_chunk;
  END LOOP;
  RETURN pg_catalog.array_to_string(v_digests, E'\n');
END
$$;

-- One part, streamed: the lines of a constant query (below), chunked as manifest_part does.
CREATE FUNCTION ops.manifest_stream_part(p_query text, p_chunk integer)
RETURNS text LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  v_digests text[] := ARRAY[]::text[];
  v_lines text[] := ARRAY[]::text[];
  r record;
BEGIN
  FOR r IN EXECUTE p_query LOOP
    v_lines := v_lines || r.line;
    IF pg_catalog.array_length(v_lines, 1) = p_chunk THEN
      v_digests := v_digests || ops.manifest_part(v_lines, p_chunk);
      v_lines := ARRAY[]::text[];
    END IF;
  END LOOP;
  IF pg_catalog.array_length(v_lines, 1) > 0 THEN
    v_digests := v_digests || ops.manifest_part(v_lines, p_chunk);
  END IF;
  RETURN pg_catalog.array_to_string(v_digests, E'\n');
END
$$;

CREATE FUNCTION ops.manifest_digest(p_chunk integer DEFAULT 10000)
RETURNS text LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF p_chunk IS NULL OR p_chunk < 1 THEN
    RAISE EXCEPTION 'chunk size must be positive' USING ERRCODE = 'invalid_parameter_value';
  END IF;
  RETURN pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.concat_ws(E'\n',
    ops.manifest_stream_part('SELECT l.event_id::text || ''|''::text || l.envelope_hash::text AS line '
                             'FROM ingest.ledger AS l ORDER BY l.event_id', p_chunk), '--'::text,
    ops.manifest_stream_part('SELECT d.load_seq::text || ''|''::text || d.content_hash::text AS line '
                             'FROM source.dimension_revision AS d ORDER BY d.load_seq', p_chunk), '--'::text,
    ops.manifest_stream_part('SELECT f.load_seq::text || ''|''::text || f.content_hash::text AS line '
                             'FROM source.fee_entry AS f ORDER BY f.load_seq', p_chunk)), 'UTF8')), 'hex');
END
$$;

CREATE OR REPLACE FUNCTION ops.seal_manifest(p_run_id text, p_mode text)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  v_hash text;
BEGIN
  IF current_setting('transaction_isolation') NOT IN ('repeatable read', 'serializable') THEN
    RAISE EXCEPTION 'seal_manifest needs a REPEATABLE READ or SERIALIZABLE transaction'
      USING ERRCODE = 'invalid_transaction_state';
  END IF;
  -- Checked here so the error names the rule without echoing the value (the CHECK's detail would).
  IF p_run_id IS NULL OR p_run_id !~ '^[A-Za-z0-9_-]{1,64}$' THEN
    RAISE EXCEPTION 'run_id must match ^[A-Za-z0-9_-]{1,64}$' USING ERRCODE = 'check_violation';
  END IF;
  v_hash := ops.manifest_digest();
  INSERT INTO ops.run (run_id, mode, manifest_hash, ledger_rows, dimension_rows, fee_rows)
  VALUES (p_run_id, p_mode, v_hash, (SELECT count(*) FROM ingest.ledger),
          (SELECT count(*) FROM source.dimension_revision), (SELECT count(*) FROM source.fee_entry));
  INSERT INTO ops.manifest_ledger SELECT p_run_id, event_id, envelope_hash FROM ingest.ledger;
  INSERT INTO ops.manifest_dimension SELECT p_run_id, load_seq, content_hash FROM source.dimension_revision;
  INSERT INTO ops.manifest_fee SELECT p_run_id, load_seq, content_hash FROM source.fee_entry;
  RETURN v_hash;
END
$$;

REVOKE ALL ON FUNCTION ops.manifest_part(text[], integer), ops.manifest_stream_part(text, integer),
  ops.manifest_digest(integer) FROM PUBLIC;
