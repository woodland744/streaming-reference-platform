-- Append-only dimension revisions and fee entries (KTD8, KTD9). The loader appends; an
-- identical re-load of an entry is a no-op, anything else (a conflicting revision or fee
-- entry) is appended and decided by the warehouse in source commit order (load_seq).
SET LOCAL ROLE srp_owner;

CREATE TABLE source.dimension_revision (
  load_seq       bigserial PRIMARY KEY,
  dimension_name text NOT NULL CHECK (dimension_name IN ('customer', 'property')),
  natural_key    text NOT NULL,
  revision       bigint NOT NULL CHECK (revision > 0),
  valid_from     timestamptz NOT NULL,
  recorded_at    timestamptz NOT NULL,
  attributes     jsonb NOT NULL,
  content_hash   text NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
  loaded_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (dimension_name, natural_key, revision, content_hash)
);

CREATE TABLE source.fee_entry (
  load_seq          bigserial PRIMARY KEY,
  fee_entry_id      text NOT NULL,
  booking_id        text NOT NULL,
  property_id       text NOT NULL,
  entry_type        text NOT NULL CHECK (entry_type IN ('earned', 'reversal')),
  fee_minor         bigint NOT NULL CHECK (fee_minor <> 0 AND fee_minor BETWEEN -9007199254740991 AND 9007199254740991),
  currency          text NOT NULL REFERENCES ingest.currency (code),
  effective_at      timestamptz NOT NULL,
  reversed_entry_id text,
  content_hash      text NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
  loaded_at         timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK ((entry_type = 'earned' AND fee_minor > 0 AND reversed_entry_id IS NULL)
      OR (entry_type = 'reversal' AND fee_minor < 0 AND reversed_entry_id IS NOT NULL)),
  UNIQUE (fee_entry_id, content_hash)
);

CREATE TRIGGER dimension_append_only BEFORE UPDATE OR DELETE ON source.dimension_revision
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER dimension_no_truncate BEFORE TRUNCATE ON source.dimension_revision
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER fee_append_only BEFORE UPDATE OR DELETE ON source.fee_entry
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER fee_no_truncate BEFORE TRUNCATE ON source.fee_entry
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();

REVOKE ALL ON ALL TABLES IN SCHEMA source FROM PUBLIC;
GRANT USAGE ON SCHEMA source TO loader, warehouse_runner, observer;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA source TO loader;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA source TO loader;
GRANT SELECT ON ALL TABLES IN SCHEMA source TO warehouse_runner, observer;
