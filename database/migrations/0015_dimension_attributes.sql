-- Required dimension attributes (KTD70, contracts/dimension-attributes.json): a revision without
-- its dimension's required attribute as a non-empty string never enters source.dimension_revision.
-- The loader records it in source.dimension_rejection (reason dimension_missing_attribute) and the
-- table refuses a direct insert. The rejection keeps no attributes, so no payload value is copied.
SET LOCAL ROLE srp_owner;

-- coalesce: a missing key makes the comparison NULL, and a NULL CHECK would pass.
ALTER TABLE source.dimension_revision ADD CONSTRAINT dimension_required_attribute CHECK (coalesce(
  CASE dimension_name
    WHEN 'customer' THEN jsonb_typeof(attributes -> 'segment') = 'string' AND attributes ->> 'segment' <> ''
    WHEN 'property' THEN jsonb_typeof(attributes -> 'region') = 'string' AND attributes ->> 'region' <> ''
  END, false));

CREATE TABLE source.dimension_rejection (
  rejection_id   bigserial PRIMARY KEY,
  dimension_name text NOT NULL,
  natural_key    text NOT NULL,
  revision       bigint NOT NULL,
  content_hash   text NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
  reason         text NOT NULL CHECK (reason IN ('dimension_missing_attribute')),
  rejected_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (dimension_name, natural_key, revision, content_hash)
);
CREATE TRIGGER dimension_rejection_append_only BEFORE UPDATE OR DELETE ON source.dimension_rejection
  FOR EACH ROW EXECUTE FUNCTION ingest.reject_update_delete();
CREATE TRIGGER dimension_rejection_no_truncate BEFORE TRUNCATE ON source.dimension_rejection
  FOR EACH STATEMENT EXECUTE FUNCTION ingest.reject_update_delete();

REVOKE ALL ON source.dimension_rejection FROM PUBLIC;
GRANT SELECT, INSERT ON source.dimension_rejection TO loader;
GRANT USAGE ON SEQUENCE source.dimension_rejection_rejection_id_seq TO loader;
GRANT SELECT ON source.dimension_rejection TO warehouse_runner, observer;
