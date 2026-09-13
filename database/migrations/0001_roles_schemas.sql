-- Roles and schemas (KTD8). Roles are cluster-wide, so creation is idempotent; every
-- database the migrator builds (the stack's and each test's) shares them.
-- srp_owner owns every object and is the identity SECURITY DEFINER functions run as, so the
-- functions never run with superuser rights. Login passwords are set by database/migrate.py.
DO $$
DECLARE
  r text;
BEGIN
  FOREACH r IN ARRAY ARRAY['srp_owner'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
      EXECUTE format('CREATE ROLE %I NOLOGIN', r);
    END IF;
  END LOOP;
  FOREACH r IN ARRAY ARRAY['ingest_writer', 'loader', 'warehouse_runner', 'dashboard_reader', 'observer'] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
      EXECUTE format('CREATE ROLE %I LOGIN', r);
    END IF;
  END LOOP;
END
$$;

CREATE SCHEMA ingest AUTHORIZATION srp_owner;
CREATE SCHEMA source AUTHORIZATION srp_owner;
CREATE SCHEMA ops AUTHORIZATION srp_owner;
CREATE SCHEMA wh AUTHORIZATION srp_owner;
CREATE SCHEMA published AUTHORIZATION srp_owner;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA wh, ops TO warehouse_runner;
GRANT USAGE ON SCHEMA published TO dashboard_reader, warehouse_runner;
