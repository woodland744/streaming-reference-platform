"""Apply database/migrations/*.sql in order, each in one transaction (KTD8).

Every applied file is recorded with its SHA-256 in public.schema_migrations; a file whose
content changed after it was applied stops the run. A session advisory lock lets only one
migrator work on a database at a time. Afterwards PUBLIC loses TEMPORARY on the database
(KTD44), and a KTD8 login role that has no password yet gets SRP_<ROLE>_PASSWORD, defaulting to
the local-only "<role>-local" (KTD21); an existing password is never reset.
Runs as the database superuser: python database/migrate.py [--dsn DSN]   (default: PG* env).
"""

import argparse
import hashlib
import os
import sys
from pathlib import Path

import psycopg
from psycopg import sql

MIGRATIONS = Path(__file__).resolve().parent / "migrations"
LOGIN_ROLES = ("ingest_writer", "loader", "warehouse_runner", "dashboard_reader", "observer")
LOCK_KEY = 7_311_001  # pg_advisory_lock key for "migrating this database"


class ChecksumMismatch(RuntimeError):
    pass


def role_password(role):
    return os.environ.get(f"SRP_{role.upper()}_PASSWORD", f"{role}-local")


def migrate(conninfo=""):
    applied_now = []
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_KEY,))
        conn.execute("""CREATE TABLE IF NOT EXISTS public.schema_migrations (
                          filename text PRIMARY KEY, sha256 text NOT NULL,
                          applied_at timestamptz NOT NULL DEFAULT clock_timestamp())""")
        done = dict(conn.execute("SELECT filename, sha256 FROM public.schema_migrations").fetchall())
        for path in sorted(MIGRATIONS.glob("*.sql")):
            body = path.read_bytes()
            digest = hashlib.sha256(body).hexdigest()
            if path.name in done:
                if done[path.name] != digest:
                    raise ChecksumMismatch(f"{path.name} changed after it was applied")
                continue
            with conn.transaction():
                conn.execute(body.decode("utf-8"))
                conn.execute("RESET ROLE")  # a migration may SET LOCAL ROLE srp_owner
                conn.execute("INSERT INTO public.schema_migrations (filename, sha256) VALUES (%s, %s)",
                             (path.name, digest))
            applied_now.append(path.name)
        database = conn.execute("SELECT current_database()").fetchone()[0]
        conn.execute(sql.SQL("REVOKE TEMPORARY ON DATABASE {} FROM PUBLIC").format(sql.Identifier(database)))
        without = {r for (r,) in conn.execute(
            "SELECT rolname FROM pg_authid WHERE rolname = ANY(%s) AND rolpassword IS NULL", (list(LOGIN_ROLES),))}
        for role in sorted(without):
            conn.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(sql.Identifier(role),
                                                                   sql.Literal(role_password(role))))
        conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
    return applied_now


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn", default="", help="libpq connection string; empty uses the PG* environment")
    args = parser.parse_args(argv)
    try:
        applied = migrate(args.dsn)
    except ChecksumMismatch as exc:
        print(f"migrate: {exc}", file=sys.stderr)
        return 1
    print("migrate: applied " + (", ".join(applied) if applied else "nothing (up to date)"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
