"""Apply database/migrations/*.sql in order, each in one transaction (KTD8).

Every applied file is recorded with its SHA-256 in public.schema_migrations; a file whose
content changed after it was applied stops the run. Login passwords for the KTD8 roles are
set afterwards from SRP_<ROLE>_PASSWORD, defaulting to the local-only "<role>-local" (KTD21).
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


class ChecksumMismatch(RuntimeError):
    pass


def role_password(role):
    return os.environ.get(f"SRP_{role.upper()}_PASSWORD", f"{role}-local")


def migrate(conninfo=""):
    applied_now = []
    with psycopg.connect(conninfo, autocommit=True) as conn:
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
        for role in LOGIN_ROLES:
            conn.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(sql.Identifier(role),
                                                                   sql.Literal(role_password(role))))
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
