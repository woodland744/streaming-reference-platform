"""A freshly migrated database per test, created and dropped by name only when this run made it."""

import os
import sys
import uuid
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "database"))

import migrate  # noqa: E402

PREFIX = "srp_test_"


def admin():
    return psycopg.connect(dbname="postgres", autocommit=True)


class Database:
    def __init__(self, name):
        self.name = name

    def connect(self, role=None, **kwargs):
        """An autocommit connection as the superuser, or as one of the KTD8 login roles."""
        kwargs.setdefault("autocommit", True)
        if role is None:
            return psycopg.connect(dbname=self.name, **kwargs)
        return psycopg.connect(dbname=self.name, user=role, password=migrate.role_password(role), **kwargs)


@pytest.fixture
def db():
    name = PREFIX + uuid.uuid4().hex[:12]
    with admin() as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        migrate.migrate(f"dbname={name}")
        yield Database(name)
    finally:
        with admin() as conn:
            conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
