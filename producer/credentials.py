"""The one database credential a runtime container holds (KTD58).

Runtime services (producer, warehouse-runner, dashboard) do not mount the repo, so they cannot
read compose.yaml or database/migrate.py, where the superuser password and every role's local
default live. Each gets only its own role's password, as SRP_<ROLE>_PASSWORD in its environment.
In dev, which mounts the repo and migrates the databases, the migrator's per-role value is used
when the variable is not set.
"""

import os


def password(role):
    name = f"SRP_{role.upper()}_PASSWORD"
    value = os.environ.get(name)
    if value:
        return value
    try:
        from database import migrate  # present in dev only
    except ImportError:
        raise SystemExit(f"{name} is not set in this container's environment") from None
    return migrate.role_password(role)
