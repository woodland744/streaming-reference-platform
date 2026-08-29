"""The one loader of the metric SQL (U11, KTD11). The dashboard, the tests and the benchmark all
run the files in sql/metrics/ through this module, unchanged.

A filter is an inclusive UTC date range (as the dashboard and the oracle state it), an optional
region list (None means every region, `unknown` included) and exactly one currency; the SQL takes
the range half-open, so date_to is passed as the next day. Every query names its run: the caller
reads the published pointer once and passes that run everywhere (the dashboard through
dashboard/status.py, which also reads the status inputs; tests through published_run).
"""

from dataclasses import dataclass
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path

SQL = Path(__file__).resolve().parent / "sql" / "metrics"
DETAIL_LIMIT = 5000  # detail rows per query (KTD60); the rows carry the full matching count


@dataclass(frozen=True)
class Filter:
    date_from: date
    date_to: date  # inclusive
    currency: str
    regions: tuple | None = None

    @classmethod
    def from_oracle(cls, f):
        regions = None if f["regions"] is None else tuple(f["regions"])
        return cls(date.fromisoformat(f["date_from"]), date.fromisoformat(f["date_to"]), f["currency"], regions)

    def as_oracle(self):
        return {"date_from": self.date_from.isoformat(), "date_to": self.date_to.isoformat(),
                "regions": None if self.regions is None else list(self.regions), "currency": self.currency}

    def params(self, run_id):
        return {"run_id": run_id, "date_from": self.date_from, "date_to": self.date_to + timedelta(days=1),
                "currency": self.currency, "regions": None if self.regions is None else list(self.regions)}


@lru_cache(maxsize=None)
def sql_text(name):
    """The text of sql/metrics/<name>.sql, read once per process."""
    return (SQL / f"{name}.sql").read_text("utf-8")


def run_sql(conn, name, run_id, f, **extra):
    """Rows of sql/metrics/<name>.sql for run_id and filter f (plus any extra parameters), as dicts."""
    cur = conn.execute(sql_text(name), {**f.params(run_id), **extra})
    names = [c.name for c in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def published_run(conn):
    """{"run_id", "published_at", "source_cutoff"} of the published generation, or None."""
    cur = conn.execute("SELECT run_id, published_at, source_cutoff FROM published.pointer")
    row = cur.fetchone()
    return None if row is None or row[0] is None else dict(zip([c.name for c in cur.description], row))


def currencies(conn):
    """{code: display exponent} from the currency table."""
    return dict(conn.execute("SELECT code, exponent FROM published.currency ORDER BY code").fetchall())


def display(minor, exponent):
    """Integer minor units as text in the currency's exponent; no float is ever involved (R22)."""
    sign, minor = ("-" if minor < 0 else ""), abs(minor)
    if exponent == 0:
        return f"{sign}{minor}"
    return f"{sign}{minor // 10 ** exponent}.{minor % 10 ** exponent:0{exponent}d}"


def metrics(conn, run_id, f, exponents, sql=run_sql):
    """The four metrics of the R21 table for one run and filter, shaped like the oracle's entries.
    `sql` runs one file (the dashboard passes a logging wrapper of run_sql)."""
    bookings = sql(conn, "bookings", run_id, f)[0]["bookings"]
    rate = sql(conn, "cancellation_rate", run_id, f)[0]
    active = sql(conn, "active_booking_value", run_id, f)[0]["active_booking_value_minor"]
    net = sql(conn, "net_fee_revenue", run_id, f)[0]["net_fee_revenue_minor"]
    exponent = exponents[f.currency]
    return {"filter": f.as_oracle(), "bookings": bookings,
            "cancellation_rate": None if rate["denominator"] == 0 else
            {"numerator": rate["numerator"], "denominator": rate["denominator"]},
            "active_booking_value_minor": active, "net_fee_revenue_minor": net,
            "display": {"active_booking_value": display(active, exponent), "net_fee_revenue": display(net, exponent)}}


def trend_booking(conn, run_id, f, sql=run_sql):
    return sql(conn, "daily_trend_booking", run_id, f)


def trend_fee(conn, run_id, f, sql=run_sql):
    return sql(conn, "daily_trend_fee", run_id, f)


def detail(conn, run_id, f, sql=run_sql, row_limit=DETAIL_LIMIT):
    """At most row_limit bookings of the cohort; each row's `matching` is the full count."""
    return sql(conn, "detail", run_id, f, row_limit=row_limit)
