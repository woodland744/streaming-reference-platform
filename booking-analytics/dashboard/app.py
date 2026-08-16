"""Business dashboard (U12, R24, R25, KTD11).

Each script run reads the published pointer once, at the top, and passes that run ID to every
query, so a publication in the middle of a script run never mixes two generations. Filters are a
UTC date range, regions (Unknown included) and exactly one currency from the currency table.
Every number comes from the metric SQL through metrics.py, as dashboard_reader.
"""

import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import views  # noqa: E402
from metrics import Filter, display  # noqa: E402

UNKNOWN = "unknown"
NO_RATE = "—"


def label(value):
    """How the dashboard shows the unknown member (R18)."""
    return "Unknown" if value == UNKNOWN else value

st.set_page_config(page_title="Booking dashboard", layout="wide")
st.title("Booking dashboard")
views.start_script_run()

run = views.published_run()          # the one read of the pointer in this script run
if run is None:
    st.warning("No published generation yet: there is nothing to show until a run is published.")
    st.stop()
run_id = run["run_id"]
st.caption(f"Run {run_id} · status published · published at {run['published_at']:%Y-%m-%d %H:%M:%S} UTC · "
           f"source cutoff {run['source_cutoff']:%Y-%m-%d %H:%M:%S} UTC")

exponents = views.currencies()
regions, first, last = views.regions_and_dates(run_id)
if first is None:
    st.info("The published generation has no bookings or fees.")
    st.stop()

with st.sidebar:
    dates = st.date_input("Date range (UTC)", value=(first, last), key="dates")
    chosen = st.multiselect("Regions (none selected: all)", regions, key="regions",
                            format_func=label)
    currency = st.selectbox("Currency", sorted(exponents), key="currency")
if len(dates) != 2:
    st.info("Choose both ends of the date range.")
    st.stop()

f = Filter(dates[0], dates[1], currency, tuple(chosen) or None)
values = views.cards(run_id, f, exponents)

c_bookings, c_rate, c_active, c_fee = st.columns(4)
c_bookings.metric("Bookings", values["bookings"], help="Distinct non-deleted bookings by UTC booking date")
rate = values["cancellation_rate"]
if rate is None:
    c_rate.metric("Cancellation rate", NO_RATE)
    st.info("No bookings in this cohort: the cancellation rate has no value.")
else:
    c_rate.metric("Cancellation rate", f"{100 * rate['numerator'] / rate['denominator']:.1f} %",
               help=f"{rate['numerator']} cancelled of {rate['denominator']} bookings")
c_active.metric("Active booking value", f"{values['display']['active_booking_value']} {currency}")
c_fee.metric("Net fee revenue", f"{values['display']['net_fee_revenue']} {currency}",
                help="Signed fees by their own UTC effective date")

booking_series, fee_series, rows = views.series(run_id, f)
st.subheader("Bookings by booking date (UTC)")
if booking_series:
    st.line_chart([{"date": str(r["date"]), "bookings": r["bookings"]} for r in booking_series], x="date", y="bookings")
else:
    st.info("No bookings in this cohort.")
st.subheader(f"Net fee revenue by fee effective date (UTC), {currency} minor units")
if fee_series:
    st.line_chart([{"date": str(r["date"]), "net_fee_minor": r["net_fee_minor"]} for r in fee_series],
                  x="date", y="net_fee_minor")
else:
    st.info("No fees in this cohort.")
st.subheader("Bookings")
matching = rows[0]["matching"] if rows else 0
st.caption(f"Showing {len(rows)} of {matching} bookings")
st.dataframe([{**{k: v for k, v in r.items() if k != "matching"}, "property_region": label(r["property_region"]), "customer_segment": label(r["customer_segment"]),
               "amount": display(r["amount_minor"], exponents[r["currency"]])} for r in rows])
