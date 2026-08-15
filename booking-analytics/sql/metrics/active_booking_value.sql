-- Active booking value (R21, R22, KTD11): latest accommodation amount of the cohort's confirmed,
-- non-deleted bookings, in integer minor units of the one selected currency.
-- Parameters: run_id, date_from (inclusive), date_to (exclusive), currency, regions (NULL = all).
select coalesce(sum(m.active_booking_value_minor), 0)::bigint as active_booking_value_minor
from published.mart_booking_daily as m
where m.run_id = %(run_id)s
  and m.date >= %(date_from)s and m.date < %(date_to)s
  and m.currency = %(currency)s
  and (%(regions)s::text[] is null or m.region = any(%(regions)s::text[]))
