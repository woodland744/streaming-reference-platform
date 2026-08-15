-- Bookings (R21, KTD11): distinct non-deleted booking IDs of the UTC booking-date cohort of a
-- published generation; cancelled bookings stay in. Each booking is in exactly one mart group.
-- Parameters: run_id, date_from (inclusive), date_to (exclusive), currency, regions (NULL = all).
select coalesce(sum(m.bookings), 0)::bigint as bookings
from published.mart_booking_daily as m
where m.run_id = %(run_id)s
  and m.date >= %(date_from)s and m.date < %(date_to)s
  and m.currency = %(currency)s
  and (%(regions)s::text[] is null or m.region = any(%(regions)s::text[]))
