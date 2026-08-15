-- Cancellation rate (R21, KTD11): cancelled bookings over bookings of the cohort, as a ratio of
-- sums over every selected day and region, never a mean of ratios. An empty cohort has no rate.
-- Parameters: run_id, date_from (inclusive), date_to (exclusive), currency, regions (NULL = all).
select coalesce(sum(m.cancelled_bookings), 0)::bigint as numerator,
       coalesce(sum(m.bookings), 0)::bigint as denominator,
       sum(m.cancelled_bookings)::numeric / nullif(sum(m.bookings), 0) as rate
from published.mart_booking_daily as m
where m.run_id = %(run_id)s
  and m.date >= %(date_from)s and m.date < %(date_to)s
  and m.currency = %(currency)s
  and (%(regions)s::text[] is null or m.region = any(%(regions)s::text[]))
