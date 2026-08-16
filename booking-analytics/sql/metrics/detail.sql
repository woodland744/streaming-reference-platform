-- The cohort's bookings (KTD11): one row per booking of the published generation in the UTC
-- booking-date range, currency and regions; deleted bookings are left out, as in the metrics.
-- Parameters: run_id, date_from (inclusive), date_to (exclusive), currency, regions (NULL = all).
select b.booking_id, b.booking_version, b.status, b.amount_minor, b.currency, b.booked_at,
       b.customer_segment, b.property_region
from published.fct_booking as b
where b.run_id = %(run_id)s
  and b.booked_at >= %(date_from)s::timestamp at time zone 'UTC'
  and b.booked_at < %(date_to)s::timestamp at time zone 'UTC'
  and b.currency = %(currency)s
  and (%(regions)s::text[] is null or b.property_region = any(%(regions)s::text[]))
  and b.status <> 'deleted'
order by b.booked_at, b.booking_id
