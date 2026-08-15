-- Daily booking series by UTC booking date (KTD11): the same filters as the booking metrics.
select m.date, sum(m.bookings)::bigint as bookings, sum(m.cancelled_bookings)::bigint as cancelled_bookings,
       sum(m.active_booking_value_minor)::bigint as active_booking_value_minor
from published.mart_booking_daily as m
where m.run_id = %(run_id)s
  and m.date >= %(date_from)s and m.date < %(date_to)s
  and m.currency = %(currency)s
  and (%(regions)s::text[] is null or m.region = any(%(regions)s::text[]))
group by m.date
order by m.date
