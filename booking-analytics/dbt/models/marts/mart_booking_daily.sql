-- Bookings per UTC booking date, historical region and currency (R15, R22, R23). Deleted
-- bookings count nowhere; cancelled ones count as bookings but carry no active value.
{% set computed %}
select
  run_id,
  (booked_at at time zone 'UTC')::date as date,
  property_region as region,
  currency,
  count(*) as bookings,
  count(*) filter (where status = 'cancelled') as cancelled_bookings,
  coalesce(sum(amount_minor) filter (where status = 'confirmed'), 0)::bigint as active_booking_value_minor
from {{ this_run(ref('fct_booking')) }} as b
where status <> 'deleted'
group by run_id, 2, property_region, currency
{% endset %}
{{ carry_forward(computed, 'booking_group', "date::text || '|' || region || '|' || currency", affected='affected_group') }}
