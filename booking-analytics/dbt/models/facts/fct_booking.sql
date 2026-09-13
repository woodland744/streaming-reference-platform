-- One row per booking: its highest ledger revision within the manifest (KTD9; tombstones keep
-- status deleted), joined to the customer and property versions valid at booked_at (R17). A
-- missing version gives the unknown member and an unresolved key (R18).
{% set computed %}
with latest as (
  select distinct on (booking_id) *
  from {{ this_run(ref('stg_ledger')) }} as l
  order by booking_id, booking_version desc
)
select
  b.run_id, b.booking_id, b.booking_version, b.event_id, b.status, b.amount_minor, b.currency, b.booked_at,
  b.customer_id, b.property_id,
  c.natural_key is not null as customer_resolved,
  case when c.natural_key is null then {{ unknown() }} else c.segment end as customer_segment,
  p.natural_key is not null as property_resolved,
  case when p.natural_key is null then {{ unknown() }} else p.region end as property_region
from latest as b
left join {{ this_run(ref('dim_customer_history')) }} as c
  on c.natural_key = b.customer_id and c.valid_from <= b.booked_at and b.booked_at < c.valid_to
left join {{ this_run(ref('dim_property_history')) }} as p
  on p.natural_key = b.property_id and p.valid_from <= b.booked_at and b.booked_at < p.valid_to
{% endset %}
{{ carry_forward(computed, 'booking', "booking_id") }}
