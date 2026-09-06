-- One row per accepted fee entry, joined through its own immutable property key to the property
-- version valid at effective_at (R17). A missing property version or booking keeps the fee with
-- the unknown member and an unresolved key (R18).
{% set computed %}
select
  f.run_id, f.load_seq, f.fee_entry_id, f.booking_id, f.property_id, f.entry_type, f.fee_minor, f.currency,
  f.effective_at, f.reversed_entry_id,
  p.natural_key is not null as property_resolved,
  case when p.natural_key is null then {{ unknown() }} else p.region end as property_region,
  b.booking_id is not null as booking_resolved
from {{ this_run(ref('fee_decision')) }} as f
left join {{ this_run(ref('dim_property_history')) }} as p
  on p.natural_key = f.property_id and p.valid_from <= f.effective_at and f.effective_at < p.valid_to
-- a join, not an EXISTS in the select list: that one runs as a subplan scanning every booking fact
-- for each fee (hours at 500,000 events); fct_booking has one row per booking, so no fan-out
left join (select distinct b.booking_id from {{ this_run(ref('fct_booking')) }} as b) as b
  on b.booking_id = f.booking_id
where f.decision = 'accepted'
{% endset %}
{{ carry_forward(computed, 'fee_fact', "load_seq") }}
