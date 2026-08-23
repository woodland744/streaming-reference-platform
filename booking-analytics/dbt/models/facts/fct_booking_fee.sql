-- One row per accepted fee entry, joined through its own immutable property key to the property
-- version valid at effective_at (R17). A missing property version or booking keeps the fee with
-- the unknown member and an unresolved key (R18).
{% set computed %}
select
  f.run_id, f.load_seq, f.fee_entry_id, f.booking_id, f.property_id, f.entry_type, f.fee_minor, f.currency,
  f.effective_at, f.reversed_entry_id,
  p.natural_key is not null as property_resolved,
  case when p.natural_key is null then {{ unknown() }} else p.region end as property_region,
  exists (select 1 from {{ this_run(ref('fct_booking')) }} as b where b.booking_id = f.booking_id) as booking_resolved
from {{ this_run(ref('fee_decision')) }} as f
left join {{ this_run(ref('dim_property_history')) }} as p
  on p.natural_key = f.property_id and p.valid_from <= f.effective_at and f.effective_at < p.valid_to
where f.decision = 'accepted'
{% endset %}
{{ carry_forward(computed, 'fee_fact', "load_seq") }}
