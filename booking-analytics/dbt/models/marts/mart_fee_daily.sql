-- Net signed fees per UTC effective date, the fee's own historical region and currency, from
-- the fee fact alone, so booking rows never multiply fees (R22, R23).
{% set computed %}
select
  run_id,
  (effective_at at time zone 'UTC')::date as date,
  property_region as region,
  currency,
  sum(fee_minor)::bigint as net_fee_minor
from {{ this_run(ref('fct_booking_fee')) }} as f
group by run_id, 2, property_region, currency
{% endset %}
{{ carry_forward(computed, 'fee_group', "date::text || '|' || region || '|' || currency", affected='affected_group') }}
